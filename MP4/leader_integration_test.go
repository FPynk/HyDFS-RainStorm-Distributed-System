//go:build integration_leader
// +build integration_leader

package main

// Minimal in-process integration harness for Leader + a single Mother + TaskProcess.
// These tests aim to verify that Leader emits T to Mother and Mother sends back u
// task metadata. We intentionally keep the cluster to one Mother to avoid complex
// routing. The janitor can still panic if it drains input_tuples; to reduce that risk
// we immediately cap inflight counts once the job is created.

import (
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

// ---- Minimal stubs so we can compile without main.go / Presence.go under the integration_leader tag.
type Presence struct{}
type MLEntry struct{}

var (
	self_vmID            int
	self_networkID       string
	bytes_sent     int64
	MAX_UDP_SIZE         = 64 * 1024
	server_udps          []net.UDPAddr
	server_tcps          []net.TCPAddr
	server_contact_queue []net.UDPAddr
	server_ip_to_vmID    map[string]int
)

func bytesToStrings(parts [][]byte) []string {
	out := make([]string, len(parts))
	for i, p := range parts {
		out[i] = string(p)
	}
	return out
}

func buildTaskProcessBinary(t *testing.T) string {
	t.Helper()
	tmp := t.TempDir()
	out := filepath.Join(tmp, "taskprocess")
	cmd := exec.Command("go", "build", "-tags", "taskprocess", "-o", out, "TaskProcess.go")
	if outBytes, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("failed to build taskprocess: %v\n%s", err, string(outBytes))
	}
	return out
}

// oneMotherCluster spins up a Leader, a single Mother, and a tiny PostOffice router on one bus.
func oneMotherCluster(t *testing.T, logsDir string, taskExe string) (*Leader, *Mother, chan Message, chan Message) {
	t.Helper()

	// central bus and tap to observe traffic
	bus := make(chan Message, 256)
	tap := make(chan Message, 256)

	// globals expected by Leader/Mother
	server_udps = []net.UDPAddr{{IP: net.ParseIP("127.0.0.1"), Port: 9000}}
	server_contact_queue = []net.UDPAddr{}
	self_vmID = 1

	// leader
	le := &Leader{
		Inbox:            make(chan Message, 256),
		OutboxPostOffice: bus,
	}
	// mother
	var mo Mother
	if err := mother_init(&mo, logsDir); err != nil {
		t.Fatalf("mother_init failed: %v", err)
	}
	mo.OutboxPostOffice = bus

	// simple router: log then forward to the right inbox
	go func() {
		for msg := range bus {
			tap <- msg
			if msg.recipient == 'M' {
				mo.Inbox <- msg
			} else if msg.recipient == 'L' {
				le.Inbox <- msg
			}
		}
	}()

	go le.loop()
	go mo.loop()

	return le, &mo, bus, tap
}

func TestLeaderIntegration_NewJobEndToEnd(t *testing.T) {
	taskExe := buildTaskProcessBinary(t)
	logsDir := t.TempDir()
	le, mo, _, tap := oneMotherCluster(t, logsDir, taskExe)

	// temp input/output
	src := filepath.Join(t.TempDir(), "input.txt")
	if err := os.WriteFile(src, []byte("aaa\nbbb FOO\nccc"), 0644); err != nil {
		t.Fatalf("write src: %v", err)
	}
	dst := filepath.Join(t.TempDir(), "out.txt")

	// build N message for 1 stage, 1 task
	stageOps := [][]byte{
		[]byte(taskExe), []byte("filter -pattern FOO"),
	}
	components := [][]byte{
		[]byte("1"), // stages
		[]byte("1"), // tasks per stage
	}
	components = append(components, stageOps...)
	components = append(components,
		[]byte(src),
		[]byte(dst),
		[]byte("0"),  // exactly_once
		[]byte("0"),  // autoscale_enabled
		[]byte("1"),  // input_rate
		[]byte("5"),  // low
		[]byte("20"), // high
	)

	le.Inbox <- Message{opcode: 'N', components: components}

	// wait for job creation
	var job *Job
	deadline := time.After(2 * time.Second)
	for {
		if len(le.jobs) > 0 {
			job = le.jobs[0]
			break
		}
		select {
		case <-deadline:
			t.Fatalf("timeout waiting for job creation")
		case <-time.After(10 * time.Millisecond):
		}
	}
	t.Logf("job created with stageIDs=%v", job.stageIDs)
	if len(job.stageIDs) != 1 {
		t.Fatalf("expected 1 stageID, got %v", job.stageIDs)
	}
	// cap inflight to avoid janitor sends/panic
	if len(job.stages_tuples_sent) > 0 {
		job.stages_tuples_sent[0] = MAX_INFLIGHT_MESSAGES
	}

	// wait for Mother to spawn task
	deadline = time.After(2 * time.Second)
	for {
		mo.tasksMu.Lock()
		taskCount := len(mo.tasks)
		mo.tasksMu.Unlock()
		if taskCount > 0 {
			break
		}
		select {
		case <-deadline:
			t.Fatalf("timeout waiting for Mother task spawn")
		case <-time.After(10 * time.Millisecond):
		}
	}
	t.Log("mother spawned at least one task (from T)")

	// observe T and u messages on tap channel
	tMsgSeen := false
	uMsgSeen := false
	deadline = time.After(2 * time.Second)
	for !tMsgSeen || !uMsgSeen {
		select {
		case msg := <-tap:
			if msg.opcode == 'T' && msg.recipient == 'M' {
				tMsgSeen = true
				t.Logf("saw T message: components=%v udp=%v", bytesToStrings(msg.components), msg.udp_addr)
			}
			if msg.opcode == 'u' && msg.recipient == 'L' {
				uMsgSeen = true
				t.Logf("saw u message: %v", bytesToStrings(msg.components))
			}
		case <-deadline:
			t.Fatalf("timeout waiting for T/u messages (seen T=%v u=%v)", tMsgSeen, uMsgSeen)
		}
	}
	fmt.Fprintf(os.Stdout, "")
}

// Additional scenarios (forwarding, sink, autoscale) are omitted here to keep the harness small.
