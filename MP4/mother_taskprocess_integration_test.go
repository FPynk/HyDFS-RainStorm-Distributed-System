//go:build integration
// +build integration

package main

import (
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Minimal globals to satisfy imports when main.go/Leader.go are not compiled in this integration target.
var (
	self_vmID      = 1
	self_networkID = "1-test"
	leaderVMID     = 1
	bytes_sent     int64
	server_udps    []net.UDPAddr
	server_tcps    []net.TCPAddr
)

const MAX_UDP_SIZE = 64 * 1024

// bytesToStrings converts [][]byte to []string for readable logs.
func bytesToStrings(bb [][]byte) []string {
	out := make([]string, len(bb))
	for i, b := range bb {
		out[i] = string(b)
	}
	return out
}

// buildTaskProcess returns the path to an existing ./taskprocess binary in the repo root.
// If it is missing, the tests will fail with a clear message.
func buildTaskProcess(t *testing.T) string {
	t.Helper()
	// binPath := filepath.Join(".", "./taskprocess")
	binPath := "./taskprocess"
	// fmt.Printf("binPath %s\n", binPath)
	if _, err := os.Stat(binPath); err != nil {
		t.Fatalf("expected taskprocess binary at %s; build it with: go build -tags taskprocess -o taskprocess TaskProcess.go", binPath)
	}
	return binPath
}

// newTestMother initialises Mother with a temp logsDir and starts its loop.
func newTestMother(t *testing.T, logsDir string) (*Mother, chan Message) {
	t.Helper()

	outbox := make(chan Message, 128)
	var m Mother
	if err := mother_init(&m, logsDir); err != nil {
		t.Fatalf("mother_init error: %v", err)
	}
	m.OutboxPostOffice = outbox
	go m.loop()
	t.Cleanup(func() { m.stop() })
	return &m, outbox
}

// waitForTask waits until taskID is registered or times out.
func waitForTask(t *testing.T, m *Mother, id int) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		m.tasksMu.Lock()
		_, ok := m.tasks[id]
		m.tasksMu.Unlock()
		if ok {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("task %d not registered in time", id)
}

// taskHandle retrieves a task under lock.
func taskHandle(m *Mother, id int) *TaskHandle {
	m.tasksMu.Lock()
	defer m.tasksMu.Unlock()
	return m.tasks[id]
}

// logContents reads the task log if present.
func logContents(logDir string, id int) string {
	path := filepath.Join(logDir, fmt.Sprintf("task_%d.log", id))
	data, err := os.ReadFile(path)
	if err != nil {
		return fmt.Sprintf("log read error: %v", err)
	}
	return string(data)
}

func TestMotherAndTaskProcess_FilterIntegration(t *testing.T) {
	// Integration: Mother spawns taskprocess filter, passes tuples, receives filtered outputs, enforces dedup, then kills.
	taskExe := buildTaskProcess(t)
	logDir, _ := os.MkdirTemp("", "mother-int-logs-*")
	t.Cleanup(func() { os.RemoveAll(logDir) })

	m, outbox := newTestMother(t, logDir)

	// Start filter task
	m.Inbox <- Message{
		opcode: 'T',
		components: [][]byte{
			[]byte("1"),
			[]byte(taskExe),
			[]byte("filter -pattern FOO"),
		},
	}
	waitForTask(t, m, 1)
	t.Logf("started filter task 1 with binary %s", taskExe)

	// Send tuples
	tuples := []struct {
		id   string
		line string
	}{
		{"tid-1", "this has FOO inside"},
		{"tid-2", "no match here"},
		{"tid-3", "FOO at start"},
	}
	for _, tt := range tuples {
		m.Inbox <- Message{
			opcode: 't',
			components: [][]byte{
				[]byte("1"),
				[]byte(tt.id),
				[]byte("mock key"), // key
				[]byte(tt.line),
			},
		}
		t.Logf("sent tuple id=%s key=mock key line=%q", tt.id, tt.line)
	}

	// Expect two outputs (lines containing FOO)
	expected := map[string]bool{
		"this has FOO inside": true,
		"FOO at start":        true,
	}
	received := map[string]bool{}
	for len(received) < len(expected) {
		select {
		case msg := <-outbox:
			if msg.opcode == 'u' {
				t.Logf("received update: taskID=%s vm=%s pid=%s exe=%s log=%s",
					string(msg.components[0]),
					string(msg.components[1]),
					string(msg.components[2]),
					string(msg.components[3]),
					string(msg.components[4]),
				)
				continue
			}
			if msg.opcode == 'D' {
				t.Fatalf("unexpected death during filter test: %+v", msg)
			}
			if msg.opcode != 'r' {
				t.Fatalf("unexpected opcode: %c", msg.opcode)
			}
			if len(msg.components) != 4 || string(msg.components[0]) != "1" {
				t.Fatalf("bad components: %+v", msg.components)
			}
			received[string(msg.components[3])] = true
			t.Logf("received output tupleID=%s key=%s value=%q", string(msg.components[1]), string(msg.components[2]), string(msg.components[3]))
		case <-time.After(2 * time.Second):
			th := taskHandle(m, 1)
			state := "nil"
			if th != nil && th.cmd != nil && th.cmd.ProcessState != nil {
				state = th.cmd.ProcessState.String()
			}
			logData := logContents(logDir, 1)
			t.Fatalf("timeout waiting for outputs; process state=%s log=%s", state, strings.TrimSpace(logData))
		}
	}

	// Duplicate suppression: resend a tuple ID
	m.Inbox <- Message{
		opcode: 't',
		components: [][]byte{
			[]byte("1"),
			[]byte("tid-1"),
			[]byte("this has FOO inside"),
			[]byte("this has FOO inside"),
		},
	}
	t.Log("sending duplicate tuple tid-1 to verify suppression")
	select {
	case msg := <-outbox:
		if msg.opcode == 'u' {
			t.Logf("received update message during duplicate check: %+v", msg)
		} else {
			t.Fatalf("unexpected output on duplicate: %+v", msg)
		}
	case <-time.After(500 * time.Millisecond):
		// ok
	}

	// kill task
	m.Inbox <- Message{opcode: 'K', components: [][]byte{[]byte("1")}}
	t.Log("killed task 1")
}

func TestMotherAndTaskProcess_TransformIntegration(t *testing.T) {
	// Integration: transform operator should select fields 1 and 3.
	taskExe := buildTaskProcess(t)
	logDir, _ := os.MkdirTemp("", "mother-int-logs-*")
	t.Cleanup(func() { os.RemoveAll(logDir) })

	m, outbox := newTestMother(t, logDir)

	m.Inbox <- Message{
		opcode: 'T',
		components: [][]byte{
			[]byte("2"),
			[]byte(taskExe),
			[]byte("transform -fields 1,3 -delim ,"),
		},
	}
	waitForTask(t, m, 2)
	t.Logf("started transform task 2 with binary %s", taskExe)

	m.Inbox <- Message{
		opcode: 't',
		components: [][]byte{
			[]byte("2"),
			[]byte("tid-x"),
			[]byte("mock key"), // key
			[]byte("A,B,C"),
		},
	}
	t.Log("sent tuple tid-x mock key line A,B,C")

	select {
	case msg := <-outbox:
		if msg.opcode == 'u' {
			t.Logf("received update: taskID=%s vm=%s pid=%s exe=%s log=%s",
				string(msg.components[0]),
				string(msg.components[1]),
				string(msg.components[2]),
				string(msg.components[3]),
				string(msg.components[4]),
			)
			// wait for next message
			select {
			case msg = <-outbox:
			case <-time.After(time.Second):
				t.Fatalf("timeout waiting for transform output")
			}
		}
		if msg.opcode == 'D' {
			t.Fatalf("unexpected death during transform test: %+v", msg)
		}
		if msg.opcode != 'r' || string(msg.components[0]) != "2" || len(msg.components) != 4 {
			t.Fatalf("unexpected msg: %+v", msg)
		}
		if got := string(msg.components[3]); got != "A,C" {
			t.Fatalf("expected A,C got %q", got)
		}
		t.Logf("received transformed output tupleID=%s key=%s value=%q", string(msg.components[1]), string(msg.components[2]), string(msg.components[3]))
	case <-time.After(time.Second):
		t.Fatalf("timeout waiting for transform output")
	}

	// kill task
	m.Inbox <- Message{opcode: 'K', components: [][]byte{[]byte("2")}}
	t.Log("killed task 2")
}

func TestMotherAndTaskProcess_AggregateIntegration(t *testing.T) {
	// Integration: aggregate by key in column 2, counts increment per key.
	taskExe := buildTaskProcess(t)
	logDir, _ := os.MkdirTemp("", "mother-int-logs-*")
	t.Cleanup(func() { os.RemoveAll(logDir) })

	m, outbox := newTestMother(t, logDir)

	m.Inbox <- Message{
		opcode: 'T',
		components: [][]byte{
			[]byte("3"),
			[]byte(taskExe),
			[]byte("aggregate -key 2 -delim ,"),
		},
	}
	waitForTask(t, m, 3)
	t.Logf("started aggregate task 3 with binary %s", taskExe)

	lines := []string{
		"x,KEY,one",
		"y,KEY,two",
		"z,KEY,three",
	}
	for i, line := range lines {
		m.Inbox <- Message{
			opcode: 't',
			components: [][]byte{
				[]byte("3"),
				[]byte(fmt.Sprintf("tid-%d", i)),
				[]byte("mock key"), // key
				[]byte(line),
			},
		}
		t.Logf("sent tuple tid-%d line=%q", i, line)
	}

	expected := []string{"KEY,1", "KEY,2", "KEY,3"}
	got := []string{}
	for len(got) < len(expected) {
		select {
		case msg := <-outbox:
			if msg.opcode == 'u' {
				t.Logf("received update: taskID=%s vm=%s pid=%s exe=%s log=%s",
					string(msg.components[0]),
					string(msg.components[1]),
					string(msg.components[2]),
					string(msg.components[3]),
					string(msg.components[4]),
				)
				continue
			}
			if msg.opcode == 'D' {
				t.Fatalf("unexpected death during aggregate test: %+v", msg)
			}
			if msg.opcode != 'r' || string(msg.components[0]) != "3" || len(msg.components) != 4 {
				t.Fatalf("unexpected msg: %+v", msg)
			}
			stage := string(msg.components[0])
			tupleID := string(msg.components[1])
			key := string(msg.components[2])
			val := string(msg.components[3])
			got = append(got, val)
			t.Logf("received aggregate output stage=%s tupleID=%s key=%s value=%q", stage, tupleID, key, val)
		case <-time.After(time.Second):
			t.Fatalf("timeout waiting for aggregate output")
		}
	}

	for i := range expected {
		if got[i] != expected[i] {
			t.Fatalf("aggregate output[%d]=%q want %q", i, got[i], expected[i])
		}
	}

	m.Inbox <- Message{opcode: 'K', components: [][]byte{[]byte("3")}}
	t.Log("killed task 3")
}

func TestMotherAndTaskProcess_KillStopsOutput(t *testing.T) {
	// Integration: after kill, no further outputs should be produced.
	taskExe := buildTaskProcess(t)
	logDir, _ := os.MkdirTemp("", "mother-int-logs-*")
	t.Cleanup(func() { os.RemoveAll(logDir) })

	m, outbox := newTestMother(t, logDir)

	m.Inbox <- Message{
		opcode: 'T',
		components: [][]byte{
			[]byte("4"),
			[]byte(taskExe),
			[]byte("filter -pattern X"),
		},
	}
	waitForTask(t, m, 4)
	t.Logf("started filter task 4 with binary %s", taskExe)

	// send one tuple and consume it
	m.Inbox <- Message{
		opcode: 't',
		components: [][]byte{
			[]byte("4"), []byte("tid-1"), []byte("mock key"),
			[]byte("has X"),
		},
	}
	t.Log("sent tuple tid-1 line has X")
	firstTimeout := time.After(time.Second)
	for {
		select {
		case msg := <-outbox:
			if msg.opcode == 'u' {
				t.Logf("received update: taskID=%s vm=%s pid=%s exe=%s log=%s",
					string(msg.components[0]),
					string(msg.components[1]),
					string(msg.components[2]),
					string(msg.components[3]),
					string(msg.components[4]),
				)
				continue
			}
			if msg.opcode == 'r' {
				t.Logf("received first output tupleID=%s key=%s value=%q", string(msg.components[1]), string(msg.components[2]), string(msg.components[3]))
				goto gotFirst
			}
		case <-firstTimeout:
			t.Fatalf("timeout waiting for first output")
		}
	}
gotFirst:

	// kill task
	m.Inbox <- Message{opcode: 'K', components: [][]byte{[]byte("4")}}
	t.Log("killed task 4")
	time.Sleep(100 * time.Millisecond)

	// send another tuple; expect no output
	m.Inbox <- Message{
		opcode: 't',
		components: [][]byte{
			[]byte("4"), []byte("tid-2"), []byte("mock key"),
			[]byte("has X too"),
		},
	}
	t.Log("sent tuple tid-2 after kill; expect no output")
	select {
	case msg := <-outbox:
		// Allow D notifications; fail on actual outputs.
		if msg.opcode == 'D' {
			errStr := ""
			if len(msg.components) > 1 {
				errStr = string(msg.components[1])
			}
			t.Logf("received D after kill (expected): taskID=%s err=%s", string(msg.components[0]), errStr)
		} else {
			t.Fatalf("unexpected output after kill: %+v", msg)
		}
	case <-time.After(500 * time.Millisecond):
		// ok, no output
	}

	// ensure task removed
	m.tasksMu.Lock()
	_, exists := m.tasks[4]
	m.tasksMu.Unlock()
	if exists {
		t.Fatalf("task still present after kill")
	}
}

func TestMotherAndTaskProcess_UnexpectedExitSendsD(t *testing.T) {
	// Integration: a crashing/short-lived task triggers a 'D' message to leader.
	logDir, _ := os.MkdirTemp("", "mother-int-logs-*")
	t.Cleanup(func() { os.RemoveAll(logDir) })

	m, outbox := newTestMother(t, logDir)

	th := &TaskHandle{
		id:     9,
		opExe:  "/bin/sh",
		opArgs: []string{"-c", "exit 0"},
		seen:   make(map[string]struct{}),
		killCh: make(chan struct{}),
		doneCh: make(chan struct{}),
	}

	// register task handle so killTask can clean up
	m.tasksMu.Lock()
	m.tasks[9] = th
	m.tasksMu.Unlock()

	if err := m.spawnTask(th); err != nil {
		t.Fatalf("spawnTask error: %v", err)
	}
	t.Logf("spawned short-lived task 9 with pid=%d", th.cmd.Process.Pid)

	gotUpdate := false
	gotDeath := false
	deadline := time.After(2 * time.Second)
	for !gotUpdate || !gotDeath {
		select {
		case msg := <-outbox:
			if msg.opcode == 'u' {
				gotUpdate = true
				t.Logf("received update for task 9: taskID=%s vm=%s pid=%s exe=%s log=%s",
					string(msg.components[0]),
					string(msg.components[1]),
					string(msg.components[2]),
					string(msg.components[3]),
					string(msg.components[4]),
				)
				continue
			}
			if msg.opcode == 'D' && msg.recipient == 'L' {
				gotDeath = true
				if string(msg.components[0]) != "9" {
					t.Fatalf("expected task id 9, got %q", string(msg.components[0]))
				}
				t.Logf("outbox received D message for task 9: taskID=%s err=%s",
					string(msg.components[0]),
					strings.Join(bytesToStrings(msg.components[1:]), ","),
				)
				continue
			}
			t.Fatalf("unexpected message: %+v", msg)
		case <-deadline:
			t.Fatalf("timeout waiting for update/death messages (gotUpdate=%v gotDeath=%v)", gotUpdate, gotDeath)
		}
	}

	// stop restart loop
	m.handleKillTask(Message{opcode: 'K', components: [][]byte{[]byte("9")}})
	t.Log("killed task 9 after unexpected exit handling")
}

func TestMotherAndTaskProcess_IdleKill(t *testing.T) {
	logDir, _ := os.MkdirTemp("", "mother-int-logs-*")
	t.Cleanup(func() { os.RemoveAll(logDir) })

	m, outbox := newTestMother(t, logDir)

	m.Inbox <- Message{
		opcode: 'T',
		components: [][]byte{
			[]byte("5"),
			[]byte("/bin/cat"), // simple binary
			[]byte(""),
		},
	}
	waitForTask(t, m, 5)
	t.Log("started task 5 for idle kill test")

	deadline := time.After(7 * time.Second)
	gotDeath := false
	for !gotDeath {
		select {
		case msg := <-outbox:
			if msg.opcode == 'u' {
				t.Logf("update: taskID=%s vm=%s pid=%s exe=%s log=%s",
					string(msg.components[0]),
					string(msg.components[1]),
					string(msg.components[2]),
					string(msg.components[3]),
					string(msg.components[4]),
				)
				continue
			}
			if msg.opcode == 'D' {
				t.Logf("received D for idle task: taskID=%s err=%s", string(msg.components[0]), strings.Join(bytesToStrings(msg.components[1:]), ","))
				gotDeath = true
				break
			}
		case <-deadline:
			t.Fatalf("timeout waiting for idle kill")
		}
	}
}
