package main

import (
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"
)

// Minimal globals to satisfy imports when main.go is not part of the build.
const (
	RING_ADDR_BITS        = 16
	PRESENCE_DEAD_TIMEOUT = 3000
	PRESENCE_GOSSIP_INTVL = 50
	TCP_PORT              = 8889
)

var (
	server_udps          []net.UDPAddr
	server_tcps          []net.TCPAddr
	server_contact_queue []net.UDPAddr
	server_ip_to_vmID    map[string]int
	self_vmID            int
	self_networkID       string
	bytes_sent           int64
	MAX_UDP_SIZE         = 64 * 1024
	WARMUP_PERIOD        = 5 * time.Second
	init_time            time.Time
)

func testLogf(format string, args ...interface{}) {
	ts := time.Now().Format(time.RFC3339Nano)
	fmt.Printf("%s ", ts)
	fmt.Printf(format, args...)
}

// Integration test: push 20k tuples through Mother into a real taskprocess binary as fast as possible.
func TestMotherTaskProcessThroughput20k(t *testing.T) {
	const totalTuples = 20000

	// Require built taskprocess binary in repo root.
	if _, err := os.Stat("./taskprocess"); err != nil {
		t.Skip("taskprocess binary not found; build with: go build -tags taskprocess -o taskprocess TaskProcess.go")
	}

	// Set globals Mother expects.
	self_vmID = 1
	udpAddr, _ := net.ResolveUDPAddr("udp", "127.0.0.1:0")
	server_udps = []net.UDPAddr{*udpAddr}

	outbox := make(chan Message, totalTuples*2)
	var m Mother
	logDir := filepath.Join(t.TempDir(), "motherly_logs")
	if err := mother_init(&m, logDir); err != nil {
		t.Fatalf("mother_init failed: %v", err)
	}
	m.OutboxPostOffice = outbox

	// Drain outbox and count results.
	resultCh := make(chan int, 1)
	go func() {
		count := 0
		for msg := range outbox {
			if msg.opcode == 'r' {
				count++
				if count%5000 == 0 {
					testLogf("[info] collected %d results so far\n", count)
				}
				if count >= totalTuples {
					resultCh <- count
					return
				}
			}
		}
	}()

	// Start a taskprocess filter that keeps all lines containing "A".
	startMsg := Message{
		opcode:     'T',
		components: [][]byte{[]byte("1"), []byte("./taskprocess"), []byte("filter|-pattern|A")},
	}
	testLogf("[info] starting taskprocess for throughput test\n")
	m.handleNewTask(startMsg)
	// Prevent idle timeout during the flood.
	m.tasksMu.Lock()
	if th := m.tasks[1]; th != nil {
		th.lastActivity = time.Now().Add(10 * time.Minute)
	}
	m.tasksMu.Unlock()

	// Small delay to let process start.
	testLogf("[info] waiting briefly for taskprocess startup\n")
	time.Sleep(200 * time.Millisecond)

	// Flood 20k tuples.
	for i := 0; i < totalTuples; i++ {
		payload := fmt.Sprintf("A%d", i)
		tupleMsg := Message{
			opcode: 't',
			components: [][]byte{
				[]byte("1"),                 // stageID / taskID
				[]byte(strconv.Itoa(i + 1)), // tupleID
				[]byte(""),                  // key (unused)
				[]byte(payload),             // value
			},
		}
		m.handleMessage(tupleMsg)
		if (i+1)%5000 == 0 {
			testLogf("[info] sent %d tuples\n", i+1)
		}
	}

	// Wait for all results or timeout.
	select {
	case got := <-resultCh:
		if got != totalTuples {
			t.Fatalf("expected %d results, got %d", totalTuples, got)
		}
		testLogf("[info] received all %d results\n", got)
	case <-time.After(30 * time.Second):
		t.Fatalf("timed out waiting for %d results", totalTuples)
	}

	// Cleanup task and Mother.
	testLogf("[info] cleaning up task and Mother\n")
	m.handleKillTask(Message{opcode: 'K', components: [][]byte{[]byte("1")}})
	m.stop()
}
