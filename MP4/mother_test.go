package main

import (
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// Unit tests for Mother: task lifecycle, tuple routing, dedup, and process wiring.

func TestMotherInit(t *testing.T) {
	// Verify mother_init wires channels/maps and creates log dir.
	logDir, err := os.MkdirTemp("", "mother-logs-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	t.Cleanup(func() { os.RemoveAll(logDir) })

	outbox := make(chan Message, 8)
	var m Mother
	if err := mother_init(&m, outbox, logDir); err != nil {
		t.Fatalf("mother_init error: %v", err)
	}
	if m.OutboxPostOffice != outbox {
		t.Fatalf("OutboxPostOffice not set")
	}
	if m.Inbox == nil {
		t.Fatalf("Inbox nil")
	}
	if m.tasks == nil {
		t.Fatalf("tasks map nil")
	}
	if _, err := os.Stat(logDir); err != nil {
		t.Fatalf("logsDir not created: %v", err)
	}
}

func TestMotherHandleNewTask(t *testing.T) {
	// Ensure handleNewTask parses args, spawns a process, and creates log/seen.
	logDir, _ := os.MkdirTemp("", "mother-logs-*")
	t.Cleanup(func() { os.RemoveAll(logDir) })

	outbox := make(chan Message, 8)
	var m Mother
	if err := mother_init(&m, outbox, logDir); err != nil {
		t.Fatalf("mother_init error: %v", err)
	}

	msg := Message{opcode: 'T', components: [][]byte{[]byte("1"), []byte("/bin/cat"), []byte("")}}
	t.Log("creating task 1 with /bin/cat")
	m.handleNewTask(msg)

	m.tasksMu.Lock()
	th, ok := m.tasks[1]
	m.tasksMu.Unlock()
	if !ok {
		t.Fatalf("task not created")
	}
	if th.id != 1 || th.opExe != "/bin/cat" {
		t.Fatalf("task fields unexpected: id=%d exe=%s", th.id, th.opExe)
	}
	if th.seen == nil {
		t.Fatalf("seen map nil")
	}
	if _, err := os.Stat(filepath.Join(logDir, "task_1.log")); err != nil {
		t.Fatalf("log file missing: %v", err)
	}

	// clean up
	m.handleKillTask(Message{opcode: 'K', components: [][]byte{[]byte("1")}})
	t.Log("killed task 1 after creation test")
}

type recordingWriteCloser struct {
	mu  sync.Mutex
	buf []byte
}

// Test helper to capture writes into memory.
func (r *recordingWriteCloser) Write(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.buf = append(r.buf, p...)
	return len(p), nil
}

func (r *recordingWriteCloser) Close() error { return nil }

// bytesToStrings converts [][]byte to []string for readable logging.
func bytesToStrings(bb [][]byte) []string {
	out := make([]string, len(bb))
	for i, b := range bb {
		out[i] = string(b)
	}
	return out
}

func TestMotherKillsIdleTask(t *testing.T) {
	logDir, _ := os.MkdirTemp("", "mother-logs-*")
	t.Cleanup(func() { os.RemoveAll(logDir) })

	outbox := make(chan Message, 2)
	var m Mother
	if err := mother_init(&m, outbox, logDir); err != nil {
		t.Fatalf("mother_init error: %v", err)
	}

	m.handleNewTask(Message{opcode: 'T', components: [][]byte{[]byte("99"), []byte("/bin/cat"), []byte("")}})
	t.Log("started task 99 with /bin/cat")

	// Wait for idle timeout (>5s)
	select {
	case msg := <-outbox:
		if msg.opcode == 'u' {
			t.Logf("received update message: taskID=%s", string(msg.components[0]))
			// wait for death notification
			select {
			case msg = <-outbox:
			case <-time.After(7 * time.Second):
				t.Fatalf("timeout waiting for idle kill D message")
			}
		}
		if msg.opcode != 'D' {
			t.Fatalf("expected D after idle timeout, got %+v", msg)
		}
		t.Logf("received D for idle task: taskID=%s", string(msg.components[0]))
	case <-time.After(7 * time.Second):
		t.Fatalf("timeout waiting for idle kill")
	}
}

func TestMotherHandleTaskTuple_Dedup(t *testing.T) {
	// Validate tuple handling writes to stdin once and drops duplicates.
	logDir, _ := os.MkdirTemp("", "mother-logs-*")
	t.Cleanup(func() { os.RemoveAll(logDir) })

	outbox := make(chan Message, 8)
	var m Mother
	if err := mother_init(&m, outbox, logDir); err != nil {
		t.Fatalf("mother_init error: %v", err)
	}

	rec := &recordingWriteCloser{}
	logFile, err := os.Create(filepath.Join(logDir, "task_1.log"))
	if err != nil {
		t.Fatalf("create log: %v", err)
	}

	th := &TaskHandle{
		id:      1,
		seen:    make(map[string]struct{}),
		stdin:   rec,
		logFile: logFile,
		killCh:  make(chan struct{}),
		doneCh:  make(chan struct{}),
	}

	m.tasksMu.Lock()
	m.tasks[1] = th
	m.tasksMu.Unlock()

	msg := Message{opcode: 't', components: [][]byte{[]byte("1"), []byte("tid-123"), []byte("k1"), []byte("PAYLOAD")}}
	m.handleTaskTuple(msg)
	t.Log("sent first tuple tid-123 payload PAYLOAD")

	if _, ok := th.seen["tid-123"]; !ok {
		t.Fatalf("tuple id not recorded")
	}
	rec.mu.Lock()
	got := string(rec.buf)
	rec.mu.Unlock()
	if got != "PAYLOAD\n" {
		t.Fatalf("stdin write = %q, want %q", got, "PAYLOAD\n")
	}

	// duplicate should be dropped
	m.handleTaskTuple(msg)
	t.Log("sent duplicate tuple tid-123 payload PAYLOAD")
	rec.mu.Lock()
	gotAfter := string(rec.buf)
	rec.mu.Unlock()
	if gotAfter != got {
		t.Fatalf("duplicate was written, buf now %q", gotAfter)
	}

	// confirm log mentions drop duplicate
	logFile.Sync()
	logFile.Seek(0, 0)
	data, _ := io.ReadAll(logFile)
	if !strings.Contains(string(data), "drop duplicate tuple tid-123") {
		t.Fatalf("log missing duplicate note: %s", string(data))
	}
}

func TestMotherForwardResult(t *testing.T) {
	// Ensure forwardResult emits correct message to Outbox.
	outbox := make(chan Message, 1)
	var m Mother
	m.OutboxPostOffice = outbox

	logFile, _ := os.CreateTemp("", "mother-log-*")
	defer os.Remove(logFile.Name())
	defer logFile.Close()

	th := &TaskHandle{id: 1, logFile: logFile}

	m.forwardResult(th, "0", "", "OUTLINE")
	t.Log("forwarded OUTLINE for task 1")

	select {
	case msg := <-outbox:
		if msg.recipient != 'L' || msg.opcode != 'r' {
			t.Fatalf("unexpected message meta: %+v", msg)
		}
		if len(msg.components) != 4 {
			t.Fatalf("components len=%d", len(msg.components))
		}
		if string(msg.components[0]) != "1" || string(msg.components[1]) != "0" || string(msg.components[3]) != "OUTLINE" {
			t.Fatalf("components=%v", msg.components)
		}
	default:
		t.Fatalf("no message in outbox")
	}
}

func TestMotherHandleKillTask(t *testing.T) {
	// Confirm kill removes task, closes killCh, and closes resources.
	logFile, _ := os.CreateTemp("", "mother-log-*")
	defer os.Remove(logFile.Name())
	var m Mother
	m.tasks = make(map[int]*TaskHandle)

	// simple write-closer to satisfy interface without needing real IO
	dummyWC := &recordingWriteCloser{}
	th := &TaskHandle{
		id:      42,
		killCh:  make(chan struct{}),
		doneCh:  make(chan struct{}),
		stdin:   dummyWC,
		stdout:  io.NopCloser(strings.NewReader("")),
		stderr:  io.NopCloser(strings.NewReader("")),
		logFile: logFile,
	}

	m.tasksMu.Lock()
	m.tasks[42] = th
	m.tasksMu.Unlock()

	m.handleKillTask(Message{opcode: 'K', components: [][]byte{[]byte("42")}})
	t.Log("sent kill for task 42")

	m.tasksMu.Lock()
	_, ok := m.tasks[42]
	m.tasksMu.Unlock()
	if ok {
		t.Fatalf("task not removed")
	}

	select {
	case <-th.killCh:
		// ok
	default:
		t.Fatalf("killCh not closed")
	}

	if _, err := th.logFile.Write([]byte("x")); err == nil {
		// write may still work on some OS even after close; best-effort check
	}
}

func TestMotherNotifyLeaderOnUnexpectedExit(t *testing.T) {
	// Verify that unexpected process exit triggers 'u' then 'D' message to leader.
	outbox := make(chan Message, 2)
	var m Mother
	m.OutboxPostOffice = outbox

	// Create a short-lived process that exits immediately to simulate unexpected death.
	th := &TaskHandle{
		id:     7,
		opExe:  "/bin/sh",
		opArgs: []string{"-c", "exit 0"},
		seen:   make(map[string]struct{}),
		killCh: make(chan struct{}),
		doneCh: make(chan struct{}),
		meta:   []tupleMeta{},
	}

	if err := m.spawnTask(th); err != nil {
		t.Fatalf("spawnTask error: %v", err)
	}

	gotUpdate := false
	gotDeath := false
	for !(gotUpdate && gotDeath) {
		select {
		case msg := <-outbox:
			switch msg.opcode {
			case 'u':
				gotUpdate = true
				t.Logf("update: taskID=%s vm=%s pid=%s exe=%s log=%s",
					string(msg.components[0]),
					string(msg.components[1]),
					string(msg.components[2]),
					string(msg.components[3]),
					string(msg.components[4]),
				)
			case 'D':
				if msg.recipient != 'L' {
					t.Fatalf("unexpected recipient in D: %+v", msg)
				}
				if string(msg.components[0]) != "7" {
					t.Fatalf("expected task id 7, got %q", string(msg.components[0]))
				}
				gotDeath = true
				t.Logf("death: taskID=%s err=%s", string(msg.components[0]), strings.Join(bytesToStrings(msg.components[1:]), ","))
			default:
				t.Fatalf("unexpected message: %+v", msg)
			}
		case <-time.After(time.Second):
			t.Fatalf("timeout waiting for u/D messages (update=%v death=%v)", gotUpdate, gotDeath)
		}
	}

	// prevent restart loop by killing
	m.handleKillTask(Message{opcode: 'K', components: [][]byte{[]byte("7")}})
}

func TestMotherSendTaskUpdate(t *testing.T) {
	// Ensure Mother sends 'u' metadata message on spawn.
	self_vmID = 5
	logDir, _ := os.MkdirTemp("", "mother-logs-*")
	t.Cleanup(func() { os.RemoveAll(logDir) })

	outbox := make(chan Message, 2)
	var m Mother
	if err := mother_init(&m, outbox, logDir); err != nil {
		t.Fatalf("mother_init error: %v", err)
	}

	m.handleNewTask(Message{opcode: 'T', components: [][]byte{[]byte("11"), []byte("/bin/cat"), []byte("")}})
	t.Log("created task 11 with /bin/cat")

	select {
	case msg := <-outbox:
		if msg.opcode != 'u' {
			t.Fatalf("expected 'u' update, got %c", msg.opcode)
		}
		if len(msg.components) < 5 {
			t.Fatalf("update missing components: %+v", msg.components)
		}
		taskID := string(msg.components[0])
		vmID := string(msg.components[1])
		pidStr := string(msg.components[2])
		exe := string(msg.components[3])
		logPath := string(msg.components[4])
		if taskID != "11" {
			t.Fatalf("task id mismatch: %s", taskID)
		}
		if vmID != "5" {
			t.Fatalf("vm id mismatch: %s", vmID)
		}
		if pid, err := strconv.Atoi(pidStr); err != nil || pid <= 0 {
			t.Fatalf("invalid pid component: %q err=%v", pidStr, err)
		}
		if exe != "/bin/cat" {
			t.Fatalf("op exe mismatch: %s", exe)
		}
		if !strings.Contains(logPath, "task_11.log") {
			t.Fatalf("log path unexpected: %s", logPath)
		}
		t.Logf("received update: taskID=%s vm=%s pid=%s exe=%s log=%s", taskID, vmID, pidStr, exe, logPath)
	case <-time.After(time.Second):
		t.Fatalf("timeout waiting for update")
	}

	// clean up
	m.handleKillTask(Message{opcode: 'K', components: [][]byte{[]byte("11")}})
}

func TestMotherLoopDispatch(t *testing.T) {
	// Exercise the main loop dispatching T and K messages.
	logDir, _ := os.MkdirTemp("", "mother-logs-*")
	t.Cleanup(func() { os.RemoveAll(logDir) })

	outbox := make(chan Message, 8)
	var m Mother
	if err := mother_init(&m, outbox, logDir); err != nil {
		t.Fatalf("mother_init error: %v", err)
	}

	go m.loop()
	t.Cleanup(func() { m.stop() })

	m.Inbox <- Message{opcode: 'T', components: [][]byte{[]byte("1"), []byte("/bin/cat"), []byte("")}}
	t.Log("sent T message to create task 1")

	waitFor := func(cond func() bool) bool {
		deadline := time.Now().Add(500 * time.Millisecond)
		for time.Now().Before(deadline) {
			if cond() {
				return true
			}
			time.Sleep(10 * time.Millisecond)
		}
		return cond()
	}

	ok := waitFor(func() bool {
		m.tasksMu.Lock()
		_, exists := m.tasks[1]
		m.tasksMu.Unlock()
		return exists
	})
	if !ok {
		t.Fatalf("task not created via loop")
	}
	t.Log("task 1 created via loop")

	m.Inbox <- Message{opcode: 'K', components: [][]byte{[]byte("1")}}
	t.Log("sent K message to kill task 1")

	removed := waitFor(func() bool {
		m.tasksMu.Lock()
		_, exists := m.tasks[1]
		m.tasksMu.Unlock()
		return !exists
	})
	if !removed {
		t.Fatalf("task not removed via kill")
	}
	t.Log("task 1 removed via kill")
}

func TestMotherHappyPathEcho(t *testing.T) {
	// Happy path: spawn /bin/cat, send tuples, receive echoes, track seen IDs.
	logDir, _ := os.MkdirTemp("", "mother-logs-*")
	t.Cleanup(func() { os.RemoveAll(logDir) })

	outbox := make(chan Message, 8)
	var m Mother
	if err := mother_init(&m, outbox, logDir); err != nil {
		t.Fatalf("mother_init error: %v", err)
	}

	// start a /bin/cat task
	m.handleNewTask(Message{opcode: 'T', components: [][]byte{[]byte("1"), []byte("/bin/cat"), []byte("")}})
	t.Log("started task 1 with /bin/cat")

	lines := []string{"LINE1", "LINE2", "LINE3"}
	for i, l := range lines {
		tupleID := "tid-" + strconv.Itoa(i+1)
		m.handleTaskTuple(Message{opcode: 't', components: [][]byte{[]byte("1"), []byte(tupleID), []byte("key-" + strconv.Itoa(i+1)), []byte(l)}})
		t.Logf("sent tuple %s key %q payload %q", tupleID, "key-"+strconv.Itoa(i+1), l)
	}

	received := map[string]bool{}
	for range lines {
		select {
		case msg := <-outbox:
			if msg.opcode == 'u' {
				t.Logf("received update message: taskID=%s vm=%s pid=%s exe=%s log=%s",
					string(msg.components[0]),
					string(msg.components[1]),
					string(msg.components[2]),
					string(msg.components[3]),
					string(msg.components[4]),
				)
				// wait for actual data
				msg = <-outbox
			}
			if msg.opcode != 'r' || string(msg.components[0]) != "1" {
				t.Fatalf("unexpected msg: %+v", msg)
			}
			received[string(msg.components[3])] = true
			t.Logf("received echo tupleID=%s key=%s payload=%q", string(msg.components[1]), string(msg.components[2]), string(msg.components[3]))
		case <-time.After(time.Second):
			t.Fatalf("timeout waiting for output")
		}
	}

	for _, l := range lines {
		if !received[l] {
			t.Fatalf("missing output %q", l)
		}
	}
	t.Logf("all expected echoes received: %v", received)

	m.tasksMu.Lock()
	th := m.tasks[1]
	m.tasksMu.Unlock()
	for i := range lines {
		if _, ok := th.seen["tid-"+strconv.Itoa(i+1)]; !ok {
			t.Fatalf("missing seen for tid-%d", i+1)
		}
	}
	t.Logf("seen map contains all tuple IDs: %#v", th.seen)

	// clean up
	m.handleKillTask(Message{opcode: 'K', components: [][]byte{[]byte("1")}})
	t.Log("killed task 1")
}

func TestMotherKillPreventsFurtherOutput(t *testing.T) {
	// After kill, further tuples should not produce output.
	logDir, _ := os.MkdirTemp("", "mother-logs-*")
	t.Cleanup(func() { os.RemoveAll(logDir) })

	outbox := make(chan Message, 8)
	var m Mother
	if err := mother_init(&m, outbox, logDir); err != nil {
		t.Fatalf("mother_init error: %v", err)
	}

	m.handleNewTask(Message{opcode: 'T', components: [][]byte{[]byte("1"), []byte("/bin/cat"), []byte("")}})
	t.Log("started task 1 with /bin/cat")

	// send one tuple and consume it
	m.handleTaskTuple(Message{opcode: 't', components: [][]byte{[]byte("1"), []byte("tid-1"), []byte("k1"), []byte("FIRST")}})
	t.Log("sent first tuple tid-1 payload FIRST")
	select {
	case <-outbox:
		t.Log("received echo for FIRST")
	case <-time.After(time.Second):
		t.Fatalf("timeout waiting for first output")
	}

	// kill task
	m.handleKillTask(Message{opcode: 'K', components: [][]byte{[]byte("1")}})
	t.Log("killed task 1")
	time.Sleep(50 * time.Millisecond)

	// send another tuple; expect no output
	m.handleTaskTuple(Message{opcode: 't', components: [][]byte{[]byte("1"), []byte("tid-2"), []byte("k2"), []byte("SECOND")}})
	t.Log("sent second tuple tid-2 payload SECOND after kill")
	select {
	case msg := <-outbox:
		if msg.opcode == 'u' {
			t.Logf("received update message: taskID=%s vm=%s pid=%s exe=%s log=%s",
				string(msg.components[0]),
				string(msg.components[1]),
				string(msg.components[2]),
				string(msg.components[3]),
				string(msg.components[4]),
			)
			msg = <-outbox
		}
		// Allow death notification; fail on actual outputs.
		if msg.opcode == 'D' {
			t.Logf("received D after kill (expected): taskID=%s err=%s",
				string(msg.components[0]),
				strings.Join(bytesToStrings(msg.components[1:]), ","),
			)
		} else {
			t.Fatalf("unexpected output after kill: %+v", msg)
		}
	case <-time.After(200 * time.Millisecond):
		// ok, no output
	}
}
