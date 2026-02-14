package main

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const TIMEOUT_SECONDS = 5

// Important: taskID is STAGEID, mother CANNOT run multiple tasks for the same Stage on this machine, only 1 task per stage

// handles task processes
//
// 1. spawns new task process when assigned a task
// 2. monitors PIDs for task process
// 3. if task process dies, starts up a new task process
// 4. handles tuple/result communication between main server and task processes
//
// Responsible for managing task processes on a single VM.
//
// Responsibilities:
//  1. Task lifecycle:
//     - On NEW TASK ('T') messages from leader, spawn a TaskProcess with the given (jobID, stage,
//       task index, op_exe, op_args).
//     - Monitor PIDs for all TaskProcesses.
//     - On unexpected task death (or kill_task), restart a new TaskProcess with the same logical
//       identity (jobID, stage, task index).
//
//  2. Tuple routing:
//     - Receive TASK TUPLE ('t') messages from PostOffice (from leader or previous stage).
//     - Demultiplex by (jobID, stage, task index) and forward tuples to the correct TaskProcess
//       via stdin.
//     - Read result tuples from TaskProcess stdout and send TASK RESULT TUPLE ('r') messages back
//       to leader or the next stage.
//
//  3. Exactly-once semantics (when enabled):
//     - For each (jobID, stage, task index), Mother maintains in-memory state for the *local*
//       task process:
//         - set/map of seen input tuple IDs for duplicate detection (so the TaskProcess is
//           never invoked twice on the same input tuple).
//     - Mother also maintains a per-task *local* append-only log file on this VM:
//         - This local log records events such as "input tuple ID processed" and any other
//           state needed to restart the TaskProcess after a crash on the same machine.
//         - The log is stored on the local filesystem (not HyDFS) and is invisible to the rest
//           of the RainStorm cluster; only this Mother reads/writes it.
//     - On task restart (after a PID death or kill -9 on this VM), Mother:
//         - uses the logical task identity (jobID, stage, task index) to locate the corresponding
//           local log file,
//         - replays the local log to reconstruct its seen-input state and any other per-task
//           state needed,
//         - then resumes feeding new tuples to the restarted TaskProcess.
//     - Mother still sends ack messages upstream (to the previous stage / leader) and can
//       receive acks from downstream, but it does *not* write any task-tracking information
//       into HyDFS: that responsibility belongs to the leader.
//
//  4. Local logging (for demo):
//     - Maintain a local log file per task (on this VM) and log:
//         - task start/restart events,
//         - each output tuple and any rejected duplicates,
//         - current tuples/sec rate (for monitoring).
//     - Periodically (e.g., every second) report tuples/sec per task to the leader's
//       ResourceManager for autoscaling decisions.
//
//  5. Autoscaling support:
//     - Respond to leader commands to add/remove tasks in specific stages.
//     - Ensure no tuples are dropped when scaling; at-least-once semantics are sufficient
//       when autoscale_enabled = true.
//
//  6. Task metadata reporting for `list_tasks` (demo requirement):
//     - The leader implements a `list_tasks` CLI command that must print, for each RainStorm
//       task process: VM ID, PID, op_exe, and the *local* log file path.
//     - To support this, Mother must inform the leader whenever a task is created or restarted:
//         - After a successful spawn in `spawnTask`, Mother sends a small control message back
//           to the leader with opcode 'u' (for "update task metadata") and recipient 'L'.
//         - Suggested 'u' message format:
//               recipient = 'L'
//               opcode    = 'u'
//               components = [
//                   []byte(taskID),          // numeric task ID as string
//                   []byte(strconv.Itoa(self_vmID)), // this VM's ID
//                   []byte(strconv.Itoa(th.cmd.Process.Pid)), // OS PID
//                   []byte(th.opExe),        // operator executable path
//                   []byte(localLogPath),    // per-task log file path on this VM
//               ]
//         - On every restart (after an unexpected exit in the Wait() goroutine), Mother sends
//           another 'u' message with the new PID (and same VM, op_exe, log path) so the leader’s
//           in-memory registry stays accurate.
//     - The leader’s RainStorm controller maintains an in-memory table keyed by taskID (and
//       optionally jobID/stage) that stores the latest (VM, PID, op_exe, logPath). When the user
//       runs `list_tasks` on the leader CLI, the leader simply dumps this table.
//     - No separate request/response RPC is needed for `list_tasks`: the 'u' messages keep the
//       leader’s view up to date in a push-based fashion.

// TODO Does process die if nothing sent, check

// TaskHandle tracks a single task process and its local state.
type TaskHandle struct {
	id           int       // numeric task ID (per-leader)
	cmd          *exec.Cmd // OS process for this operator
	stdin        io.WriteCloser
	stdout       io.ReadCloser
	stderr       io.ReadCloser
	opExe        string           // executable name (e.g. "./taskprocess")
	opArgs       []string         // args (e.g. ["filter", "-pattern", "STOP"])
	seen         map[int]struct{} // for local duplicate suppression when enabled
	resultCount  uint64           // number of 'r' messages sent for this task
	inputCount   uint64           // number of lines written to task stdin
	lineOutCount uint64           // number of lines written to stdout
	readDone     chan struct{}    // closed when readTaskStdout finishes
	logFile      *os.File         // local log file for this task
	killCh       chan struct{}    // signals “we deliberately killed this task”
	doneCh       chan struct{}    // signals “task is completely done”
	metaMu       sync.Mutex       // protects pendingMeta queue
	meta         []tupleMeta      // FIFO of tupleID/key for each line sent to child
	lastActivity time.Time        // last time we sent input to the task
}

var recvtMsgCount uint64

// popMeta returns and removes the oldest tuple metadata; returns defaults if empty.
func (m *Mother) popMeta(th *TaskHandle) (int, string) {
	// fmt.Printf("[info] [mother] popMeta\n")
	th.metaMu.Lock()
	defer th.metaMu.Unlock()
	if len(th.meta) == 0 {
		return 0, ""
	}
	meta := th.meta[0]
	th.meta = th.meta[1:]
	return meta.tupleID, meta.key
}

func preview5Bytes(b []byte) string {
	if len(b) <= 5 {
		return string(b)
	}
	return string(b[:5])
}

func preview5String(s string) string {
	if len(s) <= 5 {
		return s
	}
	return s[:5]
}

// taskMarkedDone reports whether the task has been signaled to stop (kill/done).
func (m *Mother) taskMarkedDone(th *TaskHandle) bool {
	select {
	case <-th.killCh:
		return true
	case <-th.doneCh:
		return true
	default:
		return false
	}
}

// tupleMeta tracks tupleID/key pairing for each stdin line.
type tupleMeta struct {
	tupleID int
	key     string
}

// Mother orchestrates task processes on this VM.
type Mother struct {
	// wiring to PostOffice
	Inbox            chan Message   // from PostOffice (RainStorm-related messages)
	OutboxPostOffice chan<- Message // to PostOffice (results, etc.)

	// task tracking
	tasks   map[int]*TaskHandle // taskID -> TaskHandle
	tasksMu sync.Mutex

	// local logging directory
	logsDir string // where to put local logs

	// optional metrics ticker
	resourceReportTicker *time.Ticker // future metrics/autoscale use NOT NEEDED

	stopCh chan struct{}  // shutdown signal
	wg     sync.WaitGroup // tracks goroutines
}

// mother_init prepares the Mother with channels and state.
// setup inbox outbox, empty map task, log directory
// Creates logsDir if specified
func mother_init(m *Mother, logsDir string) error {
	m.Inbox = make(chan Message, 256)
	m.tasks = make(map[int]*TaskHandle)
	m.stopCh = make(chan struct{})
	motherLogf("[info] [mother] init: logsDir=%s\n", logsDir)
	if logsDir != "" {
		m.logsDir = logsDir
		if err := os.MkdirAll(logsDir, 0755); err != nil {
			return fmt.Errorf("mother: create logs dir: %w", err)
		}
	}
	if _, err := os.Stat(logsDir); os.IsNotExist(err) {
		motherLogf("%s does not exist\n", logsDir)
	} else {
		motherLogf("%s exists\n", logsDir)
	}
	return nil
}

// loop is the main dispatcher for inbound messages.
func (m *Mother) loop() {
	motherLogf("[info] [mother] dispatcher loop started, waiting for message\n")
	for {
		select {
		case <-m.stopCh:
			motherLogf("[info] [mother] Shutdown\n")
			// shutdown requested
			return
		case inbound := <-m.Inbox:
			// handle synchronously to avoid races on shared task state
			// motherLogf("[info] [mother] received a message\n")
			m.handleMessage(inbound)
		}
	}
}

// handleMessage routes messages based on opcode.
func (m *Mother) handleMessage(msg Message) {
	// fmt.Printf("[info] [mother] inbound opcode=%c\n", msg.opcode)
	switch msg.opcode {
	case 'T': // new task assignment
		m.handleNewTask(msg)
	case 't': // tuple for task
		recvtMsgCount += 1
		m.handleTaskTuple(msg)
	case 'K': // kill task
		m.handleKillTask(msg)
	default:
		// unknown opcode; ignore
	}
}

// handleNewTask spawns or restarts a task process based on incoming assignment.
// Expected components for opcode 'T':
//
//	[0] = taskID (same as stageID)
//	[1] = opExe (path to the operator binary)
//	[2] = opArgsStr (single string containing all CLI args, e.g. "filter -pattern FOO")
//
// We split opArgsStr with strings.Fields to build the []string passed to exec.Command.
func (m *Mother) handleNewTask(msg Message) {
	if len(msg.components) != 3 {
		motherLogf("[warn] [mother] invalid task assignment: %v\n", msg.components)
		return
	}

	motherLogf("[info] [mother] handleNewTask id=%s opExe=%s args=%s\n", string(msg.components[0]), string(msg.components[1]), string(msg.components[2]))

	taskID := string(msg.components[0])
	opExe := string(msg.components[1])
	opArgsStr := string(msg.components[2])
	opArgs := strings.Split(opArgsStr, "|")
	for i := range opArgs {
		opArgs[i] = strings.Trim(opArgs[i], "\"")
	}
	if len(opArgs) == 0 && strings.TrimSpace(opArgsStr) != "" {
		motherLogf("[warn] [mother] could not parse op args: %q\n", opArgsStr)
		return
	}

	idNum, _ := strconv.Atoi(taskID) // tolerate malformed IDs silently
	if _, exists := m.tasks[idNum]; exists {
		motherLogf("[warn] [mother] task ID that already exists was attempted to be started")
		return
	}

	th := &TaskHandle{
		id:           idNum,
		opExe:        opExe,
		opArgs:       opArgs,
		seen:         make(map[int]struct{}),
		killCh:       make(chan struct{}),
		doneCh:       make(chan struct{}),
		lastActivity: time.Now(),
	}
	m.openLog(th)

	if err := m.spawnTask(th); err != nil {
		motherLogf("[error] [mother] failed to start task %s: %v\n", taskID, err)
		return
	}

	m.tasksMu.Lock()
	m.tasks[idNum] = th
	m.tasksMu.Unlock()
	motherLogf("[info] [mother] task %d registered\n", idNum)
}

// spawnTask launches the child process and attaches readers/monitors.
func (m *Mother) spawnTask(th *TaskHandle) error {
	// Build command from operator executable/args.

	th.cmd = exec.Command(th.opExe, th.opArgs...)
	motherLogf("[info] [mother] spawnTask starting: id=%d exe=%s args=%v len_args=%d\n", th.id, th.opExe, th.opArgs, len(th.opArgs))
	// for index, element := range th.opArgs {
	// 	fmt.Printf("i: %d arg: %v ", index, element)
	// }
	// fmt.Printf("\n")

	var err error
	// Wire pipes to talk to the child process.
	th.stdin, err = th.cmd.StdinPipe()
	if err != nil {
		return fmt.Errorf("stdin pipe: %w", err)
	}
	th.stdout, err = th.cmd.StdoutPipe()
	if err != nil {
		return fmt.Errorf("stdout pipe: %w", err)
	}
	th.stderr, err = th.cmd.StderrPipe()
	if err != nil {
		return fmt.Errorf("stderr pipe: %w", err)
	}

	if err := th.cmd.Start(); err != nil {
		return fmt.Errorf("start: %w", err)
	}
	motherLogf("[info] [mother] spawned task %d pid=%d exe=%s args=%v\n", th.id, th.cmd.Process.Pid, th.opExe, th.opArgs)
	m.logEvent(th, "start pid=%d", th.cmd.Process.Pid)
	m.sendTaskUpdate(th)

	// background reader for stdout -> send results upstream
	m.wg.Add(1)
	th.readDone = make(chan struct{})
	go func() {
		defer m.wg.Done()
		defer close(th.readDone)
		// fmt.Printf("[info] [mother] readTaskStdout in go func\n")
		m.readTaskStdout(th)
	}()

	// monitor for exit/restart
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		// blocks until child process exits
		err := th.cmd.Wait()
		m.logEvent(th, "exit pid=%d err=%v", th.cmd.Process.Pid, err)

		// clean up pipes
		if th.stdin != nil {
			th.stdin.Close()
		}
		if th.stdout != nil {
			th.stdout.Close()
		}
		if th.stderr != nil {
			th.stderr.Close()
		}

		// ensure stdout reader exits before proceeding
		if th.readDone != nil {
			<-th.readDone
			th.readDone = nil
		}

		select {
		case <-th.killCh:
			// expected termination
			close(th.doneCh)
			return
		default:
		}

		// If task is marked done, do not attempt restart.
		if m.taskMarkedDone(th) {
			return
		}

		// unexpected exit: inform leader that a child died
		m.notifyLeaderTaskDied(th, err)

		// unexpected exit: try restart
		if err := m.spawnTask(th); err != nil {
			motherLogf("[error] [mother] restart failed for task %d: %v\n", th.id, err)
			close(th.doneCh)
			return
		}
	}()

	// monitor for idleness and kill if idle beyond threshold
	m.wg.Add(1)
	go func(idNum int) {
		defer m.wg.Done()
		th := m.tasks[idNum]
		ticker := time.NewTicker(500 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-th.killCh:
				return
			case <-th.doneCh:
				return
			case <-ticker.C:
				th.metaMu.Lock()
				last := th.lastActivity
				th.metaMu.Unlock()
				if time.Since(last) > TIMEOUT_SECONDS*time.Second {
					now := time.Now()
					elapsed := now.Sub(last)
					m.logEvent(th, "idle timeout; killing task (lastActivity=%s elapsed=%s)", last.Format(time.RFC3339Nano), elapsed)
					motherLogf("[warn] [mother] idle timeout task=%d lastActivity=%s now=%s elapsed=%s\n", th.id, last.Format(time.RFC3339Nano), now.Format(time.RFC3339Nano), elapsed)
					m.handleKillTask(Message{opcode: 'K', components: [][]byte{[]byte(fmt.Sprintf("%d", th.id))}})
					return
				}
			}
		}
	}(th.id)

	return nil
}

// readTaskStdout streams stdout lines into outbound TASK RESULT messages.
func (m *Mother) readTaskStdout(th *TaskHandle) {
	motherLogf("[info] [mother] readTaskStdout\n")
	reader := bufio.NewReader(th.stdout)
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			// need this since scanner error catch removed, we changed from scanner to readstring in attempt to fix bug
			// bug was in taskprocess
			motherLogf("[warn] [mother] stdout read error for task %d: %v\n", th.id, err)
			break
		}
		// fmt.Printf("[info] [mother] stdout first5=%q\n", preview5String(line))
		atomic.AddUint64(&th.lineOutCount, 1)

		// fmt.Printf("[info] [mother] scanner scanned: %s\n", line)
		tupleID, key := m.popMeta(th)
		// fmt.Printf("[info] [mother] popMeta: (tupleId:%s, key:%s): %s\n", tupleID, key, line)
		m.forwardResult(th, tupleID, key, line)
	}
}

// handleTaskTuple writes incoming tuple data to the task's stdin.
func (m *Mother) handleTaskTuple(msg Message) {

	if len(msg.components) < 4 {
		motherLogf("[warn] [mother] invalid task tuple: %v\n", msg.components)
		return
	}

	stageID := string(msg.components[0])
	idNum, _ := strconv.Atoi(stageID)

	m.tasksMu.Lock()
	th := m.tasks[idNum]
	m.tasksMu.Unlock()
	if th == nil {
		motherLogf("[warn] [mother] tuple for unknown task %d\n", idNum)
		return
	}

	// update last activity
	if time.Now().After(th.lastActivity) {
		th.lastActivity = time.Now()
	}

	tupleID := int_conv(msg.components[1])
	key := string(msg.components[2])
	value := msg.components[3]
	motherLogf("[info] [mother] handleTaskTuple task=%d tupleID=%d key=%s length=%d\n", idNum, tupleID, key, len(value))
	if tupleID != 0 {
		if _, exists := th.seen[tupleID]; exists {
			// m.logEvent(th, "drop duplicate tuple %s", tupleID)
			motherLogf("[info] [mother] drop duplicate tuple %d", tupleID)
			return
		}
		th.seen[tupleID] = struct{}{} // mark seen to suppress dupes
		// fmt.Printf("[info] [mother] marked as seen tuple %s", tupleID)
	}

	// fmt.Printf("writing first5=%q\n", preview5Bytes(value))
	_, err := th.stdin.Write(fmt.Appendf(nil, "%s\n", value))
	if err != nil {
		// best-effort write into child stdin
		motherLogf("[error] [mother] write to task %d: %v\n", idNum, err)

		// resequence the lost message into the queue
		m.handleMessage(msg)
		return
	}

	atomic.AddUint64(&th.inputCount, 1)

	// enqueue tuple metadata for stdout correlation
	th.metaMu.Lock()
	// fmt.Printf("[info] [mother] enqueue tuple metadata\n")
	th.meta = append(th.meta, tupleMeta{tupleID: tupleID, key: key})
	th.metaMu.Unlock()
}

// forwardResult wraps a stdout line and sends it via PostOffice to the leader/downstream.
func (m *Mother) forwardResult(th *TaskHandle, tupleID int, key, line string) {
	var leaderAddr *net.UDPAddr
	if len(server_udps) >= leaderVMID {
		leaderAddr = &server_udps[leaderVMID-1]
	}
	msg := Message{
		udp_addr:  leaderAddr,
		recipient: 'L', // leader
		opcode:    'r',
		components: [][]byte{
			[]byte(fmt.Sprintf("%d", th.id)), // [0] taskID / stageID
			fmt.Appendf(nil, "%d", tupleID),  // [1] tupleID (0 = “no idempotency info” for now)
			[]byte(key),                      // [2] key
			[]byte(line),                     // [3] value (the operator output line)
		},
	}
	atomic.AddUint64(&th.resultCount, 1)
	m.OutboxPostOffice <- msg
	// fmt.Printf("[info] [mother] forwardResult task=%d tupleID=%s key=%s line_first5=%q\n", th.id, tupleID, key, preview5String(line))
	m.logEvent(th, "emit tupleID=%d key=%s line=%q", tupleID, key, line)
}

// handleKillTask terminates a running task if present.
func (m *Mother) handleKillTask(msg Message) {
	if len(msg.components) < 1 {
		return
	}
	idNum, _ := strconv.Atoi(string(msg.components[0])) // ignore parse errors
	motherLogf("[info] [mother] handleKillTask id=%d\n", idNum)

	m.tasksMu.Lock()
	th := m.tasks[idNum]
	delete(m.tasks, idNum)
	m.tasksMu.Unlock()

	if th == nil {
		return
	}

	close(th.killCh)
	// notify leader that the task was killed (even if requested)
	m.notifyLeaderTaskDied(th, fmt.Errorf("killed"))
	if th.cmd != nil && th.cmd.Process != nil {
		th.cmd.Process.Kill()
	}
	if th.stdin != nil {
		th.stdin.Close()
	}
	if th.stdout != nil {
		th.stdout.Close()
	}
	if th.stderr != nil {
		th.stderr.Close()
	}
	if th.logFile != nil {
		th.logFile.Close()
	}
}

// stop signals the Mother to exit its loop and wait for goroutines.
func (m *Mother) stop() {
	close(m.stopCh)
	if m.resourceReportTicker != nil {
		m.resourceReportTicker.Stop()
	}
	m.wg.Wait()
	m.tasksMu.Lock()
	for _, th := range m.tasks {
		if th.cmd != nil && th.cmd.Process != nil {
			th.cmd.Process.Kill()
		}
		if th.stdin != nil {
			th.stdin.Close()
		}
		if th.stdout != nil {
			th.stdout.Close()
		}
		if th.stderr != nil {
			th.stderr.Close()
		}
		if th.logFile != nil {
			th.logFile.Close()
		}
	}
	m.tasks = make(map[int]*TaskHandle) // clear tracking after shutdown
	m.tasksMu.Unlock()
	motherLogf("[info] [mother] stopped\n")
}

// notifyLeaderTaskDied logs task result counts and sends a 'D' opcode to the leader when a child dies.
func (m *Mother) notifyLeaderTaskDied(th *TaskHandle, err error) {
	if th == nil {
		return
	}
	totalResults := atomic.LoadUint64(&th.resultCount)
	totalInput := atomic.LoadUint64(&th.inputCount)
	totalLineOut := atomic.LoadUint64(&th.lineOutCount)

	motherLogf("[info] [mother] task %d received %d 't' messages | wrote %d lines | output %d lines | emitted %d 'r' messages before death err=%v\n", th.id, recvtMsgCount, totalInput, totalLineOut, totalResults, err)
	if m.OutboxPostOffice == nil {
		return
	}
	components := [][]byte{[]byte(fmt.Sprintf("%d", th.id))}
	if err != nil {
		components = append(components, []byte(err.Error()))
	}
	var leaderAddr *net.UDPAddr
	if len(server_udps) >= leaderVMID {
		leaderAddr = &server_udps[leaderVMID-1]
	}
	msg := Message{
		udp_addr:   leaderAddr,
		recipient:  'L',
		opcode:     'D',
		components: components,
	}
	m.OutboxPostOffice <- msg
	motherLogf("[info] [mother] notify leader task=%d died err=%v\n", th.id, err)
}

// sendTaskUpdate notifies leader about task metadata (VM, PID, exe, log path) for list_tasks.
func (m *Mother) sendTaskUpdate(th *TaskHandle) {
	if m.OutboxPostOffice == nil || th == nil || th.cmd == nil || th.cmd.Process == nil {
		return
	}
	logPath := ""
	if th.logFile != nil {
		logPath = th.logFile.Name()
	} else if m.logsDir != "" {
		logPath = filepath.Join(m.logsDir, fmt.Sprintf("task_%d.log", th.id))
	}
	var leaderAddr *net.UDPAddr
	if len(server_udps) >= leaderVMID {
		leaderAddr = &server_udps[leaderVMID-1]
	}
	msg := Message{
		udp_addr:  leaderAddr,
		recipient: 'L',
		opcode:    'u',
		components: [][]byte{
			[]byte(fmt.Sprintf("%d", th.id)),
			[]byte(fmt.Sprintf("%d", self_vmID)),
			[]byte(fmt.Sprintf("%d", th.cmd.Process.Pid)),
			[]byte(th.opExe),
			[]byte(logPath),
		},
	}
	m.OutboxPostOffice <- msg
	motherLogf("[info] [mother] send task update task=%d vm=%d pid=%d exe=%s log=%s\n", th.id, self_vmID, th.cmd.Process.Pid, th.opExe, logPath)
}

// openLog opens/creates the local per-task log file.
func (m *Mother) openLog(th *TaskHandle) {
	motherLogf("[info] [mother] opening log file\n")
	if m.logsDir == "" {
		return
	}
	path := filepath.Join(m.logsDir, fmt.Sprintf("task_%d.log", th.id))
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return
	}
	th.logFile = f
}

// logEvent appends a formatted event to the task's log if enabled.
func (m *Mother) logEvent(th *TaskHandle, format string, args ...interface{}) {
	if th.logFile == nil {
		return
	}
	ts := time.Now().Format(time.RFC3339Nano)
	fmt.Fprintf(th.logFile, "%s ", ts)
	fmt.Fprintf(th.logFile, format+"\n", args...)
}

// motherLogf prints to stdout/stderr with an RFC3339Nano timestamp prefix.
func motherLogf(format string, args ...interface{}) {
	fmt.Printf("%s ", time.Now().Format(time.RFC3339Nano))
	fmt.Printf(format, args...)
}
