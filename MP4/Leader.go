package main

import (
	"fmt"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

const MAX_INFLIGHT_MESSAGES = 256000
const AUTOSCALE_MIN_DELAY_MS = 2000

// only runs on the leader node
// 1. receives file streaming requests from other nodes
// 2. reads file off of local storage "HyDFS" and streams tuples to Mothers
// 3. receives result tuples from Mothers and writes them to file
//
// we are *absolutely* abusing the fact that the network will be forced to serialise our tuples for us to avoid having to choose what order we want to write things to file

// Responsibilities:
//  1. Job coordination:
//     - Parse RainStorm CLI args: Nstages, Ntasks_per_stage, op_i_exe/op_i_args, src/dst filenames,
//       exactly_once, autoscale_enabled, INPUT_RATE, LW, HW.
//     - Assign tasks to worker VMs and broadcast NEW TASK ('T') messages to their Mothers.
//  2. Source + sink for data:
//     - Source: read input file(s) from HyDFS via FileOps (or local FS), create <key,value> tuples,
//       partition them across stage 1 tasks and send TASK TUPLE ('t') messages.
//     - Sink: receive TASK RESULT TUPLE ('r') messages from final-stage tasks and append them to
//       the HyDFS output file via FileOps, and print to console.
//  3. Exactly-once semantics (when enabled):
//     - The leader has a *global* view of each logical task (jobID, stage, task index) because
//       every final output from that task flows through the leader on its way to the next stage
//       or to the final output file.
//     - For each such task, the leader maintains a separate append-only tracking log in HyDFS
//       (e.g., logs/job<J>/stage<S>/task<K>.state).  This log records, from the leader's
//       perspective:
//         * which input tuple IDs for that task have been fully processed and forwarded, and
//         * which output tuples have been safely delivered to the next stage or to the sink.
//     - Mothers periodically send "input processed" / "output produced" / "output delivered"
//       events (or equivalent metadata) to the leader; the leader appends those events to the
//       corresponding HyDFS log file via FileOps.  This HyDFS log is cluster-visible and can be
//       inspected during the demo (e.g., Test 4) to explain exactly-once behavior.
//     - The leader does *not* manage or append to the Mother's local per-task logs; those are
//       purely local to each VM and used solely by Mother to restart its TaskProcesses.
//     - For the source "stage", the leader also tracks which source tuples have been acked by
//       stage 1 and resends unacked tuples until acknowledged to ensure exactly-once delivery
//       into the pipeline.
//  4. Autoscaling (when enabled):
//     - ResourceManager: receive per-task tuple/sec rates from Mothers.
//     - For each stage, compare avg input rate per task against LW/HW.
//     - Start/stop tasks by sending NEW TASK ('T') or stop commands to Mothers.
//  5. list_tasks / kill_task support:
//     - list_tasks: answer client RPC with (VM, PID, op_exe, local log file).
//     - kill_task: given (VM, PID), instruct that VM's Mother to kill -9 the task process.

type Leader struct {

	// PostOffice wiring
	Inbox            chan Message
	OutboxPostOffice chan<- Message

	// direct access to HyDFS
	fileops *FileOps

	// job addition synchronisation lock
	new_job_lock sync.RWMutex

	// stores the jobs in progress
	jobs []*Job

	// stores the last assigned stageID
	// in order to ensure uniqueness stageIDs are assigned in a monotonically increasing fashion
	last_stageID int

	// provides a mapping from stageID to a pointer to the parent Job object
	stageID_to_job map[int]*Job
}

type Job struct {

	// STAGE TRACKING ==========

	// the stageIDs of the stages of this job
	// really we only need the length of this and the base stageID, but we'll store them all just in case it comes in handy later
	stageIDs []int

	// final stageID, here for convenience in comparison when determining if a tuple has reached the end of the processing chain
	final_stageID int

	// list of servers serving each stage
	stages_serviced_by [][]*net.UDPAddr
	stages_task_info   [][]TaskInfo

	// stage operators and args
	stages_operators []string
	stages_args      []string

	// whether this job is completed
	complete bool

	// JOB INPUT ==========

	// the tuples that need to get sent down to the first stage
	input_tuples []Tuple

	// the minimum interval between sending the packets
	// calculated from 1/input_rate
	input_interval time.Duration

	// the timestamp at which the last tuple was sent
	input_last_sent time.Time

	// JOB CONFIGURATION ==========

	// the name of the destination file on HyDFS
	dst_filename string

	// whether or not this job is intended to be exactly-once (1 = yes, 0 = no)
	exactly_once int

	// autoscaling configuration
	autoscale_enabled  bool
	autoscale_tps_low  int
	autoscale_tps_high int

	// time since the last autoscale
	// provides some buffer to prevent large swings
	autoscale_prev_time []time.Time

	// JOB STATISTICS ==========

	// the accumulating number of tuples received this second per stage
	// incremented when opcode 'r' messages are received, cleared every second by the janitor
	stages_tps_sec_acc []int

	// the number of tuples received last second per stage
	// this is the value used for determining whether or not to autoscale
	stages_tps_last_sec []int

	// the number of zero last_secs we've had
	// we declare a job completed after we receive 5
	stages_tps_contig_0 []int

	// the timestamp at which the tps tracker was last cleared
	stages_tps_last_clr []time.Time

	// number of tuples sent/received
	// helps to ensure that we can scale responsively by limiting the number of tuples inflight defined by MAX_INFLIGHT_MESSAGES
	stages_tuples_sent []int
	stages_tuples_recv []int

	// JOB SUPPORT ==========
	stages_agg_kvp_cnt []map[string]int
	stages_agg_kvp_lck []sync.Mutex
}

// represents a tuple
type Tuple struct {
	k string
	v string
}

type TaskInfo struct {
	vmID     int
	PID      int
	stageID  int
	op       string
	log_path string
}

// janitor handles autoscaling and ensures that only a certain number of tuples are inflight at any time
func (le *Leader) janitor() {
	for {

		// for each ongoing job, check each ongoing stage
		for job_idx, _ := range le.jobs {

			// get job and skip if complete
			job := le.jobs[job_idx]
			if job.complete {
				continue
			}

			// check the stages
			for stage_idx, stageID := range job.stageIDs {

				// if the minimum time between packets has elapsed AND we are below the maximum number of messages inflight, send another message
				if stage_idx == 0 && job.input_last_sent.Add(job.input_interval).Before(time.Now()) && ((job.stages_tuples_sent[stage_idx] - job.stages_tuples_recv[stage_idx]) < MAX_INFLIGHT_MESSAGES) && len(job.input_tuples) > 0 {

					go func() {

						// get tuple to send
						tuple := job.input_tuples[0]
						job.input_tuples = job.input_tuples[1:]

						// send tuple to an awaiting stage, using hash partitioning on the key to decide which server to send to
						job.stages_tuples_sent[0] += 1
						job.input_last_sent = time.Now()
						le.OutboxPostOffice <- Message{
							udp_addr:   job.stages_serviced_by[stage_idx][mod(SHA1([]byte(tuple.k)), len(job.stages_serviced_by[stage_idx]))],
							recipient:  'M',
							opcode:     't',
							components: [][]byte{fmt.Appendf(nil, "%d", stageID), fmt.Appendf(nil, "%d", job.exactly_once*(job.stages_tuples_sent[0])), []byte(tuple.k), []byte(tuple.v)},
						}

						// update last sent timeline
						leaderLogf("[info] [lead janitor] sent tuple #%d for job %p in stageID %d, currently inflight is %d, current sent is %d\n", job.stages_tuples_sent[0], job, stageID, job.stages_tuples_sent[stage_idx]-job.stages_tuples_recv[stage_idx], job.stages_tuples_sent[stage_idx])
					}()
				}

				// check if it needs to be autoscaled, if enabled
				// note that to prevent completed jobs from "autoscaling" because the rate is 0 we check that the rate here is NOT 0
				if job.autoscale_enabled && job.stages_tuples_sent[stage_idx] >= 512 && job.stages_tps_last_sec[stage_idx] > 0 && job.autoscale_prev_time[stage_idx].Add(AUTOSCALE_MIN_DELAY_MS*time.Millisecond).Before(time.Now()) {

					go func() {

						// if the TPS falls below the low water mark, increase servicing by 1 up to 10 (limited by the number of VMs we have)
						if job.stages_tps_last_sec[stage_idx] < job.autoscale_tps_low && len(job.stages_serviced_by[stage_idx]) < 10 {

							// pick a new one not already in our candidature
							candidate := &net.UDPAddr{}
							for {
								candidate = infinite_shuffler(&server_contact_queue, server_udps)
								if !slices.Contains(job.stages_serviced_by[stage_idx], candidate) {
									break
								}
							}
							job.stages_serviced_by[stage_idx] = append(job.stages_serviced_by[stage_idx], candidate)
							le.OutboxPostOffice <- Message{
								udp_addr:   candidate,
								recipient:  'M',
								opcode:     'T',
								components: [][]byte{fmt.Appendf(nil, "%d", stageID), []byte(job.stages_operators[stage_idx]), []byte(job.stages_args[stage_idx])},
							}
							job.autoscale_prev_time[stage_idx] = time.Now()
							leaderLogf("[info] [lead janitor] job %p stageID %d evaluation TPS below low water at %d, increased servicing to %d tasks\n", job, stageID, job.stages_tps_last_sec[stage_idx], len(job.stages_serviced_by))
						}

						// if the TPS rises above the high water mark, decrease servicing by 1 down to 1 (must have at least one processing)
						if job.stages_tps_last_sec[stage_idx] > job.autoscale_tps_high && len(job.stages_serviced_by[stage_idx]) > 1 {

							// remove the first server
							job.stages_serviced_by[stage_idx] = job.stages_serviced_by[stage_idx][1:]
							job.autoscale_prev_time[stage_idx] = time.Now()
							leaderLogf("[info] [lead janitor] job %p stageID %d evaluation TPS above high water at %d, decreased servicing to %d tasks\n", job, stageID, job.stages_tps_last_sec[stage_idx], len(job.stages_serviced_by))
						}
					}()
				}

				// if one second has passed since the TPS tracker was last cleared, log and clear it
				if job.stages_tps_last_clr[stage_idx].Add(time.Second).Before(time.Now()) {

					// transfer the result from the accumulator to the tracker and reset the accumulator and last-clear time
					job.stages_tps_last_sec[stage_idx] = job.stages_tps_sec_acc[stage_idx]
					job.stages_tps_sec_acc[stage_idx] = 0
					job.stages_tps_last_clr[stage_idx] = time.Now()

					// update the contiguous zero counter
					// this would be much nicer branchless but alas, we are lazy
					if job.stages_tps_last_sec[stage_idx] == 0 {
						job.stages_tps_contig_0[stage_idx] += 1
					} else {
						job.stages_tps_contig_0[stage_idx] = 0
					}

					leaderLogf("[info] [lead janitor] job %p stage %d running at %d tuples/sec, received %d total\n", job, stageID, job.stages_tps_last_sec[stage_idx], job.stages_tuples_recv[stage_idx])
				}
			}

			// determine if the job is completed
			// can't be finished if there're still input tuples
			if len(job.input_tuples) > 0 {
				continue
			}

			// if the whole job has not received any new tuples for 2 seconds, mark the job as completed
			job_tps_contig_0_all_above_thresh := true
			for _, tps_contig_0 := range job.stages_tps_contig_0 {
				if tps_contig_0 < 2 {
					job_tps_contig_0_all_above_thresh = false
					break
				}
			}
			if job_tps_contig_0_all_above_thresh {
				job.complete = true
				leaderLogf("[info] [lead janitor] job %p marked as complete; per-stage tuples sent %#v, tuples received %#v\n", job, job.stages_tuples_sent, job.stages_tuples_recv)

				// check for any stages that hold aggregated stats and write them out
				for stage_idx := range len(job.stageIDs) {
					if strings.Contains(job.stages_args[stage_idx], "aggregate") {
						for k, v := range job.stages_agg_kvp_cnt[stage_idx] {
							le.fileops.localAppend(job.dst_filename, fmt.Appendf(nil, "%s : %d\n", k, v))
						}
					}
				}
			}
		}

		// add small 2.5ms delay to let the processor go do something else before it comes back to us
		time.Sleep((time.Duration(2.5 * float64(time.Millisecond))))
	}
}

func (le *Leader) init() {
	le.stageID_to_job = make(map[int]*Job)
	le.Inbox = make(chan Message, 256)
}

// leaderLogf prints to stdout/stderr with an RFC3339Nano timestamp prefix.
func leaderLogf(format string, args ...interface{}) {
	fmt.Printf("%s ", time.Now().Format(time.RFC3339Nano))
	fmt.Printf(format, args...)
}

// handle forwarding packets either to the next stage, or to file when done
// also handle new job requests and death notifications
func (le *Leader) loop() {

	// main loop
	go le.janitor()
	for {

		// process messages in the inbox as they come
		inbound := <-le.Inbox
		go func(inbound Message) {

			// LEADER (L)
			//   - N (Nstages) (Ntasks_per_stage) (op1_exe) (op1_args) [(opNx_exe) (opNx_args)] (src_file) (dst_file) (exactly_once) (autoscale_enabled) (input_rate) (autoscale_tps_low) (autoscale_tps_high)
			//          UDP     requests the Leader initiate a new job with the specified behaviours
			//   - r (stageID) (tuple ID) (key) (value)
			//          UDP     passes a tuple containing the results of an operation
			//   - D (stageID)
			//          UDP 	informs dear Leader that a child died
			//          Fields:
			//            stageID: logical task identifier (stringified int).
			//            err?  : optional error string describing exit (if available).
			//          Example: D,["7"] or D,["7","exit status 1"]
			//   - u (stageID) (vmID) (pid) (opExe) (logPath)
			//          UDP     task metadata update from Mother for list_tasks.
			//          Fields:
			//            taskID: logical task identifier (stringified int).
			//            vmID  : numeric VM id as string.
			//            pid   : OS process ID of the task.
			//            opExe : executable path for the task process.
			//            logPath: local log file path on that VM for this task.
			//          Example: u,["11","5","12345","/bin/cat","/tmp/mother-logs/task_11.log"]
			switch inbound.opcode {
			case 'N':

				// parse stage information from command line invocation
				leaderLogf("[info] [leader] filing job request with Dear Leader\n")
				job_n_stages := int_conv(inbound.components[0])
				job_tasks_per_stage := int_conv(inbound.components[1])
				job_stage_ops := []string{}
				job_stage_args := []string{}
				for i := range job_n_stages {
					job_stage_ops = append(job_stage_ops, string(inbound.components[2+i*2]))
					job_stage_args = append(job_stage_args, string(inbound.components[3+i*2]))
				}

				// rebase index and parse source/dest information
				inbound.components = inbound.components[2+2*job_n_stages:]
				job_src := string(inbound.components[0])

				// init new Job object
				job_config := &Job{
					complete:            false,
					stages_operators:    job_stage_ops,
					stages_args:         job_stage_args,
					dst_filename:        string(inbound.components[1]),
					exactly_once:        int_conv(inbound.components[2]),
					input_interval:      time.Duration(1.0 / float64(int_conv(inbound.components[4])) * float64(time.Second)),
					autoscale_enabled:   int_conv(inbound.components[3]) == 1,
					autoscale_tps_low:   int_conv(inbound.components[5]),
					autoscale_tps_high:  int_conv(inbound.components[6]),
					autoscale_prev_time: make([]time.Time, job_n_stages),
					stages_tps_sec_acc:  make([]int, job_n_stages),
					stages_tps_last_sec: make([]int, job_n_stages),
					stages_tps_last_clr: make([]time.Time, job_n_stages),
					stages_tps_contig_0: make([]int, job_n_stages),
					stages_tuples_sent:  make([]int, job_n_stages),
					stages_tuples_recv:  make([]int, job_n_stages),
					stages_task_info:    make([][]TaskInfo, job_n_stages),
					stages_agg_kvp_cnt:  make([]map[string]int, job_n_stages),
					stages_agg_kvp_lck:  make([]sync.Mutex, job_n_stages),
				}

				// acquire job lock to assign new stageIDs and servers for servicing the tasks
				le.new_job_lock.Lock()
				job_config.stageIDs = make([]int, job_n_stages)
				job_config.stages_serviced_by = make([][]*net.UDPAddr, job_n_stages)
				for stage := range job_n_stages {

					// assign new stageID
					le.last_stageID += 1
					job_config.stageIDs[stage] = le.last_stageID

					// update lookup table from stageID to job
					le.stageID_to_job[le.last_stageID] = job_config

					// assign servers at random
					job_config.stages_serviced_by[stage] = make([]*net.UDPAddr, job_tasks_per_stage)
					for task := range job_tasks_per_stage {
						server_target := &net.UDPAddr{}
						for {
							server_target = infinite_shuffler(&server_contact_queue, server_udps)
							if !slices.Contains(job_config.stages_serviced_by[stage], server_target) {
								break
							}
						}
						job_config.stages_serviced_by[stage][task] = server_target
						le.OutboxPostOffice <- Message{
							udp_addr:   server_target,
							recipient:  'M',
							opcode:     'T',
							components: [][]byte{fmt.Appendf(nil, "%d", le.last_stageID), []byte(job_stage_ops[stage]), []byte(job_stage_args[stage])},
						}
						leaderLogf("[info] [leader] assigned vmID %d to stage %d\n", server_ip_to_vmID[server_target.IP.String()], stage)
					}

					// initialise map just in case
					job_config.stages_agg_kvp_cnt[stage] = make(map[string]int)
				}
				job_config.final_stageID = le.last_stageID
				le.new_job_lock.Unlock()

				// prepare initial tuples from contents of file
				// initial tuples are formatted as <filename:linenumber, line> per the spec
				leaderLogf("[info] [leader] trying to access file %s\n", job_src)
				data, err := os.ReadFile(job_src)
				unalive(err, fmt.Sprintf("OwO sowwy, the file you asked for doesn't exist~: %s", job_src), 10)
				lines := strings.Split(string(data), "\n")
				job_config.input_tuples = make([]Tuple, len(lines))
				for line_pos := range len(lines) {
					job_config.input_tuples[line_pos] = Tuple{k: fmt.Sprintf("%s:%d", job_src, line_pos+1), v: lines[line_pos]}
				}

				// add to the jobs array
				le.jobs = append(le.jobs, job_config)
				leaderLogf("[info] [leader] successfully filed job request %p with Dear Leader\n", job_config)

			case 'r':

				// if the tuple has completed its final stage, write it to file
				// otherwise, send it onwards to its next stage
				curr_stageID := int_conv(inbound.components[0])
				job_config := le.stageID_to_job[curr_stageID]
				curr_stage_idx := curr_stageID - job_config.stageIDs[0]
				if strings.Contains(job_config.stages_args[curr_stage_idx], "aggregate") {

					// check if this is an aggregate op and aggregate our distributed aggregation
					job_config.stages_agg_kvp_lck[curr_stage_idx].Lock()
					result := strings.Split(strings.TrimSpace(string(inbound.components[3])), ",")
					key := result[0]
					val := int_conv([]byte(result[1]))
					job_config.stages_agg_kvp_cnt[curr_stage_idx][key] += 1
					if val > job_config.stages_agg_kvp_cnt[curr_stage_idx][key] {
						job_config.stages_agg_kvp_cnt[curr_stage_idx][key] = val
					}
					job_config.stages_agg_kvp_lck[curr_stage_idx].Unlock()

				} else if curr_stageID == job_config.final_stageID {

					// write to file on hydfs
					le.fileops.localAppend(job_config.dst_filename, fmt.Appendf(nil, "%s : %s", string(inbound.components[2]), string(inbound.components[3])))
					leaderLogf("[info] [leader] tupleID %d from stageID %d of job %p written out to file %s\n", int_conv(inbound.components[1]), curr_stageID, job_config, job_config.dst_filename)

				} else {

					// forward to one of the servers servicing the next stage by hash partitioning
					next_stageID := curr_stageID + 1
					next_stage_idx := curr_stage_idx + 1
					inbound.components[0] = []byte(strconv.Itoa(next_stageID))
					le.OutboxPostOffice <- Message{
						udp_addr:   job_config.stages_serviced_by[next_stage_idx][mod(SHA1(inbound.components[2]), len(job_config.stages_serviced_by[next_stage_idx]))],
						recipient:  'M',
						opcode:     't',
						components: inbound.components,
					}
					leaderLogf("[info] [leader] tupleID %d from stageID %d of job %p forwarded to next stageID %d\n", int_conv(inbound.components[1]), curr_stageID, job_config, next_stageID)

					// increment tuple sent counter
					job_config.stages_tuples_sent[next_stage_idx] += 1
				}

				// increment tuple received and tps counter
				job_config.stages_tps_sec_acc[curr_stage_idx] += 1
				job_config.stages_tuples_recv[curr_stage_idx] += 1

			case 'D':

				// oops child died
				//   - D (stageID)
				vmID := server_ip_to_vmID[inbound.udp_addr.IP.String()]
				stageID := int_conv(inbound.components[0])
				leaderLogf("[info] [leader] vmID %d Mother reported death of child processing stageID %d\n", vmID, stageID)

				// noted with thanks, remove from the array
				job := le.stageID_to_job[stageID]
				stage_idx := stageID - job.stageIDs[0]
				for idx, task := range job.stages_task_info[stage_idx] {
					if (task.vmID == vmID) && (task.stageID == stageID) {
						job.stages_task_info[stage_idx] = append(job.stages_task_info[stage_idx][0:idx], job.stages_task_info[stage_idx][(idx+1):]...)
						break
					}
				}

			case 'u':

				// someone started a new task, stash this in the taskinfo array
				//   - u (stageID) (vmID) (pid) (opExe) (logPath)
				stageID := int_conv(inbound.components[0])
				job := le.stageID_to_job[stageID]
				job.stages_task_info[stageID-job.stageIDs[0]] = append(job.stages_task_info[stageID-job.stageIDs[0]], TaskInfo{
					vmID:     int_conv(inbound.components[1]),
					PID:      int_conv(inbound.components[2]),
					stageID:  stageID,
					op:       string(inbound.components[3]),
					log_path: string(inbound.components[4]),
				})
				leaderLogf("[info] [leader] job %p vmID %d Mother reports birth of child processing stageID %d\n", job, int_conv(inbound.components[1]), stageID)
			}
		}(inbound)
	}
}

// returns a list of all the tasks that are currently running on the network
func (le *Leader) get_all_tasks() []TaskInfo {
	compiled := []TaskInfo{}
	for _, job := range le.jobs {
		for _, stage := range job.stages_task_info {
			compiled = append(compiled, stage...)
		}
	}
	return compiled
}
