//go:build taskprocess
// +build taskprocess

// go build -tags taskprocess -o taskprocess TaskProcess.go

package main

import (
	"bufio"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
)

// receives task tuples from Mother and returns results
// should be started up as a separate process
// may spontaneously die

// TaskProcess: operator-only child process
//
// This binary is a separate OS process that implements a single operator
// (Filter, Transform, or AggregateByKey) for one logical RainStorm task.
//
// It is intentionally "dumb":
//   - It does NOT know about job IDs, stages, task indices, HyDFS, exactly-once,
//     acks, autoscaling, or the network.
//   - It only reads a stream of tuples from stdin and writes a stream of tuples
//     to stdout, according to the chosen operator and its args.
//
// Typical lifetime:
//   1. Mother starts TaskProcess as a child process with command-line args
//      encoding the operator type + its arguments (e.g., filter pattern,
//      transform fields, aggregate key index, etc.).
//   2. TaskProcess enters a loop:
//        - read the next input tuple from stdin
//          (format defined by us, e.g. one line per tuple, "key,value" or
//          "raw CSV line" depending on stage).
//        - apply the operator:
//            * Filter: only output tuples that match the given condition.
//            * Transform: rewrite each tuple as specified (e.g., select fields 1–3).
//            * AggregateByKey: maintain an in-process map[key] -> aggregate
//              and emit updated aggregates as needed.
//        - write zero or more output tuples to stdout (one tuple per line).
//   3. If the process exits or crashes, Mother detects PID death and restarts
//      a new TaskProcess with the same operator configuration. Any exactly-once
//      state recovery, tuple IDs, and ack logic are handled by Mother/Leader,
//      NOT by TaskProcess.
//
// Message types (RainStorm control plane – NOT visible to TaskProcess):
//   - NEW JOB ('N'): client -> leader; describes the whole RainStorm job
//     (Nstages, Ntasks_per_stage, op_i_exe/op_i_args..., src_file, dst_file,
//      exactly_once, autoscale_enabled, INPUT_RATE, LW, HW).
//   - NEW TASK ('T'): leader -> Mothers; tells a VM to start a TaskProcess
//     with a specific operator + args.
//   - TASK TUPLE ('t'): leader or upstream stage -> Mothers; carries tuples
//     between stages.
//   - TASK RESULT TUPLE ('r'): Mothers -> leader or downstream stage; carries
//     tuples produced by TaskProcesses.
//   - ACK messages (opcode TBD): exchanged between leader/Mothers for
//     exactly-once semantics.
//
// Note: RainStorm messages use a different Message.recipient than FileOps
// (e.g., 'R' or 'L' instead of 'F') so that PostOffice can route FileOps
// traffic and RainStorm traffic to the correct subsystem even if opcodes
// (like 'r') overlap. TaskProcess never sees these messages directly; it
// only sees stdin/stdout streams managed by Mother.

var logSink io.Writer = os.Stderr
var errSink io.Writer = os.Stderr

func dbg(format string, args ...interface{}) {
	// All TaskProcess debug logs go to stderr/log sink so they don't mix with tuple stdout.
	// fmt.Fprintf(logSink, "[tp] "+format+"\n", args...)
	// MUST BE NO OP, DO NOT ACTIVATE IF YOU VALUE YOUR LIFE!!!!!
	// THIS WILL BREAK THE FUNCTION!!!!!
	// I WARNED YOU
	return
}

// preview5 returns at most the first 5 bytes of the string for logging.
func preview5(s string) string {
	if len(s) <= 5 {
		return s
	}
	return s[:5]
}

// operator encapsulates a single stateless/stateful transformation.
type operator interface {
	// Process consumes one input tuple string and returns zero or more output tuples.
	Process(line string) ([]string, error)
}

type filterOp struct {
	pattern string
}

// Process passes through lines that contain the configured pattern.
func (f filterOp) Process(line string) ([]string, error) {
	if strings.Contains(line, f.pattern) {
		return []string{line}, nil
	}
	return nil, nil
}

type transformOp struct {
	indices []int
	del     string
}

// Process selects specific 1-based fields and rejoins them; drops if missing.
func (t transformOp) Process(line string) ([]string, error) {
	fields := strings.Split(line, t.del)
	if len(fields) == 0 {
		return nil, nil
	}
	out := make([]string, 0, len(t.indices))
	for _, idx := range t.indices {
		zeroIdx := idx - 1
		if zeroIdx < 0 || zeroIdx >= len(fields) {
			// Not enough fields; drop this tuple silently.
			return nil, nil
		}
		out = append(out, fields[zeroIdx])
	}
	return []string{strings.Join(out, t.del)}, nil
}

type aggregateOp struct {
	keyIdx int
	del    string
	counts map[string]int
}

// newAggregateOp builds an aggregator keyed by the chosen field.
func newAggregateOp(keyIdx int, del string) aggregateOp {
	return aggregateOp{
		keyIdx: keyIdx,
		del:    del,
		counts: make(map[string]int),
	}
}

// Process increments a per-key counter and emits "key<delim>count".
func (a aggregateOp) Process(line string) ([]string, error) {
	fields := strings.Split(line, a.del)
	zeroIdx := a.keyIdx - 1
	var key string
	if zeroIdx < 0 || zeroIdx >= len(fields) {
		// key = "" for missing data
		key = ""
	} else {
		key = fields[zeroIdx]
	}
	a.counts[key]++
	return []string{fmt.Sprintf("%s%s%d", key, a.del, a.counts[key])}, nil
}

// parseIndices converts "1,3,4" into []int with validation.
func parseIndices(arg string) ([]int, error) {
	parts := strings.Split(arg, ",")
	indices := make([]int, 0, len(parts))
	for _, p := range parts {
		if p == "" {
			continue
		}
		v, err := strconv.Atoi(strings.TrimSpace(p))
		if err != nil || v <= 0 {
			return nil, fmt.Errorf("invalid field index %q", p)
		}
		indices = append(indices, v)
	}
	if len(indices) == 0 {
		return nil, errors.New("no field indices provided")
	}
	return indices, nil
}

// usage prints CLI help and exits.
func usage() {
	fmt.Fprintln(errSink, "TaskProcess usage:")
	fmt.Fprintln(errSink, "  taskprocess filter   -pattern <substring> [-delim \",\"]")
	fmt.Fprintln(errSink, "  taskprocess transform -fields \"1,3\" [-delim \",\"]")
	fmt.Fprintln(errSink, "  taskprocess aggregate -key 1 [-delim \",\"]")
	os.Exit(1)
}

// buildOperator parses CLI args and constructs the requested operator.
func buildOperator(args []string) (operator, error) {
	if len(args) == 0 {
		return nil, errors.New("missing operator")
	}
	opName := args[0]
	switch opName {
	case "filter":
		fs := flag.NewFlagSet("filter", flag.ExitOnError)
		pattern := fs.String("pattern", "", "substring to keep")
		del := fs.String("delim", ",", "field delimiter (unused for filter, kept for symmetry)")
		fs.Parse(args[1:])
		dbg("filter args parsed: pattern=%q delim=%q remaining=%q", *pattern, *del, fs.Args())
		_ = del // filter treats whole line; delimiter only for parity
		if *pattern == "" {
			return nil, errors.New("filter: -pattern is required")
		}
		return filterOp{pattern: *pattern}, nil

	case "transform":
		fs := flag.NewFlagSet("transform", flag.ExitOnError)
		fieldsArg := fs.String("fields", "", "comma-separated 1-based field indices to select")
		del := fs.String("delim", ",", "field delimiter")
		fs.Parse(args[1:])
		dbg("transform args parsed: fields=%q delim=%q", *fieldsArg, *del)
		indices, err := parseIndices(*fieldsArg)
		if err != nil {
			return nil, fmt.Errorf("transform: %w", err)
		}
		return transformOp{indices: indices, del: *del}, nil

	case "aggregate":
		fs := flag.NewFlagSet("aggregate", flag.ExitOnError)
		keyIdx := fs.Int("key", 1, "1-based field index to aggregate by")
		del := fs.String("delim", ",", "field delimiter")
		dbg("aggregate args parsed: key=%d delim=%q", *keyIdx, *del)
		fs.Parse(args[1:])
		if *keyIdx <= 0 {
			return nil, errors.New("aggregate: -key must be >= 1")
		}
		return newAggregateOp(*keyIdx, *del), nil

	default:
		return nil, fmt.Errorf("unknown operator %q", opName)
	}
}

// main wires stdin->operator->stdout; exits on bad args or read errors.
func main() {
	dbg("starting, argv=%q", os.Args)

	// Open a per-run log file and mirror only stderr/debug into it (stdout stays clean).
	logFile, err := os.OpenFile("taskprocess.log", os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err == nil {
		logSink = io.MultiWriter(os.Stderr, logFile)
		errSink = io.MultiWriter(os.Stderr, logFile)
	} else {
		logSink = os.Stderr
		errSink = os.Stderr
	}
	defer func() {
		if logFile != nil {
			logFile.Close()
		}
	}()

	op, err := buildOperator(os.Args[1:])
	if err != nil {
		fmt.Fprintf(errSink, "[error] %v\n", err)
		dbg("buildOperator failed: %v", err)
		usage()
	}
	dbg("operator built: %T", op)

	scanner := bufio.NewScanner(os.Stdin)
	writer := bufio.NewWriter(os.Stdout)
	defer writer.Flush()

	// Stream tuples line-by-line through the chosen operator.
	for scanner.Scan() {
		line := scanner.Text()
		dbg("stdin tuple: %q", preview5(line))

		outputs, err := op.Process(line)
		if err != nil {
			fmt.Fprintf(errSink, "[error] processing line %q: %v\n", line, err)
			dbg("process error for line %q: %v", line, err)
			continue
		}

		if len(outputs) == 0 {
			dbg("nooutput tuple %q", preview5(line))
		}

		for _, out := range outputs {
			dbg("stdout tuple: %q", preview5(out))
			fmt.Fprintln(writer, out)
		}
		// IMPORTANT: flush on each iteration so Mother sees output immediately
		if err := writer.Flush(); err != nil {
			fmt.Fprintf(errSink, "[error] flushing stdout: %v\n", err)
			dbg("flush error: %v", err)
		}
	}

	if err := scanner.Err(); err != nil {
		fmt.Fprintf(errSink, "[error] reading stdin: %v\n", err)
		dbg("scanner error: %v", err)
		os.Exit(1)
	}
	dbg("scanner loop ended, exiting normally")
}
