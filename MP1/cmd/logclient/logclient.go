package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// list of remote workers
// hardcoded? yes... good enough? also yes
var workers = []string{
	"fa25-cs425-8801.cs.illinois.edu:8888",
	"fa25-cs425-8802.cs.illinois.edu:8888",
	"fa25-cs425-8803.cs.illinois.edu:8888",
	"fa25-cs425-8804.cs.illinois.edu:8888",
	"fa25-cs425-8805.cs.illinois.edu:8888",
	"fa25-cs425-8806.cs.illinois.edu:8888",
	"fa25-cs425-8807.cs.illinois.edu:8888",
	"fa25-cs425-8808.cs.illinois.edu:8888",
	"fa25-cs425-8809.cs.illinois.edu:8888",
	"fa25-cs425-8810.cs.illinois.edu:8888",
}

type Consolidated struct {
	TotalWorkers int      `json:"total_workers"`
	Responded    int      `json:"responded"`
	Term         string   `json:"term"`
	Options      string   `json:"options"`
	Lines        []string `json:"lines"` // raw grep output lines
	Errors       []string `json:"errors,omitempty"`
}

func talkToWorker(ctx context.Context, addr, opts, term string, file_format string, perConn time.Duration) ([]string, error) {

	// format "grep [options] (search_term) (file1) [file2...]"
	//
	// assumptions made here for the purposes of cs425:
	//   0. the addresses provided for remote workers are syntactically valid (which they should be, they're hardcoded...)
	//   1. the file we want to query is in the format "(prefix)X(suffix)", where X is derived from remote address fa25-cs425-88XX.cs.illinois.edu:8888
	//   2. the file we want to query is located in data/
	//   3. dgrep-server is started from the project root
	optsTrim := strings.TrimSpace(opts)
	vmId, err := strconv.Atoi(strings.Split(addr, "-")[2][2:4])
	if err != nil {
		return nil, err
	}

	// synthesise command
	// to ensure that we have filenames and line numbers, inject -Hn into the command, unless -h is specified. regular expression exists to differentiate -h from --with-filename or any other long option that contains 'h'
	// note that for easier splitting on the server side, the cmd string is delimited using &nbsp, not regular spaces! we also replace any spaces in the options with nbsps
	h_regexp, _ := regexp.Compile(`(\s+|^)-\w*h`)
	if !h_regexp.MatchString(optsTrim) {
		optsTrim = strings.TrimSpace("-Hn " + optsTrim)
	}
	optsTrim = strings.Replace(optsTrim, " ", " ", -1)
	cmd := fmt.Sprintf("grep %s %s data/%s", optsTrim, term, fmt.Sprintf(file_format, vmId))
	// fmt.Printf("sending command to %s: %s\n", addr, cmd)

	// call server
	d := net.Dialer{}
	conn, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("%s: dial : %w", addr, err)
	}
	defer conn.Close()

	// set timeout for connection write/ read
	_ = conn.SetDeadline(time.Now().Add(perConn))

	// send command to worker
	_, err = io.WriteString(conn, cmd)
	if err != nil {
		return nil, fmt.Errorf("%s: write: %w", addr, err)
	}

	// stream raw lines till EOF
	sc := bufio.NewScanner(conn)
	// increase max token to tolerate long lines
	buf := make([]byte, 0, 64*1024)
	sc.Buffer(buf, 1024*1024)

	// read lines
	var lines []string
	for sc.Scan() {
		lines = append(lines, sc.Text())
	}

	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("%s: read: %w", addr, err)
	}
	return lines, nil
}

func main() {

	// configurable connection settings
	timeout := 120 * time.Second
	perConnTO := 60 * time.Second

	// argument handling
	opts := flag.String("opts", "", `Options placed after grep like -n`)
	term := flag.String("term", "", `search term`)
	file := flag.String("file", "", `file format string, with %d as specifier for where the VM ID goes`)
	flag.Parse()
	// fmt.Printf("opts: %q\n", *opts)
	// fmt.Printf("term: %q\n", *term)
	// fmt.Printf("workersCSV: %q\n", *workersCSV)

	// argument checks
	if *term == "" {
		fmt.Fprintln(os.Stderr, "error: no search term specified")
		flag.Usage()
		os.Exit(2)
	}
	if *file == "" {
		fmt.Fprintln(os.Stderr, "error: no file format string specified")
		flag.Usage()
		os.Exit(2)
	}

	// dispatch setup for concurrent goroutines
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	type result struct {
		lines []string
		err   error
	}
	results := make(chan result, len(workers))

	// send a job for each worker provided
	for _, addr := range workers {
		go func() {
			lines, e := talkToWorker(ctx, addr, *opts, *term, *file, perConnTO)
			results <- result{lines: lines, err: e}
		}()
	}

	// collate worker responses
	var (
		allLines  []string
		errs      []string
		responded int
	)
	for i := 0; i < len(workers); i++ {
		select {
		// get errors and lines
		// block until results ready
		case r := <-results:
			if r.err != nil {
				errs = append(errs, r.err.Error())
				continue
			}
			responded++
			allLines = append(allLines, r.lines...)
		// timeout
		case <-ctx.Done():
			errs = append(errs, "global timeout reached")
			// grab as much as possible, does not block
			for j := 0; j < len(workers); j++ {
				select {
				case <-results:
				default:
				}
			}
			i = len(workers) // break
		}
	}

	// output info and matches to file for debug
	out := Consolidated{
		TotalWorkers: len(workers),
		Responded:    responded,
		Term:         *term,
		Options:      *opts,
		Lines:        allLines, // raw lines, unchanged
		Errors:       errs,
	}

	f, err := os.OpenFile("compiled_logs", os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error creating compiled logs file: %v \n", err)
		return
	}
	defer f.Close()

	w := bufio.NewWriter(f)
	defer w.Flush()

	fmt.Fprintf(w, "Term: %q | Options: %q | Workers: %d | Responded %d\n",
		out.Term, out.Options, out.TotalWorkers, out.Responded)

	if len(out.Errors) > 0 {
		fmt.Fprintln(w, "Errors:")
		for _, e := range out.Errors {
			fmt.Fprintf(w, " - %s\n", e)
		}
	}

	if len(out.Lines) == 0 {
		fmt.Fprintf(w, "No Output")
	} else {
		fmt.Fprintln(w, "Output:")
		for _, line := range out.Lines {
			fmt.Fprintln(w, line)
		}
	}

	// output matches to stdout
	if len(out.Lines) > 0 {
		fmt.Println(strings.Join(out.Lines, "\n"))
		fmt.Printf("\n")
	}

	// if no counting was requested, count the total number of matches
	// otherwise, parse the counted results from server
	count_total := 0
	c_regexp, _ := regexp.Compile(`(\s+|^)-\w*c`)
	h_regexp, _ := regexp.Compile(`(\s+|^)-\w*h`)
	if !c_regexp.MatchString(*opts) {

		// we just want the total number of matches
		count_total = len(out.Lines)

	} else {

		// iterate through each output to parse the total provided
		for _, grep_output := range out.Lines {

			// grep -c format: test.log:22, i.e. filename:count
			count := 0
			if h_regexp.MatchString(*opts) {
				count, _ = strconv.Atoi(grep_output)
			} else {
				count, _ = strconv.Atoi(strings.Split(grep_output, ":")[1])
			}
			count_total += count
		}
	}

	// output final count
	fmt.Printf("total match count across all remotes: %d\n", count_total)
}
