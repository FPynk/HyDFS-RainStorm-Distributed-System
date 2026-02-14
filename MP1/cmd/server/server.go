package main

import (
	"bytes"
	"fmt"
	"net"
	"os/exec"
	"strings"
)

// executes grep on the server
func exec_grep(cxn net.Conn) {

	// upon finishing here, close the connection
	defer cxn.Close()

	// receive the request
	recvbuf := make([]byte, 64*1024)
	_, err := cxn.Read(recvbuf)
	if err != nil {
		fmt.Println(err)
		return
	}
	grep_cmd := strings.TrimSpace(string(bytes.Trim(recvbuf, "\x00")))
	fmt.Printf("received grep request: %s\n", grep_cmd)

	// break up the request into pieces for passing to exec.Command
	// caution: here we use &nbsp; as a deliminter instead of regular space! this allows us to not have to worry about splitting arguments on spaces and ensures that grep gets the correct arguments where it expects it, per the user's entry
	var grep_cmd_components []string
	for _, str := range strings.Split(grep_cmd, " ") {
		if str != "" {
			grep_cmd_components = append(grep_cmd_components, str)
		}
	}
	if grep_cmd_components[0] != "grep" {
		fmt.Println("malformed command")
		return
	}
	fmt.Printf("command components: %#v\n", grep_cmd_components)

	// call upon the system to execute grep
	fmt.Printf("executing grep %s...\n", strings.Join(grep_cmd_components[1:], " "))
	shell_cmd := exec.Command("grep", grep_cmd_components[1:]...)
	output, err := shell_cmd.Output()
	if err != nil {
		if err.Error() == "exit status 1" {
			fmt.Println("returned no results")
			return
		} else {
			fmt.Println(err)
			return
		}
	}

	// ship the output back to the client
	fmt.Println("returning results to client...")
	_, err = cxn.Write(output)
	if err != nil {
		fmt.Println(err)
		return
	}

	// output to our terminal
	// fmt.Println("\n===== BEGIN GREP RESULT =====\n")
	// fmt.Println(string(output))
	// fmt.Println("===== END GREP RESULT =====\n")
	fmt.Printf("returned %d results\n", len(strings.Split(string(output), "\n"))-1)
}

func main() {

	// listen for incoming connections on port 8888
	listener, err := net.Listen("tcp", ":8888")
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println("started dgrep server")
	for {

		// accept the connection
		cxn, err := listener.Accept()
		if err != nil {
			fmt.Println(err)
			return
		}

		// dispatch the job accordingly
		go exec_grep(cxn)
	}
}
