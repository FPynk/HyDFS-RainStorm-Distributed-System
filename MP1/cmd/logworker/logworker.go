// Code for log worker on 1-9 VMs to generate logs and perform grep
// run grep on log file (machine.i.log) -> RPC server w/ TCP -> send to coordinator
package main

import (
	// todo
	"bufio" // read output line by line
	"fmt"   // print to console
	"log"
	"math/rand" // random engine
	"os"        // file stuff
	"time"      // my grandma can run faster than u
)

// Check for log file, if missing -> create dummy file
// Inputs: vmID -> virtual machine ID, lines -> lines in logfile
// Outputs: filename and error if shit hits the fan
func ensureLogFile(vmID int, lines int) (string, error) {
	fmt.Printf("Generating log file\n")
	filename := fmt.Sprintf("machine.%d.log", vmID) // what in the weird ass := assignment operator is this

	// check file exists
	_, err := os.Stat(filename)
	if err == nil {
		// file exists
		return filename, nil
	}

	// create file
	file, err := os.Create(filename)
	if err != nil {
		return "", fmt.Errorf("smthing fucked up, could not create %s: %w", filename, err) //%s for string %w for errors. %v also exists for general values
	}
	defer file.Close() // run f.Close() at end of fn

	// TODO
	// write lines to log file
	// log Status on Printf for our logging
	writer := bufio.NewWriter(file)
	// random Rand obj using time since epoch in nanoseconds as seed
	random := rand.New(rand.NewSource(time.Now().UnixNano()))

	fmt.Printf("Writing lines\n")
	// generate lines number of lines of mock log stuf
	for i := 0; i < lines; i++ {
		// generate fake timestamps to reference later
		timestamp := time.Now().Add(time.Duration(i) * time.Minute).Format(time.RFC3339)
		tag := []string{"INFO", "DEBUG", "WARN", "ERROR", "IDK", "WATDAFAK"}[random.Intn(6)]
		text := fmt.Sprintf("[%s] vm=%d level=%s msg=WATTYA WANT FROM ME %d",
			timestamp, vmID, tag, i)

		// inject some search terms for grep testing
		if i%5000 == 0 {
			text += " RARE_EVENT"
		} else if i%1000 == 0 {
			text += " SOME_EVENT"
		} else if i%200 == 0 {
			text += " COMMON_EVENT"
		}

		// write line to file
		_, err := writer.WriteString(text + "\n")
		if err != nil {
			return "", err
		}
	}
	err = writer.Flush()
	if err != nil {
		return "", err
	}

	fmt.Printf("Generated mock log file %s with %d lines \n", filename, lines)
	return filename, nil
}

func main() {
	vmID := 1
	// todo
	_, err := ensureLogFile(vmID, 50000)
	if err != nil {
		log.Fatal("failed to prep log file: %v", err)
	}
}
