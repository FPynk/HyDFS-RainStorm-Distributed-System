package main

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

// Verifies that Mother creates per-task log files under the configured logsDir
// and that logEvent writes entries there.
func TestMotherLogFileCreationAndWrite(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "motherly_logs")

	var m Mother
	if err := mother_init(&m, dir); err != nil {
		t.Fatalf("mother_init failed: %v", err)
	}

	th := &TaskHandle{id: 42}
	m.openLog(th)
	if th.logFile == nil {
		t.Fatalf("expected log file to be opened")
	}
	defer th.logFile.Close()

	expectedPath := filepath.Join(dir, "task_42.log")
	if _, err := os.Stat(expectedPath); err != nil {
		t.Fatalf("expected log file at %s: %v", expectedPath, err)
	}

	m.logEvent(th, "hello %s", "world")

	// Ensure data is flushed before reading.
	th.logFile.Sync()

	data, err := os.ReadFile(expectedPath)
	if err != nil {
		t.Fatalf("read log file: %v", err)
	}
	if !bytes.Contains(data, []byte("hello world")) {
		t.Fatalf("log file missing expected content; got %q", string(data))
	}
}
