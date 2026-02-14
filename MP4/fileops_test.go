package main

import (
	"fmt"
	"net"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"
)

func newLeaderFileOps(t *testing.T) (*FileOps, chan Message) {
	t.Helper()

	self_vmID = leaderVMID

	rootDir, err := os.MkdirTemp("", "fileops-leader-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	t.Cleanup(func() { os.RemoveAll(rootDir) })

	outbox := make(chan Message, 16)
	var fo FileOps
	if err := fileops_init(&fo, rootDir, outbox); err != nil {
		t.Fatalf("fileops_init failed: %v", err)
	}

	go fileops_loop(&fo)

	return &fo, outbox
}

func newWorkerFileOps(t *testing.T) (*FileOps, chan Message) {
	t.Helper()

	self_vmID = 2
	self_networkID = "2-worker"

	server_udps = make([]net.UDPAddr, leaderVMID)
	server_tcps = make([]net.TCPAddr, leaderVMID)
	server_udps[leaderVMID-1] = net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: 9000}
	server_tcps[leaderVMID-1] = net.TCPAddr{IP: net.ParseIP("127.0.0.1"), Port: 9001}

	outbox := make(chan Message, 16)
	var fo FileOps
	if err := fileops_init(&fo, "/does/not/matter", outbox); err != nil {
		t.Fatalf("fileops_init failed: %v", err)
	}

	go fileops_loop(&fo)

	return &fo, outbox
}

func waitForFileContent(t *testing.T, fo *FileOps, filename, expected string) {
	t.Helper()

	deadline := time.Now().Add(500 * time.Millisecond)
	for {
		data, err := fo.localGet(filename)
		if err == nil && string(data) == expected {
			t.Logf("file %s now contains %q", filename, expected)
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timeout waiting for %s to contain %q; last err=%v data=%q", filename, expected, err, string(data))
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func describeMessage(msg Message) string {
	var parts []string
	for _, c := range msg.components {
		parts = append(parts, fmt.Sprintf("%q", string(c)))
	}
	return fmt.Sprintf("recipient=%c opcode=%c components=[%s] udp=%v tcp=%v", msg.recipient, msg.opcode, strings.Join(parts, ", "), msg.udp_addr, msg.tcp_addr)
}

func TestLocalPutAppendGet_Leader(t *testing.T) {
	fo, _ := newLeaderFileOps(t)
	t.Log("=== TestLocalPutAppendGet_Leader ===")

	t.Log("sending HdfsPut foo.txt -> \"hello\"")
	if err := fo.HdfsPut("foo.txt", []byte("hello")); err != nil {
		t.Fatalf("HdfsPut failed: %v", err)
	}
	t.Log("sending HdfsAppend foo.txt -> \" world\"")
	if err := fo.HdfsAppend("foo.txt", []byte(" world")); err != nil {
		t.Fatalf("HdfsAppend failed: %v", err)
	}

	data, err := fo.HdfsGet("foo.txt")
	if err != nil {
		t.Fatalf("HdfsGet failed: %v", err)
	}
	t.Logf("received data from HdfsGet: %q", string(data))
	if string(data) != "hello world" {
		t.Fatalf("unexpected data: %q", string(data))
	}
}

func TestLeaderHandlesPutAppendMessages(t *testing.T) {
	fo, _ := newLeaderFileOps(t)
	t.Log("=== TestLeaderHandlesPutAppendMessages ===")

	msgPut := Message{
		recipient:  'F',
		opcode:     'M',
		components: [][]byte{[]byte("bar.txt"), []byte("AAA")},
	}
	t.Logf("sending inbound PUT: %s", describeMessage(msgPut))
	fo.Inbox <- msgPut
	time.Sleep(20 * time.Millisecond) // allow PUT to finish before APPEND

	msgAppend := Message{
		recipient:  'F',
		opcode:     'A',
		components: [][]byte{[]byte("bar.txt"), []byte("BBB")},
	}
	t.Logf("sending inbound APPEND: %s", describeMessage(msgAppend))
	fo.Inbox <- msgAppend

	waitForFileContent(t, fo, "bar.txt", "AAABBB")
}

func TestLeaderHandlesGetRequestProducesResponse(t *testing.T) {
	fo, outbox := newLeaderFileOps(t)
	t.Log("=== TestLeaderHandlesGetRequestProducesResponse ===")

	if err := fo.localPut("baz.txt", []byte("XYZ")); err != nil {
		t.Fatalf("localPut failed: %v", err)
	}
	t.Log("seeded local file baz.txt with \"XYZ\"")

	responseAddr := &net.TCPAddr{IP: net.ParseIP("127.0.0.1"), Port: 9999}
	msgGet := Message{
		recipient:  'F',
		opcode:     'R',
		tcp_addr:   responseAddr,
		components: [][]byte{[]byte("2-worker"), []byte("baz.txt")},
	}
	t.Logf("sending inbound GET request: %s", describeMessage(msgGet))
	fo.Inbox <- msgGet

	msg := <-outbox
	t.Logf("leader emitted response: %s", describeMessage(msg))
	if msg.opcode != 'r' {
		t.Fatalf("expected opcode 'r', got %q", msg.opcode)
	}
	if string(msg.components[0]) != "baz.txt" {
		t.Fatalf("unexpected response filename: %q", string(msg.components[0]))
	}
	if string(msg.components[1]) != "XYZ" {
		t.Fatalf("unexpected response data: %q", string(msg.components[1]))
	}
}

func TestRemotePutEnqueuesCorrectMessage_Worker(t *testing.T) {
	fo, outbox := newWorkerFileOps(t)
	t.Log("=== TestRemotePutEnqueuesCorrectMessage_Worker ===")

	t.Log("calling worker HdfsPut foo.txt -> \"DATA\"")
	if err := fo.HdfsPut("foo.txt", []byte("DATA")); err != nil {
		t.Fatalf("HdfsPut failed: %v", err)
	}

	select {
	case msg := <-outbox:
		t.Logf("worker enqueued: %s", describeMessage(msg))
		if msg.recipient != 'F' {
			t.Fatalf("expected recipient 'F', got %q", msg.recipient)
		}
		if msg.opcode != 'M' {
			t.Fatalf("expected opcode 'M', got %q", msg.opcode)
		}
		if string(msg.components[0]) != "foo.txt" {
			t.Fatalf("unexpected filename: %q", string(msg.components[0]))
		}
		if string(msg.components[1]) != "DATA" {
			t.Fatalf("unexpected data: %q", string(msg.components[1]))
		}
		if msg.udp_addr == nil {
			t.Fatalf("expected udp_addr to be set")
		}
		if !reflect.DeepEqual(*msg.udp_addr, server_udps[leaderVMID-1]) {
			t.Fatalf("udp_addr mismatch: got %v want %v", msg.udp_addr, server_udps[leaderVMID-1])
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatalf("timed out waiting for outbox message")
	}
}

func TestRemoteAppendEnqueuesCorrectMessage_Worker(t *testing.T) {
	fo, outbox := newWorkerFileOps(t)
	t.Log("=== TestRemoteAppendEnqueuesCorrectMessage_Worker ===")

	t.Log("calling worker HdfsAppend foo.txt -> \"TAIL\"")
	if err := fo.HdfsAppend("foo.txt", []byte("TAIL")); err != nil {
		t.Fatalf("HdfsAppend failed: %v", err)
	}

	select {
	case msg := <-outbox:
		t.Logf("worker enqueued: %s", describeMessage(msg))
		if msg.recipient != 'F' {
			t.Fatalf("expected recipient 'F', got %q", msg.recipient)
		}
		if msg.opcode != 'A' {
			t.Fatalf("expected opcode 'A', got %q", msg.opcode)
		}
		if string(msg.components[0]) != "foo.txt" {
			t.Fatalf("unexpected filename: %q", string(msg.components[0]))
		}
		if string(msg.components[1]) != "TAIL" {
			t.Fatalf("unexpected data: %q", string(msg.components[1]))
		}
		if msg.udp_addr == nil {
			t.Fatalf("expected udp_addr to be set")
		}
		if !reflect.DeepEqual(*msg.udp_addr, server_udps[leaderVMID-1]) {
			t.Fatalf("udp_addr mismatch: got %v want %v", msg.udp_addr, server_udps[leaderVMID-1])
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatalf("timed out waiting for outbox message")
	}
}

func TestRemoteGetRoundTrip_Worker(t *testing.T) {
	fo, outbox := newWorkerFileOps(t)
	t.Log("=== TestRemoteGetRoundTrip_Worker ===")

	type result struct {
		data []byte
		err  error
	}
	resultCh := make(chan result, 1)

	go func() {
		t.Log("goroutine: issuing HdfsGet(\"get_me.txt\")")
		data, err := fo.HdfsGet("get_me.txt")
		resultCh <- result{data: data, err: err}
	}()

	var reqMsg Message
	select {
	case reqMsg = <-outbox:
	case <-time.After(500 * time.Millisecond):
		t.Fatalf("timed out waiting for GET request message")
	}

	t.Logf("worker enqueued GET request: %s", describeMessage(reqMsg))
	if reqMsg.recipient != 'F' {
		t.Fatalf("expected recipient 'F', got %q", reqMsg.recipient)
	}
	if reqMsg.opcode != 'R' {
		t.Fatalf("expected opcode 'R', got %q", reqMsg.opcode)
	}
	if len(reqMsg.components) < 2 || string(reqMsg.components[1]) != "get_me.txt" {
		t.Fatalf("unexpected components: %+v", reqMsg.components)
	}
	if reqMsg.tcp_addr == nil {
		t.Fatalf("expected tcp_addr to be set")
	}
	if !reflect.DeepEqual(*reqMsg.tcp_addr, server_tcps[leaderVMID-1]) {
		t.Fatalf("tcp_addr mismatch: got %v want %v", reqMsg.tcp_addr, server_tcps[leaderVMID-1])
	}

	resp := Message{
		recipient:  'F',
		opcode:     'r',
		components: [][]byte{[]byte("get_me.txt"), []byte("CONTENTS")},
	}
	t.Logf("simulating leader response: %s", describeMessage(resp))
	fo.Inbox <- resp

	select {
	case res := <-resultCh:
		t.Logf("HdfsGet returned data=%q err=%v", string(res.data), res.err)
		if res.err != nil {
			t.Fatalf("HdfsGet returned error: %v", res.err)
		}
		if string(res.data) != "CONTENTS" {
			t.Fatalf("unexpected data: %q", string(res.data))
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatalf("timed out waiting for HdfsGet response")
	}
}
