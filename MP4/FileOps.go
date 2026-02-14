package main

import (
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
)

// IMPORTANT: Set this to whatever vmID your leader has
const leaderVMID = 1

// FileOps - centralized HyDFS front-end.
//
// All files live on the leader. Workers send RPC-like messages to the leader.
// Messages (recipient = 'F'):
//   'M' : PUT/create/overwrite file  [ filename, data ]
//   'A' : APPEND to file             [ filename, data ]
//   'R' : GET file                   [ requesterNetworkID, filename ]
//   'r' : GET response               [ filename, data ]
type FileOps struct {
	// Where the leader stores all files
	rootDir string

	// Presence wiring (used by stubs for compilation)
	presence *Presence

	// PostOffice wiring
	Inbox            chan Message
	OutboxPostOffice chan<- Message

	// Pending GETs (workers waiting for responses)
	pendingGets   map[string]chan []byte
	pendingGetsMu sync.Mutex

	// Stub store tracker used by legacy CLI paths
	files []string
}

// Initialise FileOps on every node
// On the leader, rootDir is used. On workers, rootDir is ignored (no local storage).
func fileops_init(fo *FileOps, rootDir string, outbox chan<- Message) error {
	fo.rootDir = rootDir
	fo.OutboxPostOffice = outbox
	fo.Inbox = make(chan Message, 256)
	fo.pendingGets = make(map[string]chan []byte)
	if fo.files == nil {
		fo.files = []string{}
	}

	// Only leader needs the directory
	if self_vmID == leaderVMID {
		if err := os.MkdirAll(rootDir, 0755); err != nil {
			return fmt.Errorf("[error] [fileops] mkdir %s: %w", rootDir, err)
		}
		fmt.Printf("[info] [fileops] leader initialised with rootDir=%s\n", rootDir)
	} else {
		fmt.Printf("[info] [fileops] worker initialised (uses leader vmID=%d for HyDFS)\n", leaderVMID)
	}

	return nil
}

// INTERNAL: leader-only local path
func (fo *FileOps) localPath(filename string) string {
	return filepath.Join(fo.rootDir, filename)
}

// ============================= Legacy stubs =============================

// someone_died is a no-op placeholder to satisfy Presence callbacks.
func (fo *FileOps) someone_died(oldML map[string]MLEntry) {
	fmt.Printf("[warn] [fileops] someone_died stub invoked; no action taken (oldML size=%d)\n", len(oldML))
}

// list_local_store is a placeholder used by the CLI to avoid compilation errors.
func (fo *FileOps) list_local_store() []string {
	fmt.Printf("[warn] [fileops] list_local_store stub invoked; returning stub list\n")
	if fo.files == nil {
		return []string{}
	}
	return fo.files
}

// ======================= Public API for RainStorm =======================

// HdfsPut: create/overwrite file on leader
func (fo *FileOps) HdfsPut(filename string, data []byte) error {
	if self_vmID == leaderVMID {
		return fo.localPut(filename, data)
	}
	return fo.remotePut(filename, data)
}

// HdfsAppend: append to file on leader
func (fo *FileOps) HdfsAppend(filename string, data []byte) error {
	if self_vmID == leaderVMID {
		return fo.localAppend(filename, data)
	}
	return fo.remoteAppend(filename, data)
}

// HdfsGet: retrieve entire file from leader
func (fo *FileOps) HdfsGet(filename string) ([]byte, error) {
	if self_vmID == leaderVMID {
		return fo.localGet(filename)
	}
	return fo.remoteGet(filename)
}

// ============================= Local FS ops =============================
//
// These are called ONLY on leader. Workers never touch local FS for HyDFS.
//

func (fo *FileOps) localPut(filename string, data []byte) error {
	path := fo.localPath(filename)
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		return fmt.Errorf("[error] [fileops] localPut mkdir %s: %w", path, err)
	}
	if err := os.WriteFile(path, data, 0644); err != nil {
		return fmt.Errorf("[error] [fileops] localPut write %s: %w", path, err)
	}
	return nil
}

func (fo *FileOps) localAppend(filename string, data []byte) error {
	path := fo.localPath(filename)
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		return fmt.Errorf("[error] [fileops] localAppend mkdir %s: %w", path, err)
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return fmt.Errorf("[error] [fileops] localAppend open %s: %w", path, err)
	}
	defer f.Close()

	if _, err := f.Write(data); err != nil {
		return fmt.Errorf("[error] [fileops] localAppend write %s: %w", path, err)
	}
	return nil
}

func (fo *FileOps) localGet(filename string) ([]byte, error) {
	path := fo.localPath(filename)
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("[error] [fileops] localGet open %s: %w", path, err)
	}
	defer f.Close()

	data, err := io.ReadAll(f)
	if err != nil {
		return nil, fmt.Errorf("[error] [fileops] localGet read %s: %w", path, err)
	}
	return data, nil
}

// ============================ Remote helpers ============================

func udpAddrForVM(vmID int) (*net.UDPAddr, error) {
	idx := vmID - 1
	if idx < 0 || idx >= len(server_udps) {
		return nil, fmt.Errorf("unknown vmID=%d", vmID)
	}
	return &server_udps[idx], nil
}

func tcpAddrForVM(vmID int) (*net.TCPAddr, error) {
	idx := vmID - 1
	if idx < 0 || idx >= len(server_tcps) {
		return nil, fmt.Errorf("unknown vmID=%d", vmID)
	}
	return &server_tcps[idx], nil
}

func (fo *FileOps) remotePut(filename string, data []byte) error {
	dest, err := udpAddrForVM(leaderVMID)
	if err != nil {
		return fmt.Errorf("[error] [fileops] remotePut: %w", err)
	}

	fo.OutboxPostOffice <- Message{
		udp_addr:   dest,
		recipient:  'F',
		opcode:     'M',
		components: [][]byte{[]byte(filename), data},
	}
	fmt.Printf("[info] [fileops] remotePut enqueue filename=%s len=%d udp=%v\n", filename, len(data), dest)
	// Fire-and-forget is fine for MP4; if it fails, you'll see it in logs.
	return nil
}

func (fo *FileOps) remoteAppend(filename string, data []byte) error {
	dest, err := udpAddrForVM(leaderVMID)
	if err != nil {
		return fmt.Errorf("[error] [fileops] remoteAppend: %w", err)
	}

	fo.OutboxPostOffice <- Message{
		udp_addr:   dest,
		recipient:  'F',
		opcode:     'A',
		components: [][]byte{[]byte(filename), data},
	}
	fmt.Printf("[info] [fileops] remoteAppend enqueue filename=%s len=%d udp=%v\n", filename, len(data), dest)
	return nil
}

func (fo *FileOps) remoteGet(filename string) ([]byte, error) {
	dest, err := tcpAddrForVM(leaderVMID)
	if err != nil {
		return nil, fmt.Errorf("[error] [fileops] remoteGet: %w", err)
	}

	respCh := make(chan []byte, 1)
	fo.pendingGetsMu.Lock()
	fo.pendingGets[filename] = respCh
	fo.pendingGetsMu.Unlock()

	fo.OutboxPostOffice <- Message{
		tcp_addr:  dest,
		recipient: 'F',
		opcode:    'R',
		components: [][]byte{
			[]byte(self_networkID), // who to send response to
			[]byte(filename),
		},
	}
	fmt.Printf("[info] [fileops] remoteGet enqueue filename=%s tcp=%v\n", filename, dest)

	data := <-respCh

	fo.pendingGetsMu.Lock()
	delete(fo.pendingGets, filename)
	fo.pendingGetsMu.Unlock()

	return data, nil
}

// =============================== Main loop ==============================
//
// Run this as a goroutine on every node: go fileops_loop(&fo)
//
// Leader will handle 'M','A','R'; workers will only care about 'r' for GET.
//

func fileops_loop(fo *FileOps) {
	fmt.Printf("[info] [fileops] entering main loop (self_vmID=%d, leaderVMID=%d)\n", self_vmID, leaderVMID)

	for {
		inbound := <-fo.Inbox
		// fmt.Printf("[info] [fileops] inbound opcode=%c components=%v udp=%v tcp=%v\n", inbound.opcode, inbound.components, inbound.udp_addr, inbound.tcp_addr)

		go func(msg Message) {
			switch msg.opcode {

			case 'M': // PUT [filename, data]
				if self_vmID != leaderVMID {
					// Only leader should see these; if misrouted, ignore
					return
				}
				filename := string(msg.components[0])
				data := msg.components[1]
				if err := fo.localPut(filename, data); err != nil {
					fmt.Printf("[error] [fileops] PUT %s failed: %v\n", filename, err)
				} else {
					fmt.Printf("[info] [fileops] PUT %s (len=%d)\n", filename, len(data))
				}

			case 'A': // APPEND [filename, data]
				if self_vmID != leaderVMID {
					return
				}
				filename := string(msg.components[0])
				data := msg.components[1]
				if err := fo.localAppend(filename, data); err != nil {
					fmt.Printf("[error] [fileops] APPEND %s failed: %v\n", filename, err)
				} else {
					fmt.Printf("[info] [fileops] APPEND %s (len=%d)\n", filename, len(data))
				}

			case 'R': // GET request [requesterNetworkID, filename]
				if self_vmID != leaderVMID {
					return
				}
				reqNetID := string(msg.components[0])
				filename := string(msg.components[1])

				data, err := fo.localGet(filename)
				if err != nil {
					fmt.Printf("[error] [fileops] GET %s failed: %v (sending empty)\n", filename, err)
					data = []byte{}
				}

				// Prefer TCP response if we have a return address from PostOffice; fall back to UDP otherwise.
				if msg.tcp_addr != nil {
					msg.tcp_addr.Port = TCP_PORT
					fo.OutboxPostOffice <- Message{
						tcp_addr:   msg.tcp_addr,
						recipient:  'F',
						opcode:     'r',
						components: [][]byte{[]byte(filename), data},
					}
				} else {
					vmID, err := vmIDFromNetworkID(reqNetID)
					if err != nil {
						fmt.Printf("[error] [fileops] GET response: bad requester %s: %v\n", reqNetID, err)
						return
					}
					dest, err := udpAddrForVM(vmID)
					if err != nil {
						fmt.Printf("[error] [fileops] GET response: %v\n", err)
						return
					}

					fo.OutboxPostOffice <- Message{
						udp_addr:   dest,
						recipient:  'F',
						opcode:     'r',
						components: [][]byte{[]byte(filename), data},
					}
				}
				fmt.Printf("[info] [fileops] handled GET request for %s (len=%d)\n", filename, len(data))

			case 'r': // GET response [filename, data]
				fmt.Printf("[info] [fileops] received small r\n")
				filename := string(msg.components[0])
				data := msg.components[1]

				fo.pendingGetsMu.Lock()
				ch, ok := fo.pendingGets[filename]
				fo.pendingGetsMu.Unlock()
				if ok {
					ch <- data
					fmt.Printf("[info] [fileops] delivered GET response for %s (len=%d)\n", filename, len(data))
				}
				// if no one is waiting, just drop

			default:
				// ignore unknown opcodes
			}
		}(inbound)
	}
}

// Extract vmID from networkID like "3-foo"
func vmIDFromNetworkID(netID string) (int, error) {
	parts := strings.SplitN(netID, "-", 2)
	return strconv.Atoi(parts[0])
}
