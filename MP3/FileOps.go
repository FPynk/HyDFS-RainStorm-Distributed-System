package main

// Shrine to the omnissiah
//      <>
// 		/\
// 	   /  \
//    <|  |>
//
// Praise be that It blesses thou distributed system

import (
	"bytes"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"sync"
	"time"
)

const (
	ackTimeout = 3000 * time.Millisecond
)

// WriteKey uniquely identifies a write for quorum tracking
type WriteKey struct {
	filename 	string
	blockIndex 	int
}

// QuorumWait tracks W=2/3 acks, count self immediately
type QuorumWait struct {
	needed 	int				// how many more acks till quorum
	acked 	map[int]bool    // VM IDs that acked
	done 	chan struct{} 	// closed when quorum satisfied
}

type FileOps struct {
	// the files held on this node
	files map[string]*File

	// the inbox that we accept instructions from PostOffice through
	Inbox 	chan Message

	// send messages via postoffice
	OutboxPostOffice chan<- Message

	// map of WriteKey -> QuorumWait for ack correlation
	pending map[WriteKey]*QuorumWait

	filesMu		sync.RWMutex
	pendingMu 	sync.Mutex

	// TODO set up tracking
	cli_minidx_tracker *map[string]int
	minidxMu 	sync.Mutex

	presence *Presence
}

// =================== Helper functions ===================
func (fo *FileOps) lockedDelete(key WriteKey) {
	fo.pendingMu.Lock()
	delete(fo.pending, key)
	fo.pendingMu.Unlock()
}

// create empty locl File record if absent
func (fo *FileOps) ensureFile(filename string) *File {
    fo.filesMu.RLock()
    f, ok := fo.files[filename]
    fo.filesMu.RUnlock()
    if ok {
        return f
    }

    nf := file_init()
    nf.filename = filename

    fo.filesMu.Lock()
    if f2, exists := fo.files[filename]; exists { // lost race
        fo.filesMu.Unlock()
        return f2
    }
    fo.files[filename] = &nf
    fo.filesMu.Unlock()
    return &nf
}

// quorum tracking, create/get the wait record for a write
func (fo *FileOps) ensureQuorum(key WriteKey, need int) *QuorumWait {
	fo.pendingMu.Lock()
    defer fo.pendingMu.Unlock()
	if qw, ok := fo.pending[key]; ok {
		return qw
	}
	qw := &QuorumWait{
		needed: need,
		acked: make(map[int]bool, 3),
		done: make(chan struct{}), 
	}
	fo.pending[key] = qw
	return qw
}

// markAck, count replica or self toward quorum
func (fo *FileOps) markAck(key WriteKey, vmID int) {
	fo.pendingMu.Lock()
    defer fo.pendingMu.Unlock()
	// does this quorum Wait exist and have we already marked this guy? idempotent
	if qw, ok := fo.pending[key]; ok && !qw.acked[vmID] {
		qw.acked[vmID] = true
		if qw.needed > 0 {
			qw.needed--
			// gotten quorum
			if qw.needed == 0 {
				close(qw.done)
			}
		}
	}
}

// source -> replica 'a' TCP [filename, blockIndex, content]
func (fo *FileOps) sendReplicateAppend(toVM int, filename string, idx int, payload []byte) {
	// sanity check within range
	if toVM <= 0 || toVM > len(server_tcps) {
		fmt.Printf("[fileops] replicate: invalid VM %d\n", toVM)
		return
	}
	dst := server_tcps[toVM - 1]
	fmt.Printf("[fileops] replicating to VM %d, dst = %s\n", toVM, dst.String())
	fo.OutboxPostOffice <- Message {
		tcp_addr: 	&dst,
		recipient: 	'F',
		opcode: 	'a',
		components: [][]byte{
			[]byte(filename),
			[]byte(strconv.Itoa(idx)),
			payload,
		},
	}
}

func (fo *FileOps) cli_set_minidx(filename string, idx int) {
	fo.minidxMu.Lock()
	defer fo.minidxMu.Unlock()
	if fo.cli_minidx_tracker == nil {
		m := make(map[string]int)
		fo.cli_minidx_tracker = &m
	}
	cur := (*fo.cli_minidx_tracker)[filename]
	if idx > cur { // monotonic
		(*fo.cli_minidx_tracker)[filename] = idx
	}
}

func (fo *FileOps) cli_get_minidx(filename string) (int, bool) {
	fo.minidxMu.Lock()
	defer fo.minidxMu.Unlock()
	if fo.cli_minidx_tracker == nil {
		return -1, false
	}
	v, ok := (*fo.cli_minidx_tracker)[filename]
	return v, ok
}

func (fo *FileOps) cli_clear_minidx(filename string) {
	fo.minidxMu.Lock()
	defer fo.minidxMu.Unlock()
	if fo.cli_minidx_tracker != nil {
		delete(*fo.cli_minidx_tracker, filename)
	}
}

// returns whether or not a file exists on this node
func (fo *FileOps) fileops_exists(filename string) bool {
	fo.filesMu.RLock()
    _, ok := fo.files[filename]
    fo.filesMu.RUnlock()
	return ok
}

// =================== Helper functions END ===================

// initialises a new FileOps object
func fileops_init(fo *FileOps, minidx_tracker *map[string]int) {
	// map of filename to File pointers
	fo.files = make(map[string]*File)
	fo.Inbox = make(chan Message, 256)
	fo.pending = make(map[WriteKey]*QuorumWait)
	fo.cli_minidx_tracker = minidx_tracker
}

// creates a new file on the network as Source, replicates first block to peers, waits W = 2
// Assume that new file request is always received by source, will call this function
func (fo *FileOps) fileops_create(filename string, content []byte) bool {
	fmt.Printf("[fileops] CREATE %q: initiated on vm%d\n", filename, self_vmID)
	// we must be the source to rrun this
	if !fo.presence.ring_curr_is_file_source(filename) {
		fmt.Printf("[fileops] CREATE %q: not source on VM%d; should forward\n", filename, self_vmID)
		return false
	}
	fo.filesMu.RLock()
	_, exists := fo.files[filename]
	fo.filesMu.RUnlock()

	// If already exists, ignore (idempotent create)
	if exists {
		fmt.Printf("[fileops] CREATE %q: already exists. IGNORE\n", filename)
		return true
	}

	// init file and first block (index = 0)
	file := file_init()
	file.filename = filename
	blk := block_init(content, filename, 0)
	local_file_append(&file, blk)
	fo.filesMu.Lock()
    fo.files[filename] = &file
    fo.filesMu.Unlock()

	// quorum w=2/3, self + 1 more
	key := WriteKey{filename: filename, blockIndex: 0}
	qw := fo.ensureQuorum(key, 2)
	fo.markAck(key, self_vmID)

	// replicate to peers
	replicas := fo.presence.ring_get_peers(filename) // usually 2 vmids
	// fmt.Printf("[fileops] CREATE %q: replicating to %d, %d\n", filename, replicas[0], replicas[1])
	for _, vm := range replicas {
		fo.sendReplicateAppend(vm, filename, 0, blk.data)
	}

	select {
		case <-qw.done:
					fmt.Printf("[fileops] CREATE OK file=%s idx=0 replicas=%v acks=%v\n",
			filename, fo.presence.ring_get_r3_window(filename, nil), qw.acked)
			fo.lockedDelete(key) // cleanup
			return true
		case <-time.After(ackTimeout):
			fmt.Printf("[fileops] CREATE TIMEOUT file=%s idx=0 acks=%v\n", filename, qw.acked)
			fo.lockedDelete(key) // cleanup
			return false
	}
}

// reads ordered bytes of a file stored locally (no forwarding)
// caller decides routing
func (fo *FileOps) fileops_read(filename string) []byte {
	fo.filesMu.RLock()
    f, ok := fo.files[filename]
    fo.filesMu.RUnlock()
	if !ok {
		fmt.Printf("[fileops] local read, filename %s not found\n", filename)
		return nil
	}
	var buf bytes.Buffer
	for _, b := range file_blocks_snapshot(f) {
		buf.Write(b.data)
		// do we need to separate each block? or is it already done
	}
	return buf.Bytes()
}

// appends to a file on the network on another node
// As source, use this to update replicas and get quorum ack
func (fo *FileOps) fileops_network_append(filename string, content []byte) (int, bool) {
	//  only source should run this
	if !fo.presence.ring_curr_is_file_source(filename) {
		fmt.Printf("[fileops] APPEND %q: not source on VM%d; should forward\n", filename, self_vmID)
		return -1, false
	}

	// Ensure file exists locally (create empty manifest if missing)
	fo.filesMu.RLock()
	f, ok := fo.files[filename]
	fo.filesMu.RUnlock()
	if !ok {
		tmp := file_init()
		tmp.filename = filename
		fo.filesMu.Lock()
		if f2, ok2 := fo.files[filename]; ok2 {
			f = f2
		} else {
			fo.files[filename] = &tmp
			f = &tmp
		}
		fo.filesMu.Unlock()
	}

	// decide next block index form file's lastIndex
	nextIdx := file_last_index(f) + 1
	blk := block_init(content, filename, nextIdx)
	local_file_append(f, blk)

	// quorum w=2/3 -> count self, need 1 more
	key := WriteKey{filename: filename, blockIndex: nextIdx}
	qw := fo.ensureQuorum(key, 2)
	fo.markAck(key, self_vmID)

	// replicate to peers
	replicas := fo.presence.ring_get_peers(filename)
	for _, vm := range replicas {
		fo.sendReplicateAppend(vm, filename, nextIdx, blk.data)
	}

	select {
	case<-qw.done:
		fmt.Printf("[fileops] APPEND OK file=%s idx=%d replicas=%v acks=%v\n",
			filename, nextIdx, fo.presence.ring_get_r3_window(filename, nil), qw.acked)
		fo.lockedDelete(key) // cleanup
		// return index for client to update min index
		return nextIdx, true
	case<-time.After(ackTimeout):
		fmt.Printf("[fileops] APPEND TIMEOUT file=%s idx=%d acks=%v\n", filename, nextIdx, qw.acked)
		fo.lockedDelete(key)
		return nextIdx, false
	}
}

// ===== Forwarding to the source (when this node is NOT the source) =====

// Brief: Forward a CREATE request to the current source for filename.
// Input: filename, content. Output: none.
// Use: In fileops_loop, upon 'M' from client and !fo.presence.ring_curr_is_file_source(...).
func (fo *FileOps) forward_create_to_source(filename string, content []byte) {
	srcVM := fo.presence.ring_compute_file_vmID(filename, nil)
	if srcVM <= 0 || srcVM > len(server_tcps) {
		fmt.Printf("[fileops] forward CREATE: no valid source for %q (vm=%d)\n", filename, srcVM)
		return
	}
	if srcVM == self_vmID {
		// defensive: caller should have checked, but avoid self-forward
		fo.fileops_create(filename, content)
		return
	}
	dst := server_tcps[srcVM - 1]
	fo.OutboxPostOffice <- Message{
		tcp_addr: &dst,
		recipient: 'F',
		opcode:	   'M',
		components: [][]byte{
			[]byte(filename),
			content,
		},
	}
	fmt.Printf("[fileops] forwarded CREATE %q -> VM%d\n", filename, srcVM)
}

// Brief: Forward an APPEND request to the current source for filename.
// Input: filename, content. Output: none.
// Use: In fileops_loop, upon 'A' from client and !fo.presence.ring_curr_is_file_source(...).
func (fo *FileOps) forward_append_to_source(filename string, content []byte) {
	srcVM := fo.presence.ring_compute_file_vmID(filename, nil)
	if srcVM <= 0 || srcVM > len(server_tcps) {
		fmt.Printf("[fileops] forward APPEND: no valid source for %q (vm=%d)\n", filename, srcVM)
		return
	}
	if srcVM == self_vmID {
		// defensive: caller should have checked, but avoid self-forward
		fo.fileops_network_append(filename, content)
		return
	}
	dst := server_tcps[srcVM-1]
	fo.OutboxPostOffice <- Message{
		tcp_addr:  &dst,
		recipient: 'F',
		opcode:    'A',
		components: [][]byte{
			[]byte(filename),
			content,
		},
	}
	fmt.Printf("[fileops] forwarded APPEND %q -> VM%d\n", filename, srcVM)
}

// ===== Replica path for replicate-append ('a') =====

// Brief: Apply a replicate-append on this replica and ACK the source.
// Input: filename, blockIndex, payload, source_addr (the TCP addr we received 'a' from).
// Use: In fileops_loop on opcode 'a': call this to local_file_append and then send 'k'.
func (fo *FileOps) replica_apply_and_ack(filename string, blockIndex int, payload []byte, source_addr *net.TCPAddr) {
	// ensure local file record
	f := fo.ensureFile(filename)

	// apply (OOO-safe; duplicate idx ignored by local_file_append)
	blk := block_init(payload, filename, blockIndex)
	local_file_append(f, blk)

	// send k ACK back to source
	fmt.Printf("[fileops] ACK %s file %d blkIdx to %s\n", filename, blockIndex, source_addr.String())
	fo.send_replica_ack(source_addr, filename, blockIndex)
}


// Brief: Send a replica ACK ('k') to the source confirming apply of (filename, blockIndex).
// Input: source_addr, filename, blockIndex. Output: none.
// Use: Called by replica_apply_and_ack after successful local_file_append.
func (fo *FileOps) send_replica_ack(source_addr *net.TCPAddr, filename string, blockIndex int) {
	srcVM := fo.presence.ring_compute_file_vmID(filename, nil)
	if srcVM <= 0 || srcVM > len(server_udps) {
		fmt.Printf("[fileops] replica ACK: no valid source for %q (vm=%d)\n", filename, srcVM)
		return
	}
	if srcVM == self_vmID {
		// shouldn't ack to self happen on the replica path; nothing to ACK to self
		return
	}

	dst := &server_udps[srcVM-1]
	// fmt.Printf("sUDP %v\n", server_udps)
	fo.OutboxPostOffice <- Message{
		udp_addr:  dst,
		recipient: 'F',
		opcode:    'k',
		components: [][]byte{
			[]byte(filename),
			[]byte(strconv.Itoa(blockIndex)),
			[]byte(strconv.Itoa(self_vmID)), // senderID so source can count unique ACKs
		},
	}
	fmt.Printf("[fileops] sent ACK 'k' file=%s idx=%d VM%d -> VM%d %s\n", filename, blockIndex, self_vmID, srcVM, dst.String())
	tmp := [][]byte{
			[]byte(filename),
			[]byte(strconv.Itoa(blockIndex)),
			[]byte(strconv.Itoa(self_vmID)), // senderID so source can count unique ACKs
		}
	fmt.Printf("contents: %v\n", tmp)
}

// ===== Source path for replica ACKs ('k') =====

// Brief: Record an incoming replica ACK toward quorum for (filename, blockIndex).
// Input: filename, blockIndex, sender_vmid. Output: none.
// Use: In fileops_loop on opcode 'k': call markAck(WriteKey{...}, sender_vmid).
func (fo *FileOps) source_handle_replica_ack(filename string, blockIndex int, sender_vmid int) {
	key := WriteKey{filename: filename, blockIndex: blockIndex}
	fo.markAck(key, sender_vmid)

	fo.pendingMu.Lock()
	qw, ok := fo.pending[key]
	remaining := 0
	if ok { remaining = qw.needed }
	fo.pendingMu.Unlock()

	if ok {
		fmt.Printf("[fileops] recv 'k' file=%s idx=%d from VM%d (remaining=%d)\n",
			filename, blockIndex, sender_vmid, remaining)
	} else {
		fmt.Printf("[fileops] recv late 'k' file=%s idx=%d from VM%d (no pending)\n",
			filename, blockIndex, sender_vmid)
	}
}

// ===== Client responses from this node (source/replica) =====

// Brief: Send a COMMIT ACK ('K') to the client indicating quorum for an append/create.
// Input: client_addr, filename, blockIndex. Output: none.
// Use: In fileops_loop after fileops_create / fileops_network_append returns successfully.
func (fo *FileOps) send_client_commit_ack(client_addr *net.TCPAddr, filename string, blockIndex int) {
	if client_addr == nil {
		fmt.Printf("[fileops] send 'K' failed: nil client addr for file=%s idx=%d\n", filename, blockIndex)
		return
	}
	fo.OutboxPostOffice <- Message{
		tcp_addr:  client_addr,
		recipient: 'F',
		opcode:    'K',
		components: [][]byte{
			[]byte(filename),
			[]byte(strconv.Itoa(blockIndex)),
		},
	}
	fmt.Printf("[fileops] sent 'K' file=%s idx=%d -> %s\n",
		filename, blockIndex, client_addr.String())
}

// Brief: Send a CONTENT response ('C') with the current ordered bytes of filename
// Input: client_addr, filename, content. Output: none
// Use: In fileops_loop handling 'R': after preparing bytes (and RMW gating if needed)
func (fo *FileOps) send_content_response(client_addr *net.TCPAddr, filename string, content []byte) {
	// check if client addr exists
	if client_addr == nil {
		fmt.Printf("[fileops] send 'C' failed: nil client addr for file=%s len=%d\n", filename, len(content))
		return
	}
	fo.OutboxPostOffice <- Message{
		tcp_addr:  client_addr,
		recipient: 'F',
		opcode:    'C',
		components: [][]byte{
			[]byte(filename),
			content,
		},
	}
	fmt.Printf("[fileops] sent 'C' file=%s bytes=%d -> %s\n",
		filename, len(content), client_addr.String())
}

// ===== Re-replication utilities (membership changes) =====
// Brief: Copy the entire file to a brand-new replica VM (stream as a sequence of 'a')
// Input: to_vmid, filename. Output: none
// Use: When Presence change makes this node the source and a new replica enters the RF=3 window
func (fo *FileOps) replicate_full_file_to(to_vmid int, filename string) {
	if to_vmid <= 0 || to_vmid > len(server_tcps) {
		fmt.Printf("[fileops] replicate_full_file_to: invalid VM %d\n", to_vmid)
		return
	}
	if to_vmid == self_vmID {
		fmt.Printf("[fileops] replicate_full_file_to: skip self for %q\n", filename)
		return
	}
	if !fo.presence.ring_curr_is_file_source(filename) {
		fmt.Printf("[fileops] replicate_full_file_to: this VM%d is not source for %q\n", self_vmID, filename)
		// allow only the source to drive full copy; return to avoid split-brain pushes
		return
	}

	fo.filesMu.RLock()
	f, ok := fo.files[filename]
	fo.filesMu.RUnlock()
	if !ok {
		fmt.Printf("[fileops] replicate_full_file_to: file %q not found locally on VM%d\n", filename, self_vmID)
		return
	}

	dst := server_tcps[to_vmid-1]
	blocks := file_blocks_snapshot(f) // ordered by appliedIndex

	// re use append inorder to copy over the file
	for _, b := range blocks {
		fo.OutboxPostOffice <- Message{
			tcp_addr:  &dst,
			recipient: 'F',
			opcode:    'a',
			components: [][]byte{
				[]byte(filename),
				[]byte(strconv.Itoa(b.blockIndex)),
				b.data,
			},
		}
	}
	fmt.Printf("[fileops] replicate_full_file_to: streamed %d blocks of %q VM%d -> VM%d\n", len(blocks), filename, self_vmID, to_vmid)
}

// Brief: Instruct a node that is no longer in the RF=3 window to delete a file
// Input: victim_vmid, filename. Output: none
// Use: After re-replication is healthy, ask old holder to GC; implement with a small delete opcode or RPC
func (fo *FileOps) instruct_delete_file_on(victim_vmid int, filename string) {
	if victim_vmid <= 0 || victim_vmid > len(server_udps) {
		fmt.Printf("[fileops] instruct_delete_file_on: invalid VM %d\n", victim_vmid)
		return
	}
	if victim_vmid == self_vmID {
		// If we decide to GC locally, do it directly elsewhere; don't self-RPC.
		fmt.Printf("[fileops] instruct_delete_file_on: skip self for %q\n", filename)
		return
	}

	dst := &server_udps[victim_vmid-1]
	fo.OutboxPostOffice <- Message{
		udp_addr:  dst,
		recipient: 'F',
		opcode:    'd', // delete-file instruction on replica
		components: [][]byte{
			[]byte(filename),
		},
	}
	fmt.Printf("[fileops] instruct_delete_file_on: told VM%d to delete %q\n", victim_vmid, filename)
}

// someone_died is invoked by Presence when a fail-stop occurs
// old_dudes is the *previous* membership map. Presence has the new one
// For every locally-held file where THIS VM is now the source, ask Presence
// which NEW replica VMs must receive the file, and stream the full file to them
func (fo *FileOps) someone_died(old_dudes map[string]MLEntry) {
	// Presence must be wired
	if fo.presence == nil {
		fmt.Printf("[fileops] someone_died: presence is nil; skipping\n")
		return
	}

	// Snapshot local filenames without holding the lock during network I/O
	fo.filesMu.RLock()
	filenames := make([]string, 0, len(fo.files))
	for name := range fo.files {
		filenames = append(filenames, name)
	}
	fo.filesMu.RUnlock()
	fmt.Printf("[fileops] someone_died: %d files to check\n", len(filenames))

	for _, filename := range filenames {
		// Only the current source should drive re-replication for this file
		// fmt.Printf("[fileops] someone_died ring_curr_is_file_source\n")
		if !fo.presence.ring_curr_is_file_source(filename) {
			fmt.Printf("[fileops] someone_died I am a replicant\n")
			continue
		}

		// Ask Presence who the NEW replicas should be (diff vs old membership)
		// Assumption: coffin_bearers returns []int of VM IDs that need a fresh copy
		// fmt.Printf("[fileops] someone_died ring_coffin_bearers\n")
		newReplicas := fo.presence.ring_coffin_bearers(filename, &old_dudes, nil)
		fmt.Printf("[fileops] someone_died ring_coffin_bearers output: %v\n", newReplicas)
		if len(newReplicas) == 0 {
			continue
		}

		fmt.Printf("[fileops] re-replicate %q: new replicas=%v (vm=%d is source)\n",
			filename, newReplicas, self_vmID)

		// Kick off copies in parallel; replicate_full_file_to validates bounds and source-ness
		for _, vmid := range newReplicas {
			// Skip obvious bad or self targets early (also rechecked inside helper).
			if vmid == self_vmID || vmid <= 0 || vmid > len(server_tcps) {
				fmt.Printf("[fileops] re-replicate %q: skip vmid=%d (self/invalid)\n", filename, vmid)
				continue
			}
			fmt.Printf("[fileops] re-replicate %q: VM%d -> VM%d\n", filename, self_vmID, vmid)
			go fo.replicate_full_file_to(vmid, filename)
		}
	}
	fmt.Printf("[fileops] someone_died Exiting\n")
}


// ===== Convenience for CLI features =====

// Brief: List all filenames stored locally on this node
// Input: none. Output: slice of filenames
// Use: Implements `liststore` quickly without peeking into File internals
func (fo *FileOps) list_local_store() []string {
	fo.filesMu.RLock()
	names := make([]string, 0, len(fo.files))
	for name := range fo.files {
		names = append(names, name)
	}
	fo.filesMu.RUnlock()
	sort.Strings(names)
	return names
}

// main FileOps loop, process Messages in Inbox
func fileops_loop(fo *FileOps) {
	for {
		in := <-fo.Inbox

		switch in.opcode {

		// -------------------- CREATE (client or forwarder) --------------------
		case 'M': {
			filename := string(in.components[0])
			content  := in.components[1]
			client   := in.tcp_addr // who to ACK 'K' back to
			client.Port = TCP_PORT

			fmt.Printf("[fileops] vm%d received CREATE for %q from %v\n", self_vmID, filename, client)

			if fo.presence.ring_curr_is_file_source(filename) {
				// Run create in a goroutine so the loop can keep processing 'k' ACKs
				go func(fn string, body []byte, clientAddr *net.TCPAddr) {
					ok := fo.fileops_create(fn, body)
					if ok {
						fo.send_client_commit_ack(clientAddr, fn, 0)
					} else {
						fmt.Printf("[fileops] CREATE no quorum within timeout for %q\n", fn)
					}
				}(filename, content, client)
			} else {
				fo.forward_create_to_source(filename, content)
			}
		}

		// -------------------- APPEND (client or forwarder) --------------------
		case 'A': {
			filename := string(in.components[0])
			content  := in.components[1]
			client   := in.tcp_addr
			client.Port = TCP_PORT

			if fo.presence.ring_curr_is_file_source(filename) {
				// Run append in a goroutine so loop can keep processing 'k' acks.
				go func(fn string, body []byte, clientAddr *net.TCPAddr) {
					idx, ok := fo.fileops_network_append(fn, body)
					if ok {
						fo.send_client_commit_ack(clientAddr, fn, idx)
					} else {
						fmt.Printf("[fileops] APPEND no quorum for %q idx=%d (no 'K' sent)\n", fn, idx)
					}
				}(filename, content, client)
			} else {
				fo.forward_append_to_source(filename, content)
			}
		}

		// -------------------- READ (client get) --------------------
		case 'R': {
			filename := string(in.components[0])
			local_filename := string(in.components[1])

			// optional minIndex for RMW; default -1
			minIdx := -1
			if len(in.components) >= 3 {
				if v, err := strconv.Atoi(string(in.components[2])); err == nil {
					minIdx = v
				}
			} else {
				// If client didn't specify, check myself
				if v, ok := fo.cli_get_minidx(filename); ok {
					minIdx = v
				}
			}

			// Construct TCP return address from TCP sender (read requests are TCP)
			var clientAddr *net.TCPAddr
			if in.tcp_addr != nil {
				clientAddr = in.tcp_addr
				clientAddr.Port = TCP_PORT
			} else if in.udp_addr != nil {
				clientAddr = &net.TCPAddr{IP: in.udp_addr.IP, Port: TCP_PORT}
			}
			// TODO implement forwarding for READ, currently only works if I am the source
			// NOT NEEDED CLI will handle sending Read directly to the source
			// Serve from local state (simple path).
			fo.filesMu.RLock()
			f, ok := fo.files[filename]
			fo.filesMu.RUnlock()
			if !ok {
				fmt.Printf("[fileops] READ %q not found locally; returning empty\n", filename)
				fo.send_content_response(clientAddr, filename, nil)
				continue
			}

			// RMW floor: if we're not caught up, you may choose to forward to source. For now, return local.
			if minIdx >= 0 && file_applied_index(f) < minIdx {
				fmt.Printf("[fileops] READ %q minIndex=%d > applied=%d; returning local anyway (simplified)\n",
					filename, minIdx, file_applied_index(f))
			}

			data := fo.fileops_read(filename)
			fo.send_content_response(clientAddr, local_filename, data)
		}

		// -------------------- REPLICA APPLY ('a' from source) --------------------
		case 'a': {
			filename  := string(in.components[0])
			blockIdx, _ := strconv.Atoi(string(in.components[1]))
			payload   := in.components[2]
			fo.replica_apply_and_ack(filename, blockIdx, payload, in.tcp_addr)
		}

		// -------------------- REPLICA ACK ('k' to source) --------------------
		case 'k': {
			filename  := string(in.components[0])
			blockIdx, _ := strconv.Atoi(string(in.components[1]))
			senderVM, _ := strconv.Atoi(string(in.components[2]))
			fmt.Printf("[fileops] mainloop 'k' - filename %s blockIdx %d senderVM %d\n", filename, blockIdx, senderVM)
			fmt.Printf("message comp len = %d\n", len(in.components))
			fmt.Printf("content: %v\n", in.components)
			fo.source_handle_replica_ack(filename, blockIdx, senderVM)
		}

		// -------------------- MERGE request (stub) --------------------
		case 'X': {
			filename := string(in.components[0])
			fmt.Printf("[fileops] MERGE requested for %q (stub)\n", filename)
			// TODO: implement deterministic merge pulse if you keep per-append buffers
		}

		// -------------------- MULTIAPPEND initiation (stub) --------------------
		case 'I': {
			// components: (filename) (vmIDs...) (localpaths...)
			fmt.Printf("[fileops] MULTIAPPEND requested (stub)\n")
			// TODO: parse and fan out "append localfile -> filename" to listed VMs
			// components: [ HyDFSfilename , local_path ]
			if len(in.components) < 2 {
				fmt.Printf("[fileops] MULTIAPPEND: bad args (need hdfsname, localpath)\n")
				break
			}
			hdfsName  := string(in.components[0])
			localPath := string(in.components[1])

			// Read the local file on THIS VM
			data, err := os.ReadFile(localPath)
			if err != nil {
				fmt.Printf("[fileops] MULTIAPPEND: read %q failed: %v\n", localPath, err)
				break
			}

			fmt.Printf("[fileops] MULTIAPPEND start vm=%d file=%s src=%s bytes=%d\n",
				self_vmID, hdfsName, localPath, len(data))

			// Act like a local client append
			if fo.presence.ring_curr_is_file_source(hdfsName) {
				idx, ok := fo.fileops_network_append(hdfsName, data)
				if ok {
					fmt.Printf("[fileops] MULTIAPPEND commit vm=%d file=%s idx=%d\n",
						self_vmID, hdfsName, idx)
				} else {
					fmt.Printf("[fileops] MULTIAPPEND quorum-failed vm=%d file=%s (idx=%d)\n",
						self_vmID, hdfsName, idx)
				}
			} else {
				// Fire-and-forget forward; source will handle quorum and may send 'K' back to us.
				fo.forward_append_to_source(hdfsName, data)
				fmt.Printf("[fileops] MULTIAPPEND forwarded vm=%d -> source for file=%s\n",
					self_vmID, hdfsName)
			}
		}

		// -------------------- CONTENT delivery to this node (client side) --------------------
		case 'C': {
			filename := string(in.components[0])
			content  := in.components[1]
			fmt.Printf("[fileops] CONTENT received for %q bytes=%d (client-side handling)\n", filename, len(content))

			const artifactDir = "artifacts"
			if err := os.MkdirAll(artifactDir, 0755); err != nil {
				fmt.Printf("[fileops] failed to create %s: %v\n", artifactDir, err)
				continue
			}

			destPath := filepath.Join(artifactDir, filename)
			if err := os.WriteFile(destPath, content, 0644); err != nil {
				fmt.Printf("[fileops] failed to write %q -> %s: %v\n", filename, destPath, err)
				continue
			}
			fmt.Printf("[fileops] wrote %d bytes from %q to %s\n", len(content), filename, destPath)
		}

		// -------------------- DELETE-file instruction ('d') --------------------
		case 'd': {
			fo.filesMu.Lock()
			filename := string(in.components[0])
			if _, ok := fo.files[filename]; ok {
				delete(fo.files, filename)
				fo.filesMu.Unlock()
				fo.cli_clear_minidx(filename) // also clear local minidx tracker for this file
				fmt.Printf("[fileops] DELETE applied for %q\n", filename)
			} else {
				fmt.Printf("[fileops] DELETE ignored for %q (not present)\n", filename)
				fo.filesMu.Unlock()
			}
		}

		// -------------------- Client commit ACK ('K') to this node (rare) --------------------
		case 'K': {
			filename  := string(in.components[0])
			blockIdx, _ := strconv.Atoi(string(in.components[1]))
			fmt.Printf("[fileops] Client ACK 'K' received locally for %q idx=%d (usually handled by client CLI)\n", filename, blockIdx)
			// track min index for RMW convenience
			fo.cli_set_minidx(filename, blockIdx)
			// TODO Pass back to CLI
		}

		default:
			fmt.Printf("[fileops] unknown opcode %q\n", string(in.opcode))
		}
	}
}

