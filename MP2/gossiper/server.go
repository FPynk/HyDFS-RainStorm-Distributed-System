package main

// BEGIN HARDCODED PARAMETERS ========================================================================================================================================================================================================

import (
	"bufio"
	"encoding/json"
	"fmt"
	"maps"
	"math/rand"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// request UPDATEs from a random node every CONFIG_UPDATE_INTVL_MS ms
const CONFIG_UPDATE_INTVL_MS = 100

// request is considered timed out after CONFIG_MSG_RETX_MS ms
const CONFIG_MSG_RETX_MS = 500

// janitor does a sweep every CONFIG_JANITOR_TICK_MS ms
const CONFIG_JANITOR_TICK_MS = 1

// a node is considered to be failed (or suspected, if suspicion is enabled) after CONFIG_T_FAIL_MS since it was last heard from
const CONFIG_T_FAIL_MS = 2000

// a suspected node is given CONFIG_T_SUS_MS ms to show signs of life
const CONFIG_T_SUS_MS = 1000

// a dead node is removed from our membership list after CONFIG_T_CLEANUP_MS ms
const CONFIG_T_CLEANUP_MS = 1000

// this percentage of packets will be dropped
const CONFIG_INBOUND_DROP_RATE = 0

// list of remote workers
// hardcoded? yes... good enough? also yes
// note: dgrep runs on 8888, this service runs on 8889
var contacts = []string{
	"fa25-cs425-8801.cs.illinois.edu:8889",
	"fa25-cs425-8802.cs.illinois.edu:8889",
	"fa25-cs425-8803.cs.illinois.edu:8889",
	"fa25-cs425-8804.cs.illinois.edu:8889",
	"fa25-cs425-8805.cs.illinois.edu:8889",
	"fa25-cs425-8806.cs.illinois.edu:8889",
	"fa25-cs425-8807.cs.illinois.edu:8889",
	"fa25-cs425-8808.cs.illinois.edu:8889",
	"fa25-cs425-8809.cs.illinois.edu:8889",
	"fa25-cs425-8810.cs.illinois.edu:8889",
}
var udp_contacts = []net.UDPAddr{}

// introducer server to contact to JOIN the network
var introducer_addr = "fa25-cs425-8801.cs.illinois.edu:8889"
var introducer_udp_addr net.UDPAddr

// our own IP address, and whether or not we are the introducer
var self_udp_addr = net.UDPAddr{}
var self_is_introducer bool

// byte-long codewords
type InternodeOpcode byte
const (
	INOC_JOIN     	InternodeOpcode = 0x00
	INOC_GREETINGS	InternodeOpcode = 0x01
	INOC_LEAVE    	InternodeOpcode = 0x02
	INOC_GOODBYE  	InternodeOpcode = 0x03
	INOC_UPDATE   	InternodeOpcode = 0xFF
	INOC_NEWLIST  	InternodeOpcode = 0xFE
	INOC_UPDATEREQ	InternodeOpcode = 0xEF
	INOC_NEWLISTREQ	InternodeOpcode = 0xEE
)

func (self InternodeOpcode) String() string {
	switch self {
	case INOC_JOIN: return "INOC_JOIN"
	case INOC_GREETINGS: return "INOC_GREETINGS"
	case INOC_LEAVE: return "INOC_LEAVE"
	case INOC_GOODBYE: return "INOC_GOODBYE"
	case INOC_UPDATE: return "INOC_UPDATE"
	case INOC_NEWLIST: return "INOC_NEWLIST"
	case INOC_UPDATEREQ: return "INOC_UPDATEREQ"
	case INOC_NEWLISTREQ: return "INOC_NEWLISTREQ"
	}
	return "INOC_WTF"
}

// type of failure detection to use
type Protocol struct {
	SWIM bool
	suspicion bool
}
func (self Protocol) String() string {
	switch self {
	case Protocol{SWIM: false, suspicion: true}:
		return "gossip WITH suspicion"
	case Protocol{SWIM: false, suspicion: false}:
		return "gossip WITHOUT suspicion"
	case Protocol{SWIM: true, suspicion: true}:
		return "ping WITH suspicion"
	case Protocol{SWIM: true, suspicion: false}:
		return "ping WITHOUT suspicion"
	default:
		return "how tf did you get here?"
	}
}

// this node's global membership values
var gStore *MembershipStore
var selfID string

// indicates if we are connected to the network (and by extension, open for gossip)
var network_connected = false

// indicates the current protocol in use
var curr_protocol = Protocol{ SWIM: true, suspicion: false }

// tracks connection duration and number of bytes sent over the network, for metrics purposes
var network_connected_time = time.Time{}
var network_bytes_sent = 0

// END HARDCODED PARAMETERS ========================================================================================================================================================================================================










// BEGIN UTILITY FUNCTIONS ========================================================================================================================================================================================================

// returns a random sequence of objects selected from source_elems
// while guaranteeing that the number of elements between visits of the same element do not exceed 2 * len(source_elems)
// parameters:
//   - curr_queue: the buffer for the randomised sequence
//   - source_elems: the source elements to draw from
//
// warnings:
//   - mutates curr_queue
func infinite_shuffler(curr_queue *[]net.UDPAddr, source_elems []net.UDPAddr) net.UDPAddr {

	// refill the current queue with a shuffled copy of source_elems
	// source_elems is passed by value so we don't have to worry about breaking it here when we shuffle it in place
	if len(*curr_queue) == 0 {
		for i := range source_elems {
			j := rand.Intn(i + 1)
			source_elems[i], source_elems[j] = source_elems[j], source_elems[i]
		}
		*curr_queue = source_elems
	}

	// pop and return the first item in curr_queue
	choice := (*curr_queue)[0]
	*curr_queue = (*curr_queue)[1:]
	return choice
}

// END UTILITY FUNCTIONS ========================================================================================================================================================================================================










// BEGIN MEMBERSHIPSTORE FUNCTIONS ========================================================================================================================================================================================================

// represents the state of a single member
type MemberState uint8
const (
	MS_ALIVE MemberState = iota // start from 0
	MS_SUS
	MS_LEFT
	MS_DEAD
)
func (s MemberState) String() string {
	switch s {
	case MS_ALIVE:	return "ALIVE"
	case MS_SUS:	return "SUS"
	case MS_LEFT: 	return "LEFT"
	case MS_DEAD:	return "DEAD"
	default:	  	return "UNKNOWN"
	}
}

// Higher rank = stronger claim at the same incarnation.
func stateRank(s MemberState) int {
	switch s {
	case MS_ALIVE:
		return 0
	case MS_SUS:
		return 1
	case MS_DEAD:
		return 2
	case MS_LEFT:
		return 3
	default:
		return -1
	}
}

// represents a single entry in the membership list
type MemberEntry struct {

	// the ID of the node, given as (vmID)#(local ms since epoch)
	NodeID string

	// the incarnation number of the node
	Incarnation int

	// the state of this node
	State MemberState

	// the local timestamp at which this node was last heard from
	LastHeard time.Time
}

// the actual membership list
type MembershipStore struct {
	
	// read write mutex to prevent race conditions incurred by multiple access
	// mutex must be obtained before modifying the table
	lock sync.RWMutex

	// lookup table of format { nodeID : MemberEntry }
	entries map[string]MemberEntry

	// the ID of the node that this membership list belongs to
	ownerID string
}

// initialises a new membership list registering ourselves as alive and well
func NewMembershipStore(ownerID string) *MembershipStore {

	// initialise
	store := &MembershipStore{
		entries: make(map[string]MemberEntry),
		ownerID: ownerID,
	}

	// add an entry for ourselves as being alive and well
	store.entries[ownerID] = MemberEntry{
		NodeID: ownerID,
		Incarnation: 0,
		State: MS_ALIVE,
		LastHeard: time.Now(),
	}

	return store
}

// log membership changes in a grep-friendly line 
func (store *MembershipStore) logChange(old MemberEntry, new MemberEntry, reason string) {
	// only log if there is a real change (old.NodeID empty means new insert)
	if old.NodeID == "" || old.State != new.State || old.Incarnation != new.Incarnation {
		vmTag := store.ownerID
		fmt.Printf("[info] [TS=%s VM=%s] MEMBERSHIP CHANGE node=%s from=%s to=%s inc=%d reason=%s\n",
			time.Now().Format(time.RFC3339Nano),
			vmTag,
			new.NodeID,
			old.State.String(),
			new.State.String(),
			new.Incarnation,
			reason,
		)
	}
}

// String for quick CLI printing
// does not print last heard
func (store *MembershipStore) String() string {
	store.lock.RLock()
	defer store.lock.RUnlock()

	sb := strings.Builder{}
	for _, entry := range store.entries {
		fmt.Fprintf(&sb, "%s %s incarnation=%d\n", entry.NodeID, entry.State.String(), entry.Incarnation)
	}
	return sb.String()
}

// Accepts the key (NodeID) you are looking for 
// Returns a MemberEntry, boolean of if it exists
func (store *MembershipStore) Get(node string) (MemberEntry, bool) {
	store.lock.RLock()
	defer store.lock.RUnlock()
	e, ok := store.entries[node]
	return e, ok
}

// return true if state of node changed besides time, false otherwise
func (store *MembershipStore) EnsureAlive(node string, inc int, last_heard time.Time) bool {
	// Mutex lock
	store.lock.Lock()
	defer store.lock.Unlock()
	// MemberEntry, bool -> key exists or not
	cur, ok := store.entries[node]

	// take the later of the existing and new last_heards
	if last_heard.Before(store.entries[node].LastHeard) { last_heard = store.entries[node].LastHeard }

	// if new entry, higher incarnation or same incarnation but we thought it left
	if !ok || inc > cur.Incarnation {
		old := cur
		cur = MemberEntry{
			NodeID: node,
			Incarnation: inc,
			State: MS_ALIVE,
			LastHeard: last_heard,
		}
		store.entries[node] = cur
		store.logChange(old, cur, "ensure-alive")
		return true
	}

	// Equal/lower incarnation: only treat as heartbeat if our local view is ALIVE and the incoming isn't older than our record.
	if inc >= cur.Incarnation && cur.State == MS_ALIVE {
		cur.LastHeard = last_heard
		store.entries[node] = cur
	}
	
	return false
}

// SetState sets a node to the given state if newer or different
// Incarnation wins; on same Incarnation LEFT dominates ALIVE
// reason is for logging
// true if records changed, false if no
func (store *MembershipStore) SetState(node string, state MemberState, inc int, last_heard time.Time, reason string) bool {
	// mutex lock
	store.lock.Lock()
	defer store.lock.Unlock()
	// now := time.Now()
	cur, ok := store.entries[node]
	
	// If entry is new OR incoming incarnation is higher -> immediate overwrite
	if !ok || inc > cur.Incarnation {
		old := cur
		cur = MemberEntry{
			NodeID: node,
			Incarnation: inc, 
			State: state, 
			LastHeard: last_heard,
		}
		store.entries[node] = cur
		store.logChange(old, cur, reason)
		return true
	}

	if last_heard.Before(cur.LastHeard) { last_heard = cur.LastHeard }

	// Equal incarnation -> apply precedence/ priority see stateRank function
	if inc == cur.Incarnation {
		old := cur
		if stateRank(state) > stateRank(cur.State) {
			// Incoming is stronger priority -> upgrade state at equal inc.
			cur.State = state
			cur.LastHeard = last_heard
			store.entries[node] = cur
			store.logChange(old, cur, reason)
			return true
		}
		// incoming is weaker or equal strength.
		// Heartbeat behavior: refresh LastHeard for ALIVE but don't change state
		if state == MS_ALIVE {
			cur.LastHeard = last_heard
			store.entries[node] = cur
		}
	}
	return false
}

// SelfRefute bumps our own incarnation if a remote claims we're not ALIVE
// and their claim's incarnation >= ours. We remain ALIVE.
func (store *MembershipStore) SelfRefute(remoteInc int, remoteState MemberState, reason string) bool {
	store.lock.Lock()
	defer store.lock.Unlock()

	cur, ok := store.entries[store.ownerID]
	if !ok {
		// this really shouldn't fucking happen but be defensive.
		cur = MemberEntry{
			NodeID:      store.ownerID,
			Incarnation: 0,
			State:       MS_ALIVE,
			LastHeard:   time.Now(),
		}
	}

	// Only refute if we believe we're ALIVE and someone reports otherwise
	// at an equal or higher incarnation.
	if cur.State == MS_ALIVE && remoteState != MS_ALIVE && remoteInc >= cur.Incarnation {
		old := cur
		// Make our incarnation strictly greater than both views.
		next := remoteInc + 1
		if cur.Incarnation + 1 > next {
			next = cur.Incarnation + 1
		}
		cur.Incarnation = next
		cur.LastHeard = time.Now() // heartbeat
		// remain ALIVE
		store.entries[store.ownerID] = cur
		store.logChange(old, cur, reason)
		return true
	}
	return false
}


// Snapshot returns copy of entries for outbound messages or CLI
// output: List of MemberEntry structs
func (store *MembershipStore) Snapshot() []MemberEntry {
	// Read mutex lock
	store.lock.RLock()
	defer store.lock.RUnlock()

	out := make([]MemberEntry, 0, len(store.entries))
	for _, entry := range store.entries {
		out = append(out, entry)
	}
	return out
}

// Merge merges the list of MemberEntries from GREETINGS/NEWLIST
// reason is for logging
// returns changed (true/ false) appliedCount (int for number of changes made)
func (store *MembershipStore) Merge(input []MemberEntry, reason string) (bool, int) {
	changed := false
	applied := 0

	for _, entry := range input {
		// Never accept non-ALIVE about ourselves; refute by bumping inc.
		if entry.NodeID == store.ownerID {
			if entry.State != MS_ALIVE {
				if store.SelfRefute(entry.Incarnation, entry.State, reason+"-self-refute") {
					changed, applied = true, applied+1
				}
			}
			// Ignore their record about us otherwise (we own our incarnation).
			continue
		}
		
		if entry.State == MS_ALIVE {
			// try to edit to alive
			if store.EnsureAlive(entry.NodeID, entry.Incarnation, entry.LastHeard) {
				changed, applied = true, applied + 1
			}
		} else {
			// every other state
			if store.SetState(entry.NodeID, entry.State, entry.Incarnation, entry.LastHeard, reason) {
				changed, applied = true, applied + 1
			}
		}
	}
	return changed, applied
}

func (store *MembershipStore) GetFrozenEntries() []MemberEntry {
	store.lock.RLock()
	defer store.lock.RUnlock()
	return slices.Collect(maps.Values(store.entries))
}

// sets the last heard time for the node_id in our membership list to the current time
func (store *MembershipStore) Touch(node_id string) {
	store.lock.Lock()
	defer store.lock.Unlock()
	entry, ok := store.entries[node_id]
	if !ok {
		store.entries[node_id] = MemberEntry{
			NodeID: node_id,
			Incarnation: 0,
			State: MS_ALIVE,
			LastHeard: time.Now(),
		}
	} else {
		entry.LastHeard = time.Now()
		store.entries[node_id] = entry
	}
}

// END MEMBERSHIPSTORE FUNCTIONS ========================================================================================================================================================================================================










// BEGIN PAYLOAD FUNCTIONS ========================================================================================================================================================================================================

type Packet struct {

	// [required] the opcode for this payload
	Opcode InternodeOpcode

	// [required] the ID of the sender
	SenderID string

	// [optional] membership list entries
	Entries []MemberEntry

	// [optional] used in UPDATEREQ and NEWLISTREQ for forwarding purposes
	TargetID string
	Target net.UDPAddr
	DstID string
	Dst net.UDPAddr

	// [unserialised] a return IP:port address; not serialised and for internal use only
	return_addr net.UDPAddr
}

// encodes payload into json
// optional args should be set to `nil` to indicate that there is nothing to be sent
func encode_payload(opcode InternodeOpcode, SenderID string, entries []MemberEntry, targetID string, target net.UDPAddr, dstID string, dst net.UDPAddr) ([]byte, error) {

	// compile the payload
	pl := Packet{
		Opcode: opcode,
		SenderID: SenderID,
		Entries: entries,
		TargetID: targetID,
		Target: target,
		DstID: dstID,
		Dst: dst,
	}

	// serialise and return
	return json.Marshal(pl)
}

// decodes json into payload
func decode_payload(data []byte, return_addr net.UDPAddr) (Packet, error) {

	// unserialise the payload
	pl := Packet{}
	err := json.Unmarshal(data, &pl)
	if err != nil { return pl, err }
	pl.return_addr = return_addr
	return pl, err
}

// END PAYLOAD FUNCTIONS ========================================================================================================================================================================================================










// BEGIN INBOUND HANDLER ========================================================================================================================================================================================================

// set of channels used for communication between the inbound handler and the response handler in the main loop
type Demux struct {
	Greetings	chan Packet
	Goodbye  	chan Packet
	Join 	 	chan Packet
	Leave 	 	chan Packet
	Update   	chan Packet
	Newlist  	chan Packet
	UpdateReq	chan Packet
	NewlistReq 	chan Packet
	Unknown   	chan Packet
}

// Start ONLY one reader on the UDP socket
// parses leading opcode byte and pushes Packet into the right Channel
// Channels are buffered and sends are non-blocking, reader never stalls
func startReceiver(conn *net.UDPConn) *Demux {
	d := &Demux{	
		Greetings: 	make(chan Packet, 128),
		Goodbye:   	make(chan Packet, 128),
		Join: 	   	make(chan Packet, 128),
		Leave: 	   	make(chan Packet, 128),
		Update: 	make(chan Packet, 128),
		Newlist:   	make(chan Packet, 128),
		UpdateReq: 	make(chan Packet, 128),
		NewlistReq:	make(chan Packet, 128),
		Unknown:   	make(chan Packet, 128),
	}

	// run async and continuously send packets received into appropriate channels
	go func() {
		for {

			// read from socket
			buf := make([]byte, 64*1024)
			n, addr, err :=  conn.ReadFromUDP(buf)
			
			// error about anything that isn't a timeout
			if err != nil {
				if ne, ok := err.(net.Error); ok && ne.Timeout() {
					fmt.Printf("[error] Encountered UDP error during receive: %v\n", err)
				}
				continue
			}

			// nothing to read
			if n == 0 {
				continue
			}

			// reconstruct original packet
			b := buf[:n]
			pkt, err := decode_payload(b, *addr)
			if err != nil { fmt.Printf("[error] Encountered error decoding payload sent by %s: %v\n", addr.String(), err) }

			// if we aren't online yet, don't reply to anything
			// with only two exceptions: (GREETINGS) and (introducer responding to JOINs)
			if !(network_connected || (pkt.Opcode == INOC_GREETINGS) || (self_is_introducer && pkt.Opcode == INOC_JOIN)) { continue }

			// fmt.Printf("[info] [receiver] Received packet with opcode %s from %s at %s\n", pkt.Opcode.String(), pkt.SenderID, pkt.return_addr.String())

			// for simulating random dropping of packets
			if rand.Intn(100) < CONFIG_INBOUND_DROP_RATE {
				fmt.Printf("[info] Simulated dropped packet")
				continue
			}

			// non blocking send
			// try to send to channel, if doesn't work just continue
			switch pkt.Opcode {
			case INOC_JOIN:
				select { case d.Join <- pkt: default: }
			case INOC_GREETINGS: 
				select { case d.Greetings <- pkt: default: }
			case INOC_LEAVE:
				select { case d.Leave <- pkt: default: }
			case INOC_GOODBYE:
				select { case d.Goodbye <- pkt: default: }
			case INOC_UPDATE:
				select { case d.Update <- pkt: default: }
			case INOC_NEWLIST:
				select { case d.Newlist <- pkt: default: }
			case INOC_UPDATEREQ:
				select { case d.UpdateReq <- pkt: default: }
			case INOC_NEWLISTREQ:
				select { case d.NewlistReq <- pkt: default: }
			default:
				select { case d.Unknown <- pkt: default: }
			}
		}
	}()

	return d
}

// responds to JOIN/LEAVE/UPDATE requests made to this node
func request_responder(udp_sock *net.UDPConn, recv_queue *Demux) {
	for {

		select {
		case pkt := <-recv_queue.Join:
			
			// merge with own membership list to add new member
			fmt.Printf("[info] Received JOIN from %s\n", pkt.SenderID)
			if changed, n := gStore.Merge(pkt.Entries, "just-joined"); changed {
				fmt.Printf("[info] Merged %d entries\n", n)
			}
			gStore.Touch(pkt.SenderID)

			// respond with GREETINGS and our current membership list
			fmt.Printf("[info] Sending membership list via GREETINGS to %s at %s\n", pkt.SenderID, &pkt.return_addr)
			response, err := encode_payload(INOC_GREETINGS, selfID, gStore.GetFrozenEntries(), "", net.UDPAddr{}, "", net.UDPAddr{})
			if err != nil { fmt.Printf("[error] Encountered error while encoding GREETINGS: %v\n", err) }
			udp_sock.WriteMsgUDP(response, nil, &pkt.return_addr)
			network_bytes_sent += len(response)

		case pkt := <-recv_queue.Leave:
			
			// update our membership list entry for this node as MS_LEFT
			fmt.Printf("[info] Received LEAVE from %s\n", pkt.SenderID)
			sender_inc := 0
			for _, entry := range pkt.Entries {
				if entry.NodeID == pkt.SenderID {
					sender_inc = entry.Incarnation
					break
				}
			}
			gStore.SetState(pkt.SenderID, MS_LEFT, sender_inc, time.Now(), "left")

			// fare thee well
			fmt.Printf("[info] Sending GOODBYE to %s at %s\n", pkt.SenderID, &pkt.return_addr)
			response, err := encode_payload(INOC_GOODBYE, selfID, []MemberEntry{}, "", net.UDPAddr{}, "", net.UDPAddr{})
			if err != nil { fmt.Printf("[error] Encountered error while encoding GOODBYE: %v\n", err) }
			udp_sock.WriteMsgUDP(response, nil, &pkt.return_addr)
			network_bytes_sent += len(response)

		case pkt := <-recv_queue.Update:

			// received UPDATE, send back our current membership list
			// fmt.Printf("[info] Received UPDATE request from %s\n", pkt.SenderID)
			gStore.Touch(pkt.SenderID)
			// fmt.Printf("[info] Sending NEWLIST to %s at %s\n", pkt.SenderID, pkt.return_addr.String())
			response, err := encode_payload(INOC_NEWLIST, selfID, gStore.GetFrozenEntries(), "", net.UDPAddr{}, "", net.UDPAddr{})
			if err != nil { fmt.Printf("[error] Encountered error while encoding NEWLIST: %v\n", err) }
			udp_sock.WriteMsgUDP(response, nil, &pkt.return_addr)
			network_bytes_sent += len(response)

		case pkt := <-recv_queue.UpdateReq:
			
			// received UPDATEREQ(target, dst)
			// determine if we are the intended target of this UPDATEREQ
			if pkt.Target.String() == self_udp_addr.String() {

				// handle it like a regular UPDATE request and send our membership list back
				// fmt.Printf("[info] Received UPDATEREQ request from %s as target\n", pkt.SenderID)
				// fmt.Printf("[info] Sending NEWLISTREQ(%s) to %s at %s via %s\n", pkt.Dst.String(), pkt.SenderID, pkt.Dst.String(), pkt.return_addr.String())
				gStore.Touch(pkt.SenderID)
				gStore.Touch(pkt.DstID)
				
				response, err := encode_payload(INOC_NEWLISTREQ, selfID, gStore.GetFrozenEntries(), "", net.UDPAddr{}, pkt.DstID, pkt.Dst)
				if err != nil { fmt.Printf("[error] Encountered error while encoding NEWLIST: %v\n", err) }
				udp_sock.WriteMsgUDP(response, nil, &pkt.return_addr)
				network_bytes_sent += len(response)

			} else {

				// not the intended target of this UPDATEREQ, just forward it along
				// fmt.Printf("[info] Received UPDATEREQ(%s, %s) request from %s, forwarding to target %s\n", pkt.Target.String(), pkt.Dst.String(), pkt.SenderID, pkt.Target.String())
				gStore.Touch(pkt.SenderID)

				response, err := encode_payload(pkt.Opcode, selfID, pkt.Entries, pkt.TargetID, pkt.Target, pkt.DstID, pkt.Dst)
				if err != nil { fmt.Printf("[error] Encountered error while encoding UPDATEREQ: %v\n", err) }
				udp_sock.WriteMsgUDP(response, nil, &pkt.Target)
				network_bytes_sent += len(response)
			}


		case pkt := <-recv_queue.NewlistReq:

			// received NEWLISTREQ(dst)
			// determine if we are the intended target of this NEWLISTREQ
			if pkt.Target.String() == self_udp_addr.String() {

				// unwrap it into a regular NEWLIST and pass it down the channel to the NEWLIST processor in main()
				// fmt.Printf("[info] Received NEWLISTREQ request from %s as target\n", pkt.SenderID)
				gStore.Touch(pkt.SenderID)
				gStore.Touch(pkt.DstID)

				pkt.Opcode = INOC_NEWLIST
				recv_queue.Newlist <- pkt

			} else {

				// not the intended target of this NEWLISTREQ, just forward it along
				// fmt.Printf("[info] Received NEWLISTREQ(%s) request from %s, forwarding to target %s\n", pkt.Dst.String(), pkt.return_addr.String(), pkt.Dst.String())
				gStore.Touch(pkt.SenderID)

				response, err := encode_payload(pkt.Opcode, selfID, pkt.Entries, pkt.TargetID, pkt.Target, pkt.DstID, pkt.Dst)
				if err != nil { fmt.Printf("[error] Encountered error while encoding NEWLISTREQ: %v\n", err) }
				udp_sock.WriteMsgUDP(response, nil, &pkt.Target)
				network_bytes_sent += len(response)
			}
		}
	}
}

// END INBOUND HANDLER ========================================================================================================================================================================================================











// BEGIN CORE FUNCTIONS ========================================================================================================================================================================================================

// connects the current node to the network by telling the node specified by notify_join
// pushes a result to the provided channel
func network_join(notify_join net.UDPAddr, join_completed chan bool, udp_sock *net.UDPConn, recv_queue *Demux) {

	// make sure we have the correct state
	gStore.lock.Lock()
	self_entry := gStore.entries[selfID]
	self_entry.Incarnation += 1
	self_entry.State = MS_ALIVE
	self_entry.LastHeard = time.Now()
	gStore.entries[selfID] = self_entry
	gStore.lock.Unlock()
	
	// dispatch a JOIN until we receive a GREETINGS
	for {

		// pick a random contact to send a JOIN message to
		fmt.Printf("[info] Sending JOIN to %s\n", notify_join.String())
		response, err := encode_payload(INOC_JOIN, selfID, []MemberEntry{}, "", net.UDPAddr{}, "", net.UDPAddr{})
		if err != nil { fmt.Println("[error] Encountered error while encoding JOIN: %v\n", err) }
		udp_sock.WriteMsgUDP(response, nil, &notify_join)
		network_bytes_sent += len(response)

		// wait for GREETINGS, retransmitting if no response received within CONFIG_JOIN_RETX_INTVL_MS
		select {
		case pkt := <-recv_queue.Greetings:

			// blow the door down
			fmt.Printf("[info] Received GREETINGS from %s\n", pkt.SenderID)
			if changed, n := gStore.Merge(pkt.Entries, "greetings"); changed {
				fmt.Printf("[info] merged %d entries from GREETINGS\n", n)
			}

			_ = udp_sock.SetReadDeadline(time.Time{})
			network_connected = true
			network_connected_time = time.Now()
			join_completed <- true
			return

		case <- time.After(time.Duration(CONFIG_MSG_RETX_MS) * time.Millisecond):

			// huff and puff again
			fmt.Printf("[warn] Timed out waiting for response to JOIN\n")
		}
	}
}

// disconnects the current node from the network gracefully by telling the node specified by notify_leave
// pushes a result to the provided channel
func network_leave(notify_leave net.UDPAddr, leave_completed chan bool, udp_sock *net.UDPConn, recv_queue *Demux) {
	
	// dispatch a LEAVE forever until we receive a GOODBYE
	for {

		// update SELF as LEFT in local snapshot and send
		me, _ := gStore.Get(gStore.ownerID)
		gStore.SetState(gStore.ownerID, MS_LEFT, me.Incarnation, time.Now(), "local-leave")

		// pick a random contact to send a LEAVE message to
		fmt.Printf("[info] Sending LEAVE to %s\n", notify_leave.String())
		response, err := encode_payload(INOC_LEAVE, selfID, gStore.GetFrozenEntries(), "", net.UDPAddr{}, "", net.UDPAddr{})
		if err != nil { fmt.Println("[error] Encountered error while encoding LEAVE: %v\n", err) }
		udp_sock.WriteMsgUDP(response, nil, &notify_leave)
		network_bytes_sent += len(response)

		// wait for GOODBYE, retransmitting if no response received within CONFIG_JOIN_RETX_INTVL_MS
		select{
		case pkt := <-recv_queue.Goodbye:

			// somebody knows we GTFOing
			fmt.Printf("[info] Received GOODBYE from %s\n", pkt.SenderID)
			_ = udp_sock.SetReadDeadline(time.Time{})
			leave_completed <- true
			network_connected = false
			return // I SEE THE LIGHT

		case <- time.After(time.Duration(CONFIG_MSG_RETX_MS) * time.Millisecond):

			// try to commit suicide again
			fmt.Printf("[warn] Timed out waiting for response to LEAVE\n")
		}
	}
}

// provides a command line interface to control the behaviour of the node
// supported commands:
// - list_mem									print the current membership list
// - list_self									print the ID of the current node
// - join										join the network (it is ok for this command to be implicitly executed when the process starts, or you could implement the command explicitly)
// - leave										cleanly leave the network
// - display_suspects							list all the nodes that are currently marked as suspicious
// - switch (gossip|ping) (suspect|nosuspect)	this takes two parameters—it switches the current mechanism to gossip/ping (whichever is first parameter), and without or without suspicion (second parameter)
// - display_protocol							outputs [(gossip|ping), (suspect, nosuspect)] indicating the current protocol
func cli(contact_queue *[]net.UDPAddr, udp_sock *net.UDPConn, recv_queue *Demux) {

	// connect to stdin and read endlessly
	for {
		stdin := bufio.NewScanner(os.Stdin)
		for stdin.Scan() {

			// read from stdin
			full_command := strings.SplitN(stdin.Text(), " ", 2)
			command := full_command[0]
			args := ""
			if len(full_command) == 2 {
				args = full_command[1]
			}

			// invoke the appropriate handler for this
			switch command {
			case "list_mem":

				// print the current membership list
				fmt.Printf("\n===== MEMBERSHIP LIST =====\n%s\n\n", gStore.String())

			case "list_self":

				// print our own node ID
				fmt.Printf("\n===== SELF ID =====\n%s\n\n", selfID)

			case "join":

				// join the network, if permissible
				if !network_connected {
					join_completed := make(chan bool, 1)
					go network_join(introducer_udp_addr, join_completed, udp_sock, recv_queue)
					<-join_completed
				} else {
					fmt.Printf("[error] Already connected to network, cannot JOIN\n")
				}

			case "leave":

				// leave the network, if permissible
				if network_connected {
					leave_completed := make(chan bool, 1)
					go network_leave(introducer_udp_addr, leave_completed, udp_sock, recv_queue)
					<-leave_completed
				} else {
					fmt.Printf("[error] Not connected to network, cannot LEAVE\n")
				}

			case "display_suspects":

				// compile a string list of node IDs marked as suspicious
				suspicious_nodes := ""
				entries := gStore.GetFrozenEntries()
				for _, entry := range entries {
					if entry.State == MS_SUS {
						suspicious_nodes += entry.NodeID + "\n"
					}
				}

				// print accordingly
				if len(suspicious_nodes) != 0 {
					fmt.Printf("\n===== SUSPICIOUS NODES =====\n%s\n\n", suspicious_nodes)
				} else {
					fmt.Printf("[info] No suspicious nodes in registry\n")
				}

			case "switch":

				// change the protocol to the requested variant
				// does Go like lambdas? hmmm
				curr_protocol = func() Protocol {
					switch args {
					case "gossip nosuspect": return Protocol{SWIM: false, suspicion: false}
					case "gossip suspect": return Protocol{SWIM: false, suspicion: true}
					case "ping nosuspect": return Protocol{SWIM: true, suspicion: false}
					case "ping suspect": return Protocol{SWIM: true, suspicion: true}
					default:
						fmt.Printf("[warn] Invalid protocol requested: %s\n", args)
						return curr_protocol
					}
				}()
				fmt.Printf("[info] Protocol set to %s\n", curr_protocol.String())
				
			case "display_protocol":

				// return the current protocol
				fmt.Printf("\n===== CURRENT PROTOCOL =====\n%s\n\n", curr_protocol.String())

			case "bw":

				// return the background bandwidth rate
				fmt.Printf("\n===== BACKGROUND BANDWIDTH =====\n%.3f bytes / sec\n\n", float64(network_bytes_sent) / time.Since(network_connected_time).Seconds())
			
			default:

				// user did a stupid
				fmt.Printf("[error] Invalid command\n")
			}
		}
	}
}

// peruses the membership list and assigns statuses based on time elapsed since last heard
func janitor() {
	for {

		// time that we started this sweep
		sweep_start := time.Now()

		// acquire the mutex
		gStore.lock.Lock()

		// peruse the items in the membership list
		// must compile keys first since we are mutating the map in the loop
		node_ids := slices.Collect(maps.Keys(gStore.entries))
		for _, node_id := range node_ids {

			// update our own last heard timing
			if node_id == selfID {
				node_entry := gStore.entries[selfID]
				node_entry.LastHeard = time.Now()
				gStore.entries[selfID] = node_entry
				continue
			}

			// obtain the node entry and compute ms since last heard
			node_entry := gStore.entries[node_id]
			node_ms_since_lh := time.Since(node_entry.LastHeard).Milliseconds()

			// if the node left gracefully and CONFIG_T_CLEANUP_MS has elapsed, remove node from list
			if node_entry.State == MS_LEFT && node_ms_since_lh >= CONFIG_T_CLEANUP_MS {
				fmt.Printf("[info] [janitor] Deleting node %s (MS_LEFT)\n", node_id)
				delete(gStore.entries, node_id)
			}

			// handle timeouts according to whether current protocol is suspicion-enabled
			if curr_protocol.suspicion {

				// CONFIG_T_FAIL_MS + CONFIG_T_SUS_MS + CONFIG_T_CLEANUP_MS: remove node from list
				// CONFIG_T_FAIL_MS + CONFIG_T_SUS_MS: mark node as MS_DEAD
				// CONFIG_T_FAIL_MS: mark node as MS_SUS
				if node_ms_since_lh >= CONFIG_T_FAIL_MS + CONFIG_T_SUS_MS + CONFIG_T_CLEANUP_MS {
					fmt.Printf("[info] [janitor] [testDelete] Deleting node %s (Tfail+Tsus+Tcleanup) mslh=%d | currentTime=%d\n", node_id, node_ms_since_lh, time.Now().UnixMilli())
					delete(gStore.entries, node_id)
				} else if node_ms_since_lh >= CONFIG_T_FAIL_MS + CONFIG_T_SUS_MS {
					if node_entry.State == MS_DEAD { continue }
					fmt.Printf("[info] [janitor] [testDead] Marking node %s as MS_DEAD (Tfail+Tsus) mslh=%d | currentTime=%d\n", node_id, node_ms_since_lh, time.Now().UnixMilli())
					node_entry.State = MS_DEAD
					gStore.entries[node_id] = node_entry
				} else if node_ms_since_lh >= CONFIG_T_SUS_MS {
					if node_entry.State == MS_SUS { continue }
					fmt.Printf("[info] [janitor] [testSus] Marking node %s as MS_SUS (Tfail) mslh=%d | currentTime=%d\n", node_id, node_ms_since_lh, time.Now().UnixMilli())
					node_entry.State = MS_SUS
					gStore.entries[node_id] = node_entry
				}

			} else {

				// CONFIG_T_FAIL_MS + CONFIG_T_CLEANUP_MS: remove node from list
				// CONFIG_T_FAIL_MS: mark node as MS_SUS
				if node_ms_since_lh >= CONFIG_T_FAIL_MS + CONFIG_T_CLEANUP_MS {
					fmt.Printf("[info] [janitor] [testDelete] Deleting node %s (Tfail+Tcleanup) mslh=%d | currentTime=%d\n", node_id, node_ms_since_lh, time.Now().UnixMilli())
					delete(gStore.entries, node_id)
				} else if node_ms_since_lh >= CONFIG_T_FAIL_MS {
					if node_entry.State == MS_DEAD { continue }
					fmt.Printf("[info] [janitor] [testDead] Marking node %s as MS_DEAD (Tfail) mslh=%d | currentTime=%d\n", node_id, node_ms_since_lh, time.Now().UnixMilli())
					node_entry.State = MS_DEAD
					gStore.entries[node_id] = node_entry
				}
			}
		}

		// release the mutex
		gStore.lock.Unlock()

		// sleep for however long allows us to invoke a janitorial sweep every CONFIG_JANITOR_TICK_MS
		// note that if this sweep took longer than CONFIG_JANITOR_TICK_MS, then this does nothing, and we run the sweeps as quickly as we possibly can
		time.Sleep((time.Duration(CONFIG_JANITOR_TICK_MS) * time.Millisecond) - time.Since(sweep_start))
	}
}

func main() {
	
	// use our hostname to determine our VM ID (yes, this is an MP-specific hack; irl this would be determined somehow better perhaps through a configuration file of some sort)
	hostname, err := os.Hostname()
	if err != nil {
		fmt.Println("[error] Could not determine hostname")
		os.Exit(1)
	}

	// remove before flight, for testing on local machine only
	// hostname = "fa25-cs425-8806.cs.illinois.edu"

	// convert identfied hostname to node ID (hostname is guaranteed to be of format fa25-cs425-88xx.cs.illinois.edu)
	vmID, err := strconv.Atoi(hostname[13:15])
	if err != nil {
		fmt.Println("[error] Could not determine VM ID from hostname")
		os.Exit(2)
	}
	fmt.Printf("[info] VM ID determined to be %d\n", vmID)

	// assign node ID, generated from vmID-(ms since epoch)
	selfID = fmt.Sprintf("%d-%d", vmID, time.Now().UnixMilli())

	// initialise the global membership store for this node, which should also contain itself
	gStore = NewMembershipStore(selfID)

	// convert the contacts list to a list of UDPAddrs
	udp_contacts := make([](net.UDPAddr), len(contacts))
	for idx, contact := range contacts {
		udp_addr, _ := net.ResolveUDPAddr("udp", contact)
		udp_contacts[idx] = *udp_addr
	}
	udp_addr, _ := net.ResolveUDPAddr("udp", introducer_addr)
	introducer_udp_addr = *udp_addr

	// get self parameters
	self_udp_addr = udp_contacts[vmID - 1]
	self_is_introducer = (self_udp_addr.String() == introducer_udp_addr.String())
	
	// remove ourselves from the contacts list
	contacts = append(contacts[:(vmID-1)], contacts[vmID:]...)
	udp_contacts = append(udp_contacts[:(vmID-1)], udp_contacts[vmID:]...)
	contact_queue := [](net.UDPAddr){}

	// set up our own UDP socket and buffer
	udp_addr, _ = net.ResolveUDPAddr("udp", ":8889")
	udp_sock, err := net.ListenUDP("udp", udp_addr)
	udp_sock.SetReadBuffer(65536)
	if err != nil {
		fmt.Printf("[error] Could not bind to UDP socket with error: %s\n", err)
		os.Exit(3)
	}

	// output setup info
	fmt.Printf("[info] Node self-assigned ID %s on %s\n", selfID, self_udp_addr.String())

	// start the UDP receiver
	// recv_queue is a collection of channels for each of the types of messages we receive
	recv_queue := startReceiver(udp_sock)

	// start the UDP responder
	go request_responder(udp_sock, recv_queue)

	// spool up the command line processor
	go cli(&contact_queue, udp_sock, recv_queue)

	// employ the janitor
	go janitor()

	// run the main loop forever
	for {

		// if not connected to the network, do nothing
		if !network_connected {
			continue
		}

		// time this iteration
		update_start := time.Now()

		// run the appropriate policy
		switch curr_protocol.SWIM {
		case false:

			// PULL
			// - send UPDATE to random node X
			// - timeout if wait exceeds CONFIG_MSG_RETX_MS ms
			// - if X responds with NEWLIST and ML:
			//   - merge X's ML with our ML
			//   - update X's last heard time in our ML
			// - if X times out:
			//   - do nothing, the janitor will take care of it
			//   - this includes handling for suspicion
			go func() {

				// send UPDATE to random node X
				notify_update := infinite_shuffler(&contact_queue, udp_contacts)
				// fmt.Printf("[info] Requesting PULL UPDATE from %s\n", notify_update.String())
				request, err := encode_payload(INOC_UPDATE, selfID, []MemberEntry{}, "", net.UDPAddr{}, "", net.UDPAddr{})
				if err != nil { fmt.Println("[error] Encountered error while encoding UPDATE: %v\n", err) }
				udp_sock.WriteMsgUDP(request, nil, &notify_update)
				network_bytes_sent += len(request)

				// wait up to CONFIG_MSG_RETX_MS for the response
				select {
				case pkt := <-recv_queue.Newlist:

					// merge X's ML with our ML
					// fmt.Printf("[info] Received NEWLIST from %s\n", pkt.SenderID)
					gStore.Merge(pkt.Entries, "NEWLIST")
					// fmt.Printf("[info] Membership list updated with information from %s\n", pkt.SenderID)

				case <-time.After(time.Duration(CONFIG_MSG_RETX_MS) * time.Millisecond):
					// fmt.Printf("[warn] Timed out waiting for NEWLIST from %s\n", notify_update.String())
				}
			}()

		case true:

			// SWIM
			//
			// - send UPDATE to random node X
			// - if X responds with NEWLIST and ML:
			//   - merge X's ML with our ML
			//   - update X's last heard time in our ML
			// - if X times out:
			//   - send UPDATEREQ(X, us) to random node Y that is neither X nor ourselves
			//   - Y will forward UPDATEREQ(X, us) to X
			//   - Y will forward X's response to us
			//   - if X responds with NEWLISTREQ(us) and ML:
			//     - merge X's ML with our ML
			//     - update X's last heard time in our ML
			//   - if X times out:
			//     - do nothing, the janitor will take care of it
			go func() {

				// send UPDATE to random node X
				notify_update := infinite_shuffler(&contact_queue, udp_contacts)
				// fmt.Printf("[info] Requesting SWIM UPDATE from %s\n", notify_update.String())
				request, err := encode_payload(INOC_UPDATE, selfID, []MemberEntry{}, "", net.UDPAddr{}, "", net.UDPAddr{})
				if err != nil { fmt.Println("[error] Encountered error while encoding UPDATE: %v\n", err) }
				udp_sock.WriteMsgUDP(request, nil, &notify_update)
				network_bytes_sent += len(request)

				// wait up to CONFIG_MSG_RETX_MS for the response
				select {
				case pkt := <-recv_queue.Newlist:

					// conduct a merge
					// fmt.Printf("[info] Received NEWLIST from %s\n", pkt.SenderID)
					gStore.Merge(pkt.Entries, "NEWLIST")
					// fmt.Printf("[info] Membership list updated with information from %s\n", pkt.SenderID)

				case <-time.After(time.Duration(CONFIG_MSG_RETX_MS) * time.Millisecond):
					
					// send UPDATEREQ(X, us) to random node Y that is neither X nor ourselves
					notify_req := infinite_shuffler(&contact_queue, udp_contacts)
					for notify_req.String() == notify_update.String() { notify_req = infinite_shuffler(&contact_queue, udp_contacts) }
					// fmt.Printf("[info] Timed out waiting for NEWLIST from %s, sending UPDATEREQ(%s, %s) to %s\n", notify_update.String(), notify_update.String(), self_udp_addr.String(), notify_req.String())
					request, err := encode_payload(INOC_UPDATEREQ, selfID, []MemberEntry{}, "", notify_update, selfID, self_udp_addr)
					if err != nil { fmt.Printf("[error] Encountered error while encoding UPDATEREQ: %v\n", err) }
					udp_sock.WriteMsgUDP(request, nil, &notify_req)
					network_bytes_sent += len(request)

					// wait up to CONFIG_MSG_RETX_MS for the response
					select {
					case pkt := <-recv_queue.Newlist:

						// conduct a merge
						// fmt.Printf("[info] Received NEWLIST from %s sent via %s\n", pkt.Target.String(), pkt.SenderID)
						gStore.Merge(pkt.Entries, "NEWLIST")
						// fmt.Printf("[info] Membership list updated with information from %s\n", pkt.Target.String())

					case <-time.After(time.Duration(CONFIG_MSG_RETX_MS) * time.Millisecond):
						// fmt.Printf("[warn] Timed out waiting for NEWLISTREQ from %s\n", notify_update.String())
					}
				}
			}()
		}
		
		// sleep for however long allows us to send a request approximately every CONFIG_UPDATE_INTVL_MS before pulling again
		// note that if this cycle took longer than CONFIG_UPDATE_INTVL_MS, then this does nothing, and we run the cycles as quickly as we possibly can
		time.Sleep((time.Duration(CONFIG_UPDATE_INTVL_MS) * time.Millisecond) - time.Since(update_start))
	}
}
