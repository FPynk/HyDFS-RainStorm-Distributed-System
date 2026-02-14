package main

import (
	"fmt"
	"maps"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// membership list types
type MLEntry struct {

	// the ID of the node this entry corresponds to
	node_id		string

	// the position of the node on the ring
	ring_idx	int

	// the status of the node
	// true - alive, false - dead/left
	alive 		bool

	// the time in ms since epoch that this node was last heard from
	last_heard	int64
}

// Presence - gossip communication handler
type Presence struct {

	// whether or not to engage in gossip
	enabled 			bool

	// this node's network ID
	node_id				string

	// this node's position on the ring
	// derived by modulo-ing the SHA1 of NodeID by the number of spaces on the ring
	ring_idx			int

	// the membership list currently known
	member_list			map[string]MLEntry

	// a lock for the membership list
	ml_lock				sync.RWMutex

	// list of nodes we've marked as dead
	dead_set 			map[string]bool

	// last gossip time
	last_gossip 		int64
	
	// reference to fileops so that we can notify them when someone dies
	fileops 			*FileOps

	// the inbox that we accept instructions from PostOffice through
	Inbox 				chan Message

	// the post office's outbox, which accepts things to be sent
	OutboxPostOffice	chan<- Message
}

// initialises a Presence object
func presence_init(pres *Presence, node_id string) {

	// init fields
	pres.node_id = node_id
	pres.ring_idx = mod(SHA1([]byte(node_id)), RING_ADDR_BITS)
	pres.member_list = map[string]MLEntry{}
	pres.dead_set = map[string]bool{}
	pres.Inbox = make(chan Message, 256)
	fmt.Printf("[info] [presence] initialised\n")
}

func presence_change_ID(pres *Presence, new_id string) {
	pres.node_id = new_id
	pres.ring_idx = mod(SHA1([]byte(new_id)), RING_ADDR_BITS)
}

// converts a membership list into string form for printing
// serialisation uses \n to delimit entries, and \t to delimit fields
func presence_ml_string(ml map[string]MLEntry, lock *sync.RWMutex) string {
	if lock != nil {
		lock.RLock()
		defer lock.RUnlock()
	}
	str := ""
	for _, entry := range ml {
		str += fmt.Sprintf("%s\t%d\t%t\t%d\n", entry.node_id, entry.ring_idx, entry.alive, entry.last_heard)
	}
	return str
}

// serialises the membership list into a byte array such that it can be sent over the network
func presence_ml_serialise(ml map[string]MLEntry, lock *sync.RWMutex) []byte {
	return []byte(presence_ml_string(ml, lock))
}

// unserialises a membership list from a byte array
func presence_ml_unserialise(data []byte) map[string]MLEntry {
	arr := map[string]MLEntry{}
	entry := MLEntry{}
	for _, entry_line := range strings.Split(string(data), "\n") {
		fmt.Sscanf(entry_line, "%s\t%d\t%t\t%d", &entry.node_id, &entry.ring_idx, &entry.alive, &entry.last_heard)
		arr[entry.node_id] = entry
	}
	return arr
}

// janitor removes processes who we haven't heard from in a while from our membership list
func presence_janitor(pres *Presence) {
	for {

		// acquire membership list modification rights
		pres.ml_lock.Lock()

		// iterate through the node_ids
		update_start := time.Now()
		node_ids := slices.Collect(maps.Keys(pres.member_list))
		for _, node_id := range node_ids {

			// leave ourselves alone
			if node_id == pres.node_id { continue }

			// check timeouts
			entry := pres.member_list[node_id]
			if ((entry.last_heard + PRESENCE_DEAD_TIMEOUT) < time.Now().UnixMilli()) && entry.alive {

				// this node has timed out, mark it as dead
				entry.alive = false
				pres.member_list[node_id] = entry
				pres.dead_set[node_id] = true
				// fmt.Printf("[info] [presence] janitor marked as dead/left: %s\n", node_id)

			} else if (entry.last_heard + int64(1.5 * PRESENCE_DEAD_TIMEOUT)) < time.Now().UnixMilli() && !pres.member_list[entry.node_id].alive {
				
				// but first take a copy for fileops to know which files need to be rereplicated, only if we are past the warmup period
				if time.Since(init_time) > WARMUP_PERIOD {

					// take copy of pre purge
					pre_ml := map [string]MLEntry{}
					maps.Copy(pre_ml, pres.member_list)

					// this node has reached purge time, remove it from the ML
					delete(pres.member_list, node_id)
					fmt.Printf("[info] [presence] janitor removed: %s\n", node_id)

					// release lock temporarily to call rereplicator
					pres.ml_lock.Unlock()
					pres.fileops.someone_died(pre_ml)
					pres.ml_lock.Lock()
				}
				
			}
		}

		// release ML lock
		pres.ml_lock.Unlock()

		// ensure that we only run this about once every PRESENCE_GOSSIP_INTVL
		time.Sleep((time.Duration(PRESENCE_GOSSIP_INTVL) * time.Millisecond) - time.Since(update_start))
	}
}

// partake in gossip
func presence_chatterbox(pres *Presence) {
	for {
		// if enabled and sufficient time has elapsed since we last pushed out a membership list, send one out
		update_start := time.Now()
		if pres.enabled && (pres.last_gossip + PRESENCE_GOSSIP_INTVL) < time.Now().UnixMilli() {

			// pick someone random to send it to
			rand_dest := infinite_shuffler(&server_contact_queue, server_udps)

			// compose a message according to format
			// A (networkID) (membership list)	UDP		informs the target Node that we are still Alive and provides our membership list
			pres.OutboxPostOffice <- Message{
				udp_addr: rand_dest,
				recipient: 'P',
				opcode: 'A',
				components: [][]byte{[]byte(self_networkID), presence_ml_serialise(pres.member_list, &pres.ml_lock)},
			}
			
			// update last sent time
			pres.last_gossip = time.Now().UnixMilli()
			// fmt.Printf("[info] [presence] gossiped membership list to %s\n", rand_dest.String())
		}

		// ensure that we only run this about once every PRESENCE_GOSSIP_INTVL
		time.Sleep((time.Duration(PRESENCE_GOSSIP_INTVL) * time.Millisecond) - time.Since(update_start))
	}
}

// main Presence loop, processes Messages in Inbox and updates our membership list accordingly
func presence_loop(pres *Presence) {
	
	// employ the janitor and chatterbox
	go presence_janitor(pres)
	go presence_chatterbox(pres)

	for {

		// process messages in inbox as they come
		inbound := <- pres.Inbox
		go func() {

			// acquire membership list modification rights
			pres.ml_lock.Lock()
			defer pres.ml_lock.Unlock()
	
			// PRESENCE
			//   - A (networkID) (membership list)	UDP		informs the target Node that we are still Alive and provides our membership list
			//   - J (networkID)					UDP 	informs us that networkID is Joining the network
			//   - L (networkID)					UDP 	informs us that networkID is Leaving the network
			node_id := string(inbound.components[0])
			node_id_checksum := mod(SHA1([]byte(node_id)), RING_ADDR_BITS)
			switch inbound.opcode {
			case 'A':
				
				// update the last time we heard from this node in our membership list
				// or if we haven't heard from it before, add an entry
				if contains(pres.member_list, node_id) {

					// update their last heard time
					entry := pres.member_list[node_id]
					entry.last_heard = time.Now().UnixMilli()
					pres.member_list[node_id] = entry
					// fmt.Printf("[info] [presence] updated ML: heard from %s\n", node_id)

				} else if !pres.dead_set[node_id] {

					// add a new entry for the node sending
					pres.member_list[node_id] = MLEntry{
						node_id: node_id,
						ring_idx: node_id_checksum,
						alive: true,
						last_heard: time.Now().UnixMilli(),
					}
					// fmt.Printf("[info] [presence] updated ML: new entry for previously unknown sender %s\n", node_id)
				}

				// iterate through the received membership list and find new or dead/left nodes we don't know about
				for _, entry := range presence_ml_unserialise(inbound.components[1]) {
					
					// don't need to check ourselves or the sender
					if node_id == entry.node_id || pres.node_id == entry.node_id { continue }

					if !contains(pres.member_list, entry.node_id) && entry.alive && pres.dead_set[entry.node_id] {

						// new live node we don't know about (and not one we've removed, or a dead one), add an entry to our list
						pres.member_list[entry.node_id] = MLEntry{
							node_id: entry.node_id,
							ring_idx: mod(SHA1([]byte(entry.node_id)), RING_ADDR_BITS),
							alive: true,
							last_heard: time.Now().UnixMilli(),
						}
						// fmt.Printf("[info] [presence] updated ML: new entry for previously unknown %s\n", entry.node_id)

					} else if contains(pres.member_list, entry.node_id) && pres.member_list[entry.node_id].alive && !entry.alive {

						// a node we think is alive was marked as dead, update that in our list as well
						entry := pres.member_list[entry.node_id]
						entry.alive = false
						pres.member_list[entry.node_id] = entry
						// fmt.Printf("[info] [presence] updated ML: dead/left for %s sent by %s\n", entry.node_id, node_id)
					}
				}
	
			case 'J':
	
				// new node joined, add an entry for them
				pres.member_list[node_id] = MLEntry{
					node_id: node_id,
					ring_idx: node_id_checksum,
					alive: true,
					last_heard: time.Now().UnixMilli(),
				}
				// fmt.Printf("[info] [presence] updated ML: onboarded node %s\n", node_id)
				
			case 'L':
	
				// node left, mark their node as left
				if contains(pres.member_list, node_id) {
					entry := pres.member_list[node_id]
					entry.alive = false
					pres.member_list[node_id] = entry
					// fmt.Printf("[info] [presence] updated ML: offloaded node %s\n", node_id)
				}
			}
		}()
	}
}

// ========================== FileOps API calls ==========================
// Brief: Return the VMID of the current source (first successor) for filename
// Input: filename string. Output: int VMID (or 0 if none)
// Use: FileOps routes create/append to this VM; prints in ls/list_mem_ids
//
// if the ML provided is nil, then the current Presence instance's ML is used
// otherwise, the provided ML is used, permitting hypothetical calculations with a different ML
func (pres *Presence) ring_compute_file_vmID(filename string, ml *map [string]MLEntry) int {

	// search ring to vmID map for ID that is the closest higher than the computed checksum
	filename_checksum := mod(SHA1([]byte(filename)), RING_ADDR_BITS)
	ring_vmID_map := pres.ring_idx_to_vmID_map(ml)
	
	// want the ID that is closest to but higher than the checksum
	curr_min_ring := 1 << RING_ADDR_BITS
	curr_min_vmID := 0
	curr_min_min_ring := 1 << RING_ADDR_BITS
	curr_min_min_vmID := 0
	for ring, vmID := range ring_vmID_map {
		if ring >= filename_checksum && ring < curr_min_ring {
			curr_min_ring = ring
			curr_min_vmID = vmID
		}
		if ring < curr_min_min_ring {
			curr_min_min_ring = ring
			curr_min_min_vmID = vmID
		}
	}

	// handle the edge case where the hash is larger than the highest ring index
	if curr_min_vmID == 0 {
		return curr_min_min_vmID
	}
	return curr_min_vmID
}

// Brief: Tell if THIS node (self_vmID) is the source for filename
// Input: filename string. Output: bool
// Use: FileOps decides “handle locally” vs “forward to source” for M/A/R 
// (we will just assume replicas do not receive M A R requests and so we will ignore instead of forward)
func (pres *Presence) ring_curr_is_file_source(filename string) bool {
	return pres.ring_compute_file_vmID(filename, nil) == self_vmID
}

// Brief: Return the RF=3 replica window: [source, replica1, replica2] VMIDs
// Input: filename string. Output: []int (len<=3 if ring small)
// Use: FileOps replicates appends to the two peers; logs replicas for demo
// 
// if the ML provided is nil, then the current Presence instance's ML is used
// otherwise, the provided ML is used, permitting hypothetical calculations with a different ML
func (pres *Presence) ring_get_r3_window(filename string, ml *map [string]MLEntry) []int {
	
	// get ring index and sorted lists
	vmID := pres.ring_compute_file_vmID(filename, ml)
	_, vmID_sorted := pres.ring_sort_vmID_map(pres.ring_idx_to_vmID_map(ml))
	
	// figure out where on the sorted list we belong
	pos := 0
	for ; pos < len(vmID_sorted); pos += 1 {
		if vmID_sorted[pos] == vmID {
			break
		}
	}

	// are there even three nodes in the list?
	if len(vmID_sorted) == 1 {
		return []int{ vmID_sorted[pos] }
	} else if len(vmID_sorted) == 2 {
		return []int{ vmID_sorted[pos], vmID_sorted[(pos + 1) % len(vmID_sorted)] }
	}

	// general cases
	return []int{ vmID_sorted[pos], vmID_sorted[(pos + 1) % len(vmID_sorted)], vmID_sorted[(pos + 2) % len(vmID_sorted)] }
}

// Brief: Return the replica peer VMIDs for THIS node, excluding self, in RF=3
// Input: filename string. Output: []int of size ≤2 (source -> [r1,r2], replica → [source,otherReplica])
// Use: Source sends 'a' (replicate-append) to these peers. Replicas can learn who else stores the file
// Notes: Computes the RF=3 window [source,r1,r2] for filename, then removes self_vmID
//        If ring <3 live nodes, returns as many as exist
// note: assumes that we are the source
func (pres *Presence) ring_get_peers(filename string) []int {
	result := []int{}
	peers := pres.ring_get_r3_window(filename, nil)
	for _, peer := range peers {
		if peer == self_vmID { continue }
		result = append(result, peer)
	}
	if len(result) == 3 {
		fmt.Printf("[error] [ring] get_peers() called but filename %s does not belong to this node, belongs to %v\n", filename, peers)
		return []int{}
	}
	return result
}

// Brief: Return live VMIDs in ring order (by ring index, then VMID) for printing
// Input: none. Output: []int VMIDs sorted in ring order
// Use: Implements `list_mem_ids` and validates “correct replicas on the ring”, using this for logging if needed
func (pres *Presence) ring_sort_vmID_map(ring_vmID_map map [int]int) ([]int, []int) {

	// convert the key-vmID map into list of vmID sorted by key
	// ring_vmID_map := pres.ring_idx_to_vmID_map()
	ring_idxs := slices.Collect(maps.Keys(ring_vmID_map))
	sort.Ints(ring_idxs)
	vmID_sorted := []int{}
	for _, ring_idx := range ring_idxs {
		vmID_sorted = append(vmID_sorted, ring_vmID_map[ring_idx])
	}
	return ring_idxs, vmID_sorted
}

// returns a mapping of ring indices to vmIDs
// if the ML provided is nil, then the current Presence instance's ML is used
// otherwise, the provided ML is used, permitting hypothetical calculations with a different ML
func (pres *Presence) ring_idx_to_vmID_map(ml *map [string]MLEntry) map [int]int {

	// if no ML is specified, use presence's ML
	if ml == nil {
		pres.ml_lock.RLock()
		defer pres.ml_lock.RUnlock()
		ml = &pres.member_list
	}

	// compute the map of ring idx to vmID
	ring_vmID_map := map [int]int{}
	for _, entry := range *ml {
		vmID, _ := strconv.Atoi(strings.Split(entry.node_id, "-")[0])
		ring_vmID_map[entry.ring_idx] = vmID
	}
	return ring_vmID_map
}

// calculates the difference for a particular filename between R3 windows between an old and a new ML
// i.e. calculates who has to go and carry the load that the fella who died was carrying
// for example, to calculate the difference between an old ML and the current ML, pass (filename, old_ml, nil)
func (pres *Presence) ring_coffin_bearers(filename string, ml_old *map [string]MLEntry, ml_new *map [string]MLEntry) []int {

	fmt.Printf("old %v\n", presence_ml_string(*ml_old, nil))
	fmt.Printf("new %v\n", presence_ml_string(pres.member_list, &pres.ml_lock))

	// calculate the R3s for both MLs
	r3_old := pres.ring_get_r3_window(filename, ml_old)
	r3_new := pres.ring_get_r3_window(filename, ml_new)
	fmt.Printf("r3_old = %v, r3_new = %v\n", r3_old, r3_new)

	// build a set out of r3_old for easy searching
	r3_old_set := map [int]bool{}
	for pos := 0; pos < len(r3_old); pos += 1 {
		r3_old_set[r3_old[pos]] = true
	}
	
	// calculate who is in r3_new but not in r3_old, i.e. who had to take over to replace a missing node
	r3_diff := []int{}
	for pos := 0; pos < len(r3_new); pos += 1 {
		if !r3_old_set[r3_new[pos]] {
			r3_diff = append(r3_diff, r3_new[pos])
		}
	}
	fmt.Printf("r3_diff = %v\n", r3_diff)

	return r3_diff
}