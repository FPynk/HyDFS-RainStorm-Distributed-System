package main

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"maps"
	"net"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
)

// ========================= architectural requirements =========================
// - gossip-style failure detection between nodes
// - support for concurrent appends
// - read-my-writes prior to reconciliation
// - background reconciliation of concurrent appends
// - min 3 replicas
//
// ========================= architecture =========================
// each VM will run one Node, which will maintain:
//   - a FileOps instance that manages
//       - a list of Files that it holds
//       - requests for Files
//   - a Presence instance that handles push gossip
//   - its predecessor and successor (who we will be storing replicas on)
//
// each File will maintain:
//   - the array of Blocks that makes up the File
//   - whether or not the File is in need of a reconciliation
//   - a lock for the file
//
// each Block will maintain:
//   - its ID
//   - its append sequence order (if multiple Blocks have the same #, we know that these need to be sorted)
//   - the checksum of the data it stores
//   - the actual data that it stores, without a size limit
//
// the idea behind the File/Block split is to permit sharding but not complicate
// lookups too much, so this way when a user requests a filename, the File object
// gets pulled, and then the requesting Node pulls the listed Blocks from the list
//
// which Node a specific File or Block gets assigned to depends on the checksum of
// the filename it is associated with, just like in Cassandra, to permit O(1) lookups.
// there are three replicas total, one on the original match, one on its predecessor,
// and one on its successor. keeping the blocks on the same node as the file simplifies
// retrieval and eliminates the possibility of needing a network double dereference
//
// File maintaining only a list of what Blocks it corresponds to makes handling
// (concurrent) appends very easy, since we don't need to worry about buffer positions
// or deconflicting later, we can just move the appends around wholesale; when handling
// reconciliation, we can simply determine the "ideal order" as appended blocks being
// sorted by their checksums, making reconciliation very straightforward
//
// Presence performs the following tasks asynchronously:
//   - sends out our membership and file lists periodically to a random node
//   - performs janitorial duties on our membership lists to remove dead nodes
//   - marks a Node dead if more than some interval has elapsed since it was last heard from
//
// every Node also maintains a PostOffice, which calls the appropriate handling functions
//   - each packet is prefixed by a byte corresponding to the destination subroutine (FILE, BLOCK, PRESENCE)
//   - then a destination-specific bytecode (FILE: R, W, A, I; BLOCK: R, W; PRESENCE: A)
//     see below for arguments, protocol, and explanation
//   - for messages that might be split up over multiple packets, PostOffice also reassembles it
//   - appropriate functions from each subroutine are then called with the data provided
//
// finally, every Node also has support for CLI commands which run interactively through main().
//
// ========================= packets =========================
// these are represented by the Message type, the standard format for intraprocess communication.
// Message types are un/serialised by PostOffice for network tx/rx, and other modules should never have to touch TCP/UDP
//
// FILE
//   - R (filename) (localfilename) (minIdx)
// 			TCP		requests the target Node Retrieve and deliver the content from the File and write it out to localfilename, with current minimum index
//   - M (filename) (content)
// 			TCP		requests the target Node Make a new File with the content (multiple Ms can be sent for large messages)
//   - A (filename) (content)
// 			TCP		requests the target Node Append the content to a File (multiple As can be sent for large messages)
//   - a (filename) (blockIndex) (content)
// 			TCP replicate-append sent by the Source to each Replica; Replica applies and must ACK with 'k'
//   - k (filename) (blockIndex) (senderID)
// 			UDP     replica ACK for a replicate-append; correlates to (filename, blockIndex) at the Source (TCP also acceptable)
//   - K (filename) (blockIndex)
// 			TCP     Source -> Client: quorum commit ACK (client updates lastAckIndex)
//   - X (filename)
// 			UDP 	requests the target Node Merge (reconcile) the filename if necessary (this orders the most recent same-ASO blocks by checksum)
//   - I (filename) (local)
// 			UDP		requests the target Node Initiate an append of the content of the local file to the filename (support for multiappend requirement)
//   - C (filename) (content)
// 			TCP		delivers Content from the File to the target Node to be written out to a local file named filename (multiple Cs can be sent for large messages)
//   - d (filename)
// 			UDP 	requests the target Node to delete the filename specified. Used in the case target node no longer part of replicas for that file
// PRESENCE
//   - A (networkID) (membership list)	UDP		informs the target Node that we are still Alive and provides our membership list
//   - J (networkID)					UDP 	informs us that networkID is Joining the network
//   - L (networkID)					UDP 	informs us that networkID is Leaving the network
//
// note that transmissions that may be too large to fit in one packet are sent over TCP to ensure that we can "read" all the data that was supposed to be sent,
// and not get confused with which packets belong to which processes when dealing with concurrent connections
// for this reason, any data-handling packets or messages which require replies are transmitted via TCP
//
// also note that reusing TCP connections is not currently supported

// ==================== NETWORK VARIABLES ====================
// the ports to listem on for inbound comms
const UDP_PORT = 8888
const TCP_PORT = 8889

// maximum packet size
const MAX_UDP_SIZE = 64 * 1024

// the addresses of our fellow nodes
var server_urls = []string{
	"fa25-cs425-8801.cs.illinois.edu",
	"fa25-cs425-8802.cs.illinois.edu",
	"fa25-cs425-8803.cs.illinois.edu",
	"fa25-cs425-8804.cs.illinois.edu",
	"fa25-cs425-8805.cs.illinois.edu",
	"fa25-cs425-8806.cs.illinois.edu",
	"fa25-cs425-8807.cs.illinois.edu",
	"fa25-cs425-8808.cs.illinois.edu",
	"fa25-cs425-8809.cs.illinois.edu",
	"fa25-cs425-8810.cs.illinois.edu",
}
var server_udps = []net.UDPAddr{}
var server_tcps = []net.TCPAddr{}

// the contact queue, for use with the infinite shuffler for push gossip
var server_contact_queue = []net.UDPAddr{}

// spaces on the ring (ring address is log2(spaces) bits)
const RING_ADDR_BITS = 16

// self properties
var self_vmID = 0
var self_networkID = ""
var self_udp *net.UDPAddr = nil

// how often Presence should gossip and when to consider a node dead
const PRESENCE_GOSSIP_INTVL = 50
const PRESENCE_DEAD_TIMEOUT = 3000

// profiling trackers
const WARMUP_PERIOD = 5000
const PROFILER_TICK_FREQ = 10
var init_time time.Time
var bytes_sent int64

// main loop
func main() {

	// PHASE 1: WHO ARE WE? + CONNECTING TO THE NETWORK ==================================================

	// mark start time
	init_time = time.Now()

	// first, use our hostname to determine our VM ID
	hostname, err := os.Hostname()
	unalive(err, "[error] [init] Could not determine hostname", 1)

	// remove before flight, for testing on local machine only
	// hostname = "fa25-cs425-8806.cs.illinois.edu"

	// convert identfied hostname to node ID (hostname is guaranteed to be of format fa25-cs425-88xx.cs.illinois.edu)
	self_vmID, err = strconv.Atoi(hostname[13:15])
	unalive(err, "[error] [init] Could not determine VM ID from hostname", 2)
	fmt.Printf("[info] [init] VM ID: %d\n", self_vmID)

	// assign node ID, generated from vmID-(ms since epoch)
	self_networkID = fmt.Sprintf("%d-%d", self_vmID, time.Now().UnixMilli())
	fmt.Printf("[info] [init] network ID: %s\n", self_networkID)

	// convert the contacts list to a list of UDPAddrs and TCPAddrs
	server_udps = make([](net.UDPAddr), len(server_urls))
	server_tcps = make([](net.TCPAddr), len(server_urls))
	for idx, url := range server_urls {
		udp_addr, _ := net.ResolveUDPAddr("udp", url + ":" + strconv.Itoa(UDP_PORT))
		tcp_addr, _ := net.ResolveTCPAddr("tcp", url + ":" + strconv.Itoa(TCP_PORT))
		server_udps[idx] = *udp_addr
		server_tcps[idx] = *tcp_addr
	}
	self_udp = &(server_udps[self_vmID - 1])
	fmt.Printf("udps %v\n", server_udps)
	fmt.Printf("tcps %v\n", server_tcps)
	
	// bind to our desired UDP socket
	udp_addr, _ := net.ResolveUDPAddr("udp", ":" + strconv.Itoa(UDP_PORT))
	udp_sock, err := net.ListenUDP("udp", udp_addr)
	udp_sock.SetReadBuffer(MAX_UDP_SIZE)
	unalive(err, "[error] [init] Could not bind to UDP socket with error", 3)
	fmt.Printf("[info] [init] bound to UDP socket: %s\n", udp_sock.LocalAddr().String())

	// start up TCP listener
	tcp_addr, _ := net.ResolveTCPAddr("tcp", ":" + strconv.Itoa(TCP_PORT))
	tcp_listen, err := net.ListenTCP("tcp", tcp_addr)
	unalive(err, "[error] [init] Could not bind to TCP socket with error", 4)
	fmt.Printf("[info] [init] bound to TCP socket: %s\n", tcp_listen.Addr().String())

	// print out current address
	ip_addr, _ := net.ResolveIPAddr("ip", server_urls[self_vmID - 1])
	fmt.Printf("[info] [init] our IP address: %s\n", ip_addr.String())

	// PHASE 2: MODULE INITIALISATION ==================================================

	// instantiate all our components
	fileops := FileOps{}
	presence := Presence{}
	postoffice := PostOffice{}
	minidx_tracker := map [string]int{}

	// connect everything
	fileops_init(&fileops, &minidx_tracker)
	presence_init(&presence, self_networkID)
	postoffice_init(&postoffice, udp_sock, tcp_listen, presence.Inbox, fileops.Inbox)
	presence.OutboxPostOffice = postoffice.Outbox
	fileops.OutboxPostOffice = postoffice.Outbox
	fileops.presence = &presence
	presence.fileops = &fileops

	// start up the main loops
	go fileops_loop(&fileops)
	go presence_loop(&presence)
	go postoffice_loop(&postoffice)
	fmt.Printf("[info] [init] main loops started\n")

	// auto-join
	postoffice.Outbox <- Message{
		udp_addr: infinite_shuffler(&server_contact_queue, server_udps),
		recipient: 'P',
		opcode: 'J',
		components: [][]byte{[]byte(self_networkID)},
	}
	presence.enabled = true
	fmt.Printf("[info] [cli] sent network join request\n")

	// start up the profiling ticker
	// outputs the current time elapsed and bytes sent every 10ms
	// go func() {
	// 	for {
	// 		tick_start := time.Now()
	// 		fmt.Printf("[profiler] %d ms, %d bytes\n", time.Since(init_time).Milliseconds(), bytes_sent)
	// 		time.Sleep((time.Duration(PROFILER_TICK_FREQ) * time.Millisecond) - time.Since(tick_start))
	// 	}
	// }()

	// PHASE 3: CLI LOOP ==================================================
	// ----- node/network operations -----
	// join 														joins the network
	// leave 														leaves the network
	// list_self													prints the networkID of the current node
	// list_mem 													lists members currently known to this node
	// list_mem_ids													lists members currently known to this node, as well as their position on the ring
	// liststore 													lists all the files currently stored on this node
	//
	// ----- file operations -----
	// ls (HyDFSfilename)											list all the nodes where HyDFSfilename is currently stored
	// create (localfilename) (HyDFSfilename)						creates a file on the HyDFS with the contents of localfilename
	// append (localfilename) (HyDFSfilename)						appends the contents of localfilename on the local disk to HyDFSfilename on the HyDFS
	// get (HyDFSfilename) (localfilename)							creates a file on the local disk with the contents of HyDFSfilename
	// merge (HyDFSfilename)										initiate a network wide reconciliation for this particular file to guarantee replica consistency
	// multiappend (HyDFSfilename, vmI, ..., vmJ, lfI, ..., lfJ)	initiates appends on vmI...vmJ as though `append lfX HyDFSfilename` was run on vmX
	// getfromreplica (VMid) (HyDFSfilename) (localfilename)		creates a file on the local with the contents of HyDFSfilename retrieved from the specific VMid

	// start up the main loop for handling CLI inquiries
	for {

		stdin := bufio.NewScanner(os.Stdin)
		for stdin.Scan() {

			// read from stdin
			args := strings.Split(stdin.Text(), " ")
			switch args[0] {
			case "join":

				// don't rejoin network if already joined
				if presence.enabled {
					fmt.Printf("[warn] [cli] already joined network, cannot join\n")
				} else {

					// send join message and update status
					postoffice.Outbox <- Message{
						udp_addr: infinite_shuffler(&server_contact_queue, server_udps),
						recipient: 'P',
						opcode: 'J',
						components: [][]byte{[]byte(self_networkID)},
					}
					presence.enabled = true
					fmt.Printf("[info] [cli] sent network join request\n")
				}

			case "leave":

				// don't leave network if already left
				if !presence.enabled {
					fmt.Printf("[warn] [cli] not currently connected to network, cannot leave\n")
				} else {

					// send leave message and update status
					postoffice.Outbox <- Message{
						udp_addr: infinite_shuffler(&server_contact_queue, server_udps),
						recipient: 'P',
						opcode: 'L',
						components: [][]byte{[]byte(self_networkID)},
					}
					presence.enabled = false
					fmt.Printf("[info] [cli] sent network leave request\n")

					// generate a new ID for next join
					self_networkID = fmt.Sprintf("%d-%d", self_vmID, time.Now().UnixMilli())
					presence_change_ID(&presence, self_networkID)
					fmt.Printf("[info] [cli] new network ID for next join: %s\n", self_networkID)
				}

			case "list_self":

				// print the networkID of the current node
				fmt.Printf("[info] [cli] ===== list_self =====\nthis node's networkID: %s\nconnected to network: %t\n\n", self_networkID, presence.enabled)

			case "list_mem":

				// list this node's membership list without ring indexes
				presence.ml_lock.RLock()
				str := "node_id\talive\n"
				for _, entry := range presence.member_list {
					str += fmt.Sprintf("%s\t%t\n", entry.node_id, entry.alive)
				}
				fmt.Printf("[info] [cli] ===== list_mem =====\n%s\n%d nodes registered\n\n", str, len(presence.member_list))
				presence.ml_lock.RUnlock()

			case "list_mem_ids":

				// list this node's membership list with ring indexes
				presence.ml_lock.RLock()
				lines := map [int]string{}
				for _, entry := range presence.member_list {
					lines[entry.ring_idx] = fmt.Sprintf("%s\t%d\t%t\n", entry.node_id, entry.ring_idx, entry.alive)
				}
				
				// output the list in node_id sorted order
				str := "node_id\tring_idx\talive\n"
				keys := slices.Collect(maps.Keys(lines))
				sort.Ints(keys)
				for _, key := range keys {
					str += lines[key]
				}
				fmt.Printf("[info] [cli] ===== list_mem_ids =====\n%s\n%d nodes registered\n\n", str, len(presence.member_list))
				presence.ml_lock.RUnlock()

			case "liststore":
				
				// list files stored on this node
				fmt.Printf("[info] [cli] ===== files on this node =====\n%s\n%d files located here\n\n", strings.Join(fileops.list_local_store(), "\n"), len(fileops.files))

			case "ls":

				// list all the nodes where HyDFSfilename is currently stored
				str := fmt.Sprintf("[info] [cli] filename %s (hashes to %d) would be stored on nodes: ", args[1], mod(SHA1([]byte(args[1])), RING_ADDR_BITS))
				for _, vmID := range presence.ring_get_r3_window(args[1], nil) {
					str += fmt.Sprintf("%d ", vmID)
				}
				fmt.Printf("%s\n\n", str)

			case "create":

				// creates a file on the HyDFS with the contents of localfilename
				// read the contents of the file
				data, err := os.ReadFile(args[1])
				if err != nil {
					fmt.Printf("[error] [cli] Could not read from provided filepath %s\n", args[1])
					break
				}

				// compute which node it belongs to
				target := presence.ring_compute_file_vmID(args[2], nil)

				// ship it
				postoffice.Outbox <- Message{
					tcp_addr: &server_tcps[target - 1],
					recipient: 'F',
					opcode: 'M',
					components: [][]byte{[]byte(args[2]), data},
				}
				fmt.Printf("[info] [cli] sent create request to vm%d for filename %s containing %d bytes\n\n", target, args[2], len(data))

			case "append":

				// appends the contents of localfilename on the local disk to HyDFSfilename on the HyDFS
				// read the contents of the file
				data, err := os.ReadFile(args[1])
				if err != nil {
					fmt.Printf("[error] [cli] Could not read from provided filepath %s\n", args[1])
					break
				}

				// compute which node it belongs to
				target := presence.ring_compute_file_vmID(args[2], nil)

				// ship it
				postoffice.Outbox <- Message{
					tcp_addr: &server_tcps[target - 1],
					recipient: 'F',
					opcode: 'A',
					components: [][]byte{[]byte(args[2]), data},
				}
				fmt.Printf("[info] [cli] sent append request to vm%d for filename %s containing %d bytes\n\n", target, args[2], len(data))

			case "get":

				// creates a file on the local disk with the contents of HyDFSfilename
				// compute which node it belongs to
				target := presence.ring_compute_file_vmID(args[1], nil)

				// convert min idx to bytes
				minidx_bytes := make([]byte, 8)
				binary.LittleEndian.PutUint64(minidx_bytes, uint64(minidx_tracker[args[1]]))

				// ship it
				postoffice.Outbox <- Message{
					tcp_addr: &server_tcps[target - 1],
					recipient: 'F',
					opcode: 'R',
					components: [][]byte{[]byte(args[1]), []byte(args[2]), minidx_bytes},
				}
				fmt.Printf("[info] [cli] sent get request to vm%d for filename %s to be written out to %s\n\n", target, args[1], args[2])

			case "merge":

				// initiate a network wide reconciliation for this particular file to guarantee replica consistency
				// compute which node the requested file lives on
				target := presence.ring_compute_file_vmID(args[1], nil)

				// ship it
				postoffice.Outbox <- Message{
					tcp_addr: &server_tcps[target - 1],
					recipient: 'F',
					opcode: 'X',
					components: [][]byte{[]byte(args[1])},
				}
				fmt.Printf("[info] [cli] sent merge request to vm%d for filename %s\n\n", target, args[1])

			case "multiappend":

				// initiates appends on vmI...vmJ as though `append lfX HyDFSfilename` was run on vmX
				n_pairs := (len(args) - 2) / 2
				for pair := 0; pair < n_pairs; pair += 1 {
					target, err := strconv.Atoi(args[2 + pair])
					if err != nil {
						fmt.Printf("[error] [cli] Invalid VM number specified: %s\n", args[pair + 2])
						continue
					}

					// ship it
					postoffice.Outbox <- Message{
						tcp_addr: &server_tcps[target - 1],
						recipient: 'F',
						opcode: 'I',
						components: [][]byte{[]byte(args[1]), []byte(args[2 + n_pairs + pair])},
					}
					fmt.Printf("[info] [cli] sent initiate append to vm%d for filename %s to file %s\n\n", target, []byte(args[2 + n_pairs + pair]), args[1])
				}

			case "getfromreplica":
				
				// creates a file on the local with the contents of HyDFSfilename retrieved from the specific VMid
				// get the target
				target, err := strconv.Atoi(args[1])
				if err != nil {
					fmt.Printf("[error] [cli] Invalid VM number specified: %s\n", args[1])
					continue
				}

				// convert min idx to bytes
				minidx_bytes := make([]byte, 8)
				binary.LittleEndian.PutUint64(minidx_bytes, uint64(minidx_tracker[args[1]]))

				// ship it
				postoffice.Outbox <- Message{
					tcp_addr: &server_tcps[target - 1],
					recipient: 'F',
					opcode: 'R',
					components: [][]byte{[]byte(args[2]), []byte(args[3]), minidx_bytes},
				}
				fmt.Printf("[info] [cli] sent get request to vm%d for filename %s to be written out to %s\n\n", target, args[1], args[2])

			case "massload":

				// shhh! top secret function that permits loading of a large number of files from a directory for profiling purposes
				// in data/, there're files for profiling copied out of /dev/random named X-Y.bin where X is in [1...100] corresponding to the index, and Y is in [128, 256, 512, 768, 1024] corresponding to the size
				// 
				// sets available
				// - 10x 4 KB
				// - 10x 32 KB
				// - 200x 128 KB
				// - 100x 256 KB
				// - 100x 512 KB
				// - 100x 768 KB
				// - 100x 1024 KB
				//
				// command format: massload (size) (number)
				size, _ := strconv.Atoi(args[1])
				count, _ := strconv.Atoi(args[2])
				if count > 100 { count = 100 }
				for i := 1; i <= count; i += 1 {

					// read the data
					filename := fmt.Sprintf("%d-%d.bin", i, size)
					data, err := os.ReadFile("data/" + filename)
					if err != nil {
						fmt.Printf("error reading: %s\n", err)
						os.Exit(2)
					}

					// compute which node it belongs to
					target := presence.ring_compute_file_vmID(filename, nil)

					// ship it
					postoffice.Outbox <- Message{
						tcp_addr: &server_tcps[target - 1],
						recipient: 'F',
						opcode: 'M',
						components: [][]byte{[]byte(filename), data},
					}
				}
				fmt.Printf("[info] [cli] massloaded %d files\n\n", count)

			default:

				// user did a stupid
				fmt.Printf("[info] [cli] invalid command entered\n")
			}
		}
	}
}