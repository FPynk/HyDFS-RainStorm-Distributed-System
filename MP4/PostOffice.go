package main

import (
	"bytes"
	"fmt"
	"io"
	"net"
)

// PostOffice - central network tx/rx
//
// for inbound UDP, pipeline is NIC -> udp_sock -> postoffice_in_udp -> PostOffice.Inbox as Message{} -> postoffice_loop -> Inbox[Presence/FileOps] -> module handler
// for inbound TCP, pipeline is NIC -> tcp_listen as connection request -> postoffice_in_tcp -> PostOffice.Inbox as Message{} with tcp_conn -> postoffice_loop -> Inbox[Presence/FileOps] -> module handler
//
// for outbound UDP, pipeline is module handler -> PostOffice.Outbox as Message{} -> postoffice_loop -> postoffice_out_udp -> NIC
// for outbound TCP, pipeline is module handler -> PostOffice.Outbox as Message{} -> postoffice_loop -> postoffice_out_tcp -> NIC
type PostOffice struct {

	// the sockets we connect to
	udp_sock		*net.UDPConn
	tcp_listen		*net.TCPListener
	
	// incoming packets get thrown in here
	Inbox			chan Message

	// we get linked to every other modules' inboxes through here
	InboxPresence	chan<- Message
	InboxFileOps	chan<- Message
	InboxLeader		chan<- Message
	InboxMother 	chan<- Message

	// if a module wants something sent out, they put it in here
	Outbox			chan Message
}

// initialises a new instance of PostOffice
func postoffice_init(po *PostOffice, udp_sock *net.UDPConn, tcp_listen *net.TCPListener, InboxPresence chan<- Message, InboxFileOps chan<- Message, InboxLeader chan<- Message, InboxMother chan<- Message) {
	po.udp_sock = udp_sock
	po.tcp_listen = tcp_listen
	po.Inbox = make(chan Message, 256)
	po.InboxPresence = InboxPresence
	po.InboxFileOps = InboxFileOps
	po.InboxLeader = InboxLeader
	po.InboxMother = InboxMother
	po.Outbox = make(chan Message, 256)
}

// runs in the background to receive UDP messages and store them in the Inbox
func postoffice_udp_recv(udp_sock *net.UDPConn, inbox chan<- Message) {
	for {

		// perform blocking read from UDP socket
		data := make([]byte, MAX_UDP_SIZE)
		n_bytes, sender_addr, err := udp_sock.ReadFromUDP(data)
		data = data[:n_bytes]
		unalive(err, "[error] Encountered UDP error during receive", 0)
	
		// nothing to read, just skip
		if n_bytes == 0 { continue }

		// unserialise into Message and pass to PostOffice
		inbox <- msg_unserialise(data, sender_addr, nil)
	}
}

// runs in the background to receive TCP messages and store them in the Inbox
func postoffice_tcp_recv(tcp_listen *net.TCPListener, inbox chan<- Message) {
	for {

		// accept incoming TCP connection
		tcp_conn, err := tcp_listen.Accept()
		if err != nil { continue }

		// dispatch collection helper
		go func(tcp_conn net.Conn) {
			
			// remember to close the connection when we're done
			defer tcp_conn.Close()

			// grab all the content until the connection is finished
			data := bytes.Buffer{}
			io.Copy(&data, tcp_conn)

			// nothing to read, just skip
			if data.Len() == 0 { return }

			// unserialise into Message and pass to PostOffice
			inbox <- msg_unserialise(data.Bytes(), nil, tcp_conn.RemoteAddr().(*net.TCPAddr))
		}(tcp_conn)
	}
}

// instantiated to send out a payload via UDP
func postoffice_udp_send(udp_sock *net.UDPConn, msg *Message) {
	data := msg_serialise(msg)
	if msg.recipient != 'P' { bytes_sent += int64(len(data)) }
	udp_sock.WriteMsgUDP(data, nil, msg.udp_addr)
}

// instantiated to send out a payload via TCP
func postoffice_tcp_send(msg *Message) {

	// open a new connection
	fmt.Printf("[info] [postoffice] opening TCP connection with %s\n", msg.tcp_addr.String())
	tcp_conn, err := net.DialTCP("tcp", nil, msg.tcp_addr)
	unalive(err, "[error] Could not establish TCP connection with peer", 11)
	defer tcp_conn.Close()
	
	// write the serialised message down the connection
	data := msg_serialise(msg)
	if msg.recipient != 'P' { bytes_sent += int64(len(data)) }
	_, err = tcp_conn.Write(data)
	unalive(err, "[error] TCP connection with peer failed", 12)
}

// runs the main loop for the post office
func postoffice_loop(po *PostOffice) {

	// start our auxiliary receivers
	go postoffice_udp_recv(po.udp_sock, po.Inbox)
	go postoffice_tcp_recv(po.tcp_listen, po.Inbox)

	// start the main loop
	for {

		// process inbound/outbound requests as they come
		select {
		case inbound := <- po.Inbox:

			// dispatch inbound message to the requested module
			// fmt.Printf("[info] [postoffice] received message intended for module %c with opcode %c\n", inbound.opcode, inbound.recipient)
			switch inbound.recipient {
			case 'P':
				// fmt.Printf("[info] [PO] inbound to presence\n")
				po.InboxPresence <- inbound
			case 'F':
				// fmt.Printf("[info] [PO] inbound to fileops\n")
				po.InboxFileOps <- inbound
			case 'L':
				// fmt.Printf("[info] [PO] inbound to leader\n")
				po.InboxLeader <- inbound
			case 'M':
				// fmt.Printf("[info] [PO] inbound to mother\n")
				po.InboxMother <- inbound
			}
			
		case outbound := <- po.Outbox:
			
			// transmit outbound message via the requested protocol
			// fmt.Printf("[info] [postoffice] sending message from module %c with opcode %c\n", outbound.opcode, outbound.recipient)
			if outbound.udp_addr != nil {
				postoffice_udp_send(po.udp_sock, &outbound)
			} else {
				postoffice_tcp_send(&outbound)
			}
		}
	}
}