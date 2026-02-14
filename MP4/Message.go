package main

import (
	"bytes"
	"net"
)

// Message - standard format for network tx/rx
//
// the Message class is the primary method of intraprocess communication, for standardisation purposes
// i.e. no process should have to ever touch TCP/UDP, that's the job of PostOffice
type Message struct {

	// if sending via UDP, this field contains the sender's address
	udp_addr 		*net.UDPAddr

	// if sending via TCP, this field contains the sender's address
	tcp_addr 		*net.TCPAddr

	// the intended recipient module, required so that PostOffice can send it to the right target
	// must be either F for FileOps or P for Presence
	recipient 		rune

	// the opcode of the message, required so that the recipient module knows what to do with it
	// must conform to the specification in main.go
	opcode 			rune

	// the array that holds the actual arguments of the message, each component being a byte array
	components 		[][]byte
}

// serialises a Message object into a byte array, using the delimiter ETB (0x17) to indicate the boundaries of each field
// Messages are serialised into [Recipient byte][Opcode byte]|[Component1 bytes]|[Component2 bytes]|...|[ComponentN bytes]
// note: connection-related metadata is not serialised
func msg_serialise(msg *Message) []byte {
	return append([]byte{byte(msg.recipient), 0x17, byte(msg.opcode), 0x17}, bytes.Join(msg.components, []byte{0x17})...)
}

// deserialises a byte array into a Message object, using the delimiter ETB (0x17)
// Messages are unserialised from [Recipient byte][Opcode byte]|[Component1 bytes]|[Component2 bytes]|...|[ComponentN bytes]
// note: also attaches any connection-related metadata to the Message object
func msg_unserialise(data []byte, udp_addr *net.UDPAddr, tcp_addr *net.TCPAddr) Message {
	msg := Message{
		udp_addr: udp_addr,
		tcp_addr: tcp_addr,
	}
	components := bytes.SplitN(data, []byte{0x17}, 3)
	msg.recipient, msg.opcode, msg.components = rune(components[0][0]), rune(components[1][0]), bytes.Split(components[2], []byte{0x17})
	return msg
}