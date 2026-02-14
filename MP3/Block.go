package main

import (
	"strconv"
)

// Block - standard container for data
//
// each append should create one Block object that gets associated with a file
// which can then be sequenced in whatever order we wish
type Block struct {
	// unique identifier used to find this block
	// 
	// typically, this is set to [filename]-[blockIndex]
	ID string

	// Order of the block in the file
	blockIndex int

	// data checksum
	checksum []byte

	// actual content
	data []byte
}

// assembles a new Block object from content and metadata
func block_init(data []byte, filename string, blockIndex int) Block {
	check_bytes := SHA1(data)
	return Block{
		ID: filename + "-" + strconv.Itoa(blockIndex),
		blockIndex: blockIndex,
		checksum: check_bytes,
		data: data,
	}
}