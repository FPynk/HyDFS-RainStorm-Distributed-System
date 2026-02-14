package main

import (
	"fmt"
	"sync"
)

// File - standard container for blocks that provides support for ordering
// Indices are per-file:
// - appliedIndex: largest contiguous blockIndex applied locally
// - lastIndex: largest blockIndex observed (may include buffered gaps)
// OOO_buffer holds out-of-order blocks keyed by their blockIndex
// Blocks must carry an `blockIndex int` field
// All mutations are protected by `lock`
type File struct {
	// the filename
	filename 	string

	// the blocks comprising this file
	blocks 		[]Block

	// largest contiguous block index stored
	appliedIndex 	int
	// largest block index we have (can be Out of Order)
	lastIndex 		int

	// buffer to store OOO blocks
	OOO_buffer	map[int]Block

	// flag mutex to indicate if the file is in use
	lock 		sync.RWMutex
}

// initialises a new empty file
func file_init() File {
	return File{
		blocks: make([]Block, 0, 8),
		appliedIndex: -1,       // 0 index
		lastIndex: -1,
		OOO_buffer: make(map[int]Block),
	}
}

// local_file_append applies or buffers and incoming block by its blockIndex
// Idempotent: indexes <= appliedIndex are ignored
// if idx == appliedIndex + 1, apply immediately and drain any consecutive buffered blocks
func local_file_append(f *File, blk Block) {
	idx := blk.blockIndex

	// grab mutex
	f.lock.Lock()
	defer f.lock.Unlock()
	fmt.Printf("[File] local_append file-%s blkIdx-%d\n", f.filename, idx)
	// track highest index we have seen so far
	if idx > f.lastIndex {
		f.lastIndex = idx
	}

	// stale / duplicate delivery
	if idx <= f.appliedIndex {
		return
	}

	// next in sequence, apply and drain buffer
	if idx == f.appliedIndex + 1 {
		f.blocks = append(f.blocks, blk)
		f.appliedIndex++

		// drain any buffered contiguous indexes
		for {
			next := f.appliedIndex + 1
			b, ok := f.OOO_buffer[next]
			if !ok {
				break
			}
			delete(f.OOO_buffer, next)
			f.blocks = append(f.blocks, b)
			f.appliedIndex++
		}
		return
	}

	// buffer out of order for later application
	if _, exists := f.OOO_buffer[idx]; !exists {
		f.OOO_buffer[idx] = blk
	}
}

// file_blocks_snapshot returns a copy of the ordered block slice for read paths
func file_blocks_snapshot(f *File) []Block {
	f.lock.RLock()
	defer f.lock.RUnlock()
	file_copy := make([]Block, len(f.blocks))
	copy(file_copy, f.blocks)
	return file_copy
}

// file_applied_index returns the current appliedIndex under a read lock
func file_applied_index(f *File) int {
	f.lock.RLock()
	defer f.lock.RUnlock()
	return f.appliedIndex
}

// file_last_index returns the largest observed index under a read lock
func file_last_index(f *File) int {
	f.lock.RLock()
	defer f.lock.RUnlock()
	return f.lastIndex
}