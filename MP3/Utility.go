package main

import (
	"crypto/sha1"
	"fmt"
	"math/rand"
	"os"
)

// utility death function
// if an error occurs,
//   - prints out the provided error message and error information
//   - if the provided error code is not 0, terminates the program with the provided error code
func unalive(err error, msg string, code int) {
	if err == nil { return }
	fmt.Printf("%s: %s\n", msg, err.Error())
	if code == 0 { return }
	os.Exit(code)
}

// returns a random sequence of objects selected from source_elems
// while guaranteeing that the number of elements between visits of the same element do not exceed 2 * len(source_elems)
// parameters:
//   - curr_queue: the buffer for the randomised sequence
//   - source_elems: the source elements to draw from
//
// warnings:
//   - mutates curr_queue
func infinite_shuffler[T any](curr_queue *[]T, source_elems []T) *T {

	// refill the current queue with a shuffled copy of source_elems
	// source_elems is passed by value so we don't have to worry about breaking it here when we shuffle it in place
	if len(*curr_queue) == 0 {
		source_elems = append([]T{}, source_elems...)
		for i := range source_elems {
			j := rand.Intn(i + 1)
			source_elems[i], source_elems[j] = source_elems[j], source_elems[i]
		}
		*curr_queue = source_elems
	}

	// pop and return the first item in curr_queue
	choice := (*curr_queue)[0]
	*curr_queue = (*curr_queue)[1:]
	return &choice
}

// checks if a dictionary contains a key
func contains[K comparable, V any](dict map [K]V, key K) bool {
	_, ok := dict[key]
	return ok
}

// computes the SHA1 sum of the provided data
func SHA1(data []byte) []byte {
	hasher := sha1.New()
	hasher.Write(data)
	return hasher.Sum(nil)
}

// computes mod 2^n of a byte array
func mod(data []byte, n int) int {

	// sanity check (ints are only 64 bits wide)
	if n > 64 { n = 64 }
	
	// since SHA1 returns a byte array that's a lot larger than a regular int can store, we'll need to assemble just the part of the number we need
	// exploiting the fact that mod 2^n of a binary number can be found by taking just the last n bits,
	// calculate how many full bytes we can take and how many partial bits we'll need
	full_bytes := n / 8
	partial_bits := n % 8
	
	// start with the grab the partial bits from the front
	mod_sum := int(data[len(data) - full_bytes - 1] & ((1 << partial_bits) - 1))
	
	// grab the full bytes
	for offset := range full_bytes {
		mod_sum <<= 8
		mod_sum += int(data[len(data) - full_bytes + offset])
	}
	return mod_sum
}