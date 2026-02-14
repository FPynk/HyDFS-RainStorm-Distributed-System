package main

import (
	"crypto/sha1"
	"fmt"
	"math/rand"
	"os"
	"strconv"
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

// computes mod n of a byte array
func mod(data []byte, n int) int {

	// get the last 64 bits for conversion to int
	checksum := 0
	data = data[(len(data) - 8):]
	data[0] &= 0b01111111
	for pos := range 8 {
		checksum <<= 8
		checksum += int(data[pos])
	}

	// mod normally
	return checksum % n
}

// converts a string to int or returns 0 if it could not be parsed
func int_conv(b []byte) int {
	i, _ := strconv.Atoi(string(b))
	return i
}