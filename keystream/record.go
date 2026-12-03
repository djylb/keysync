// Package keystream synchronizes an ordered snapshot of keyed records and its
// subsequent changes. The host supplies record framing and stream ownership.
package keystream

import "time"

// Record holds the current state of (Topic, Key). Gone marks a deletion.
type Record[T, O comparable] struct {
	// Origin identifies the source. Received is local receipt metadata.
	// The host supplies the wire encoding.
	Origin   O
	Received time.Time
	Key      []byte
	Body     []byte
	Topic    T
	Gone     bool
}

// key keeps topic and key boundaries independent of their wire encoding.
type key[T comparable] struct {
	topic T
	key   string
}

func (r Record[T, O]) id() key[T] { return key[T]{r.Topic, string(r.Key)} }
