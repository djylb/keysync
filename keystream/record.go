// Package keystream synchronizes an ordered snapshot of keyed records and its
// subsequent changes. The host supplies record framing and stream ownership.
package keystream

import "time"

// Record holds the current state of (Topic, Key). Gone marks a deletion.
// The host supplies the wire encoding.
type Record[T, O comparable] struct {
	// Received is local receipt metadata.
	Received time.Time
	// Origin identifies the source.
	Origin O
	Topic  T
	Key    []byte
	Body   []byte
	Gone   bool
}

// key keeps topic and key boundaries independent of their wire encoding.
type key[T comparable] struct {
	topic T
	key   string
}

func (r Record[T, O]) id() key[T] { return key[T]{r.Topic, string(r.Key)} }

func (r Record[T, O]) clone() Record[T, O] {
	r.Key, r.Body = append([]byte(nil), r.Key...), append([]byte(nil), r.Body...)
	return r
}
