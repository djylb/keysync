package keystream

import (
	"cmp"
	"context"
	"io"
	"slices"
	"sync"
	"time"

	"github.com/djylb/timeshim"
)

// Sender publishes keyed records in the order their keys were first put.
// Updating a key keeps its place. Reinserting a deleted key gives it a new
// place. Pending changes to the same key coalesce.
// Construct a Sender with NewSender. Put, PutCurrent, Delete and Reset may
// run concurrently with one Run call. A Sender must not be copied.
type Sender[T, O comparable] struct {
	// Stale, if set before Run, tells whether Reset should reopen the active
	// stream. When nil, every reset observed on an active stream reopens it.
	Stale func() bool

	appendRecord func([]byte, Record[T, O]) []byte
	state        map[key[T]]placed[T, O] // key → current record
	dirty        map[key[T]]placed[T, O] // key → last Put/Delete (Gone for deletes)
	wake         chan struct{}
	reset        chan struct{} // Reset: end the current stream, reopen at once
	synced       []byte
	mu           sync.Mutex
	next         uint64 // the place of the next new key
}

// placed is a record with its key's place in the sending order.
type placed[T, O comparable] struct {
	current func() []byte
	Record[T, O]
	at uint64
}

// NewSender copies synced, the host's end-of-snapshot frame. On each
// transmission appendRecord appends a frame to its first argument. It must
// treat the record's key and body as read-only.
func NewSender[T, O comparable](appendRecord func([]byte, Record[T, O]) []byte, synced []byte) *Sender[T, O] {
	return &Sender[T, O]{appendRecord: appendRecord, synced: slices.Clone(synced),
		state: make(map[key[T]]placed[T, O]), dirty: make(map[key[T]]placed[T, O]),
		wake: make(chan struct{}, 1), reset: make(chan struct{}, 1)}
}

// Put copies k and body into the snapshot. The caller can reuse both on return.
func (s *Sender[T, O]) Put(topic T, k, body []byte) {
	s.PutCurrent(topic, k, body, nil)
}

// PutCurrent copies k and body like Put. When current is non-nil, Run calls
// it outside the sender lock to obtain the body for each transmission,
// including replays. It must return promptly and its result must remain
// stable while the encoder reads it.
func (s *Sender[T, O]) PutCurrent(topic T, k, body []byte, current func() []byte) {
	r := Record[T, O]{Topic: topic, Key: slices.Clone(k), Body: slices.Clone(body)}
	id := r.id()
	s.mu.Lock()
	p, ok := s.state[id]
	if !ok {
		s.next++
		p.at = s.next
	}
	p.Record, p.current = r, current
	s.state[id], s.dirty[id] = p, p
	s.mu.Unlock()
	s.poke()
}

// Delete removes (topic, key).
func (s *Sender[T, O]) Delete(topic T, key []byte) {
	r := Record[T, O]{Topic: topic, Key: append([]byte(nil), key...), Gone: true}
	id := r.id()
	s.mu.Lock()
	if p, ok := s.state[id]; ok {
		delete(s.state, id)
		s.dirty[id] = placed[T, O]{Record: r, at: p.at}
	}
	s.mu.Unlock()
	s.poke()
}

// appendPlaced encodes a captured batch outside the sender lock.
func (s *Sender[T, O]) appendPlaced(ctx context.Context, b []byte, ps []placed[T, O]) []byte {
	slices.SortFunc(ps, func(x, y placed[T, O]) int { return cmp.Compare(x.at, y.at) })
	for _, p := range ps {
		if ctx.Err() != nil {
			return nil
		}
		if p.current != nil {
			p.Body = p.current()
		}
		b = s.appendRecord(b, p.Record)
	}
	return b
}

// Reset requests a reopen of a stale stream or interrupts a retry delay.
// It never blocks. Multiple pending requests coalesce.
func (s *Sender[T, O]) Reset() {
	select {
	case s.reset <- struct{}{}:
	default:
	}
}

func (s *Sender[T, O]) poke() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// Backoff controls the delay between connection attempts. Run calls its
// methods serially. Implementations may sample current settings in Next.
type Backoff interface {
	Next() time.Duration
	Reset()
}

// Run publishes a full snapshot on each open, followed by the dirty records.
// It calls the release function of each successful open when serving ends.
// Failed opens and writes use bo, which resets after a steadyAfter interval.
// Supply a non-nil clock and a backoff for this run. For prompt shutdown, the
// host must arrange for open and blocked writes to return on cancellation.
func (s *Sender[T, O]) Run(ctx context.Context, clock timeshim.Clock, bo Backoff, steadyAfter time.Duration, open func(context.Context) (io.Writer, func(), error)) {
	wait := time.Duration(0)
	for ctx.Err() == nil {
		if wait > 0 {
			s.wait(ctx, clock, wait)
		}
		if ctx.Err() != nil {
			return
		}
		start := clock.Now()
		if st, release, err := open(ctx); err == nil {
			reset := s.serve(ctx, st, release)
			if reset {
				bo.Reset()
				wait = 0
				continue
			}
		}
		if ctx.Err() != nil {
			return
		}
		if timeshim.Since(clock, start) >= steadyAfter {
			bo.Reset() // a stream that held starts the backoff over
		}
		wait = bo.Next()
	}
}

func (s *Sender[T, O]) wait(ctx context.Context, clock timeshim.Clock, delay time.Duration) {
	t := timeshim.NewTimer(clock, delay)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	case <-s.reset:
	}
}

// capture copies a batch while holding the sender lock.
func capture[T, O comparable](records map[key[T]]placed[T, O]) []placed[T, O] {
	batch := make([]placed[T, O], 0, len(records))
	for _, p := range records {
		batch = append(batch, p)
	}
	return batch
}

// serve writes the snapshot, its end marker and subsequent changes.
// It reports whether a reset requested the next open.
func (s *Sender[T, O]) serve(ctx context.Context, st io.Writer, release func()) bool {
	defer release()
	s.mu.Lock()
	clear(s.dirty)
	ps := capture(s.state)
	s.mu.Unlock()
	b := s.appendPlaced(ctx, nil, ps)
	b = append(b, s.synced...)
	for ctx.Err() == nil {
		if len(b) > 0 { // a wake whose changes the full state carried already
			if n, err := st.Write(b); err != nil || n != len(b) {
				return false
			}
		}
		select {
		case <-ctx.Done():
			return false
		case <-s.reset:
			if s.Stale == nil || s.Stale() {
				return true
			}
			b = b[:0]
			continue // the stream is on the current session already
		case <-s.wake:
		}
		s.mu.Lock()
		ps = capture(s.dirty)
		clear(s.dirty)
		s.mu.Unlock()
		b = s.appendPlaced(ctx, b[:0], ps)
	}
	return false
}
