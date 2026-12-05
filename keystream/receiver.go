package keystream

import (
	"errors"
	"io"
	"sync"
	"time"
)

// ErrReplaced ends reception on a stream a newer one replaced.
var ErrReplaced = errors.New("report: replaced by a newer stream")

// Receiver tracks one sender across successive streams. Its zero value is
// ready to use. Configure its fields before use and do not copy it after use.
// Receiver methods are safe to call concurrently. Change and refresh
// callbacks run serially in application order, outside the lock. They may
// call receiver methods and must treat record slices as read-only.
type Receiver[T, O comparable] struct {
	// Now, when set, supplies Received for each incoming record. Now and
	// Accept may be called concurrently by overlapping readers.
	Now func() time.Time
	// OnChange receives applied changes, including Gone records for removals
	// by Apply. Close returns its removals directly.
	OnChange func(Record[T, O])
	// OnRefresh receives the stored record, including its original Received
	// value, when an accepted put repeats both its origin and its body.
	OnRefresh func(Record[T, O])
	// Accept filters records before applying them; nil accepts all. Called
	// before the record is applied, outside the lock.
	Accept func(Record[T, O]) bool

	cur   func()
	state map[key[T]]Record[T, O]
	count map[T]int
	// queue is the changes not yet delivered; busy: a goroutine delivers.
	queue []delivery[T, O]

	// MaxKeys limits stored keys per topic. Nonpositive values are unlimited.
	MaxKeys int
	mu      sync.Mutex // the state, the current stream and the queue
	gen     uint64
	busy    bool
}

// delivery is one queued callback: a change or (refresh) a refresh.
type delivery[T, O comparable] struct {
	rec     Record[T, O]
	refresh bool
}

// Stream tracks the keys repeated by one reader until the first synced mark.
// Its owner calls Apply in stream order and End when the reader finishes.
type Stream[T, O comparable] struct {
	receiver *Receiver[T, O]
	seen     map[key[T]]bool
	gen      uint64
}

// Begin replaces the active stream and interrupts its reader outside the lock.
func (r *Receiver[T, O]) Begin(cancel func()) *Stream[T, O] {
	r.mu.Lock()
	old := r.cur
	r.cur, r.gen = cancel, r.gen+1
	gen := r.gen
	if r.state == nil {
		r.state, r.count = map[key[T]]Record[T, O]{}, map[T]int{}
	}
	r.mu.Unlock()
	if old != nil {
		old() // outside the lock; its reader sees the generation change
	}
	return &Stream[T, O]{receiver: r, gen: gen, seen: make(map[key[T]]bool)}
}

// Apply processes a record, copying any key and body retained in the state.
// The first synced mark removes keys omitted from this stream's replay.
// The owner calls Apply serially and may reuse its buffers after it returns.
func (s *Stream[T, O]) Apply(rec Record[T, O], synced bool) error {
	r := s.receiver
	if r.Now != nil {
		rec.Received = r.Now()
	}
	if !synced && r.Accept != nil && !r.Accept(rec) {
		return nil
	}
	r.mu.Lock()
	if r.gen != s.gen {
		r.mu.Unlock()
		return ErrReplaced
	}
	if synced {
		s.finishReplay(rec.Origin)
	} else {
		if s.seen != nil {
			s.seen[rec.id()] = true
		}
		r.apply(rec)
	}
	r.deliver()
	return nil
}

// finishReplay removes keys omitted from the first replay (s.receiver.mu held).
func (s *Stream[T, O]) finishReplay(origin O) {
	if s.seen == nil {
		return
	}
	for k, old := range s.receiver.state {
		if !s.seen[k] {
			s.receiver.drop(k, old, origin)
		}
	}
	s.seen = nil
}

// End detaches the current reader, preserving its state for the next Begin.
// It treats EOF as a clean end and returns ErrReplaced for a superseded stream.
func (s *Stream[T, O]) End(err error) error {
	r := s.receiver
	r.mu.Lock()
	if r.gen == s.gen {
		r.cur = nil
	} else {
		err = ErrReplaced
	}
	r.mu.Unlock()
	if errors.Is(err, io.EOF) {
		err = nil
	}
	return err
}

// deliver hands the queue to the callbacks; called with r.mu held, returns
// with it released. Only one goroutine delivers: another one that queued
// meanwhile leaves its changes to it.
func (r *Receiver[T, O]) deliver() {
	if r.busy {
		r.mu.Unlock()
		return
	}
	r.busy = true
	for len(r.queue) > 0 {
		q := r.queue
		r.queue = nil
		r.mu.Unlock()
		for _, d := range q {
			switch {
			case d.refresh:
				r.OnRefresh(d.rec)
			case r.OnChange != nil:
				r.OnChange(d.rec)
			}
		}
		r.mu.Lock()
	}
	r.busy = false
	r.mu.Unlock()
}

// apply sets one record (r.mu held).
func (r *Receiver[T, O]) apply(rec Record[T, O]) {
	k := rec.id()
	old, had := r.state[k]
	if rec.Gone {
		if had {
			r.drop(k, old, rec.Origin)
		}
		return
	}
	if !had {
		if r.MaxKeys > 0 && r.count[rec.Topic] >= r.MaxKeys {
			return
		}
		r.count[rec.Topic]++
	} else if old.Origin == rec.Origin && string(old.Body) == string(rec.Body) {
		if r.OnRefresh != nil {
			r.queue = append(r.queue, delivery[T, O]{rec: old, refresh: true})
		}
		return
	}
	rec.Key, rec.Body = append([]byte(nil), rec.Key...), append([]byte(nil), rec.Body...)
	r.state[k] = rec
	if r.OnChange != nil {
		r.queue = append(r.queue, delivery[T, O]{rec: rec})
	}
}

// drop removes one key (r.mu held).
func (r *Receiver[T, O]) drop(k key[T], old Record[T, O], origin O) {
	delete(r.state, k)
	r.count[old.Topic]--
	if r.OnChange != nil {
		r.queue = append(r.queue, delivery[T, O]{rec: Record[T, O]{Origin: origin, Topic: old.Topic, Key: old.Key, Gone: true}})
	}
}

// Get returns the stored body of (topic, key). The slice is read-only.
func (r *Receiver[T, O]) Get(topic T, key []byte) ([]byte, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	rec, ok := r.state[Record[T, O]{Topic: topic, Key: key}.id()]
	return rec.Body, ok
}

// Records returns a snapshot in unspecified order. The returned slice is
// independent, but each record's key and body are shared and read-only.
func (r *Receiver[T, O]) Records() []Record[T, O] {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]Record[T, O], 0, len(r.state))
	for _, rec := range r.state {
		out = append(out, rec)
	}
	return out
}

// Close invalidates the current stream, cancels its reader and clears the
// state. It returns the removed keys as read-only Gone records. It discards
// pending notifications still in the queue. A batch already handed to the
// callback dispatcher can finish after Close returns. A later Begin starts
// with an empty state.
func (r *Receiver[T, O]) Close() []Record[T, O] {
	r.mu.Lock()
	cur := r.cur
	r.cur = nil
	r.gen++
	r.queue = nil
	gone := make([]Record[T, O], 0, len(r.state))
	for k, old := range r.state {
		delete(r.state, k)
		r.count[old.Topic]--
		gone = append(gone, Record[T, O]{Topic: old.Topic, Key: old.Key, Gone: true})
	}
	r.mu.Unlock()
	if cur != nil {
		cur()
	}
	return gone
}
