package keystream

import (
	"container/list"
	"errors"
	"io"
	"sync"
	"time"
)

// ErrReplaced ends reception on a stream a newer one replaced.
var ErrReplaced = errors.New("keystream: replaced by a newer stream")

// ErrLimit reports a new key beyond the per-topic limit. The update is
// incomplete: end the stream, and make the limit fit what the sender holds
// before opening another.
var ErrLimit = errors.New("keystream: topic key limit exceeded")

// Receiver tracks one sender across successive streams. Its zero value is
// ready to use. Configure its fields before use and do not copy it after use.
// Receiver methods are safe to call concurrently. Change and refresh
// callbacks run serially in application order, outside the lock. They may
// call receiver methods and must treat record slices as read-only.
// A panic or Goexit propagates to the caller. The next successful Apply
// delivers remaining callbacks in order without retrying the interrupted one.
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

	// MaxKeys limits visible keys per topic and separately limits keys in
	// an incoming snapshot. When old keys fill a topic, new ones wait for the
	// first synced mark. Nonpositive values are unlimited.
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
	seen     map[key[T]]*list.Element // nil for visible keys, list entry for staged puts
	count    map[T]int
	pending  list.List
	gen      uint64
}

// Begin replaces the active stream and interrupts its reader outside the lock.
func (r *Receiver[T, O]) Begin(cancel func()) *Stream[T, O] {
	r.mu.Lock()
	old := r.cur
	r.cur, r.gen = cancel, r.gen+1
	gen, size := r.gen, len(r.state)
	if r.state == nil {
		r.state, r.count = map[key[T]]Record[T, O]{}, map[T]int{}
	}
	r.mu.Unlock()
	if old != nil {
		old() // outside the lock; its reader sees the generation change
	}
	s := &Stream[T, O]{receiver: r, gen: gen, seen: make(map[key[T]]*list.Element, size)}
	if r.MaxKeys > 0 {
		s.count = make(map[T]int)
	}
	return s
}

// Apply processes a record, copying any key and body retained in the state.
// The first synced mark removes keys omitted from this stream's replay.
// If old keys fill the topic, new keys wait for this mark, coalescing
// repeated puts. Exceeding MaxKeys within the replay or later in the live
// state returns ErrLimit without applying the excess key.
// The owner calls Apply serially and may reuse its buffers after it returns.
func (s *Stream[T, O]) Apply(rec Record[T, O], synced bool) error {
	r := s.receiver
	if r.Now != nil {
		rec.Received = r.Now()
	}
	accepted := synced || r.Accept == nil || r.Accept(rec)
	r.mu.Lock()
	if r.gen != s.gen {
		r.mu.Unlock()
		return ErrReplaced
	}
	if synced {
		s.finishReplay(rec.Origin)
	} else if accepted {
		if err := s.apply(rec); err != nil {
			r.mu.Unlock()
			return err
		}
	}
	r.deliver()
	return nil
}

// apply tracks only live replay keys. An old snapshot may still occupy
// every visible slot until the marker identifies which keys are obsolete.
func (s *Stream[T, O]) apply(rec Record[T, O]) error {
	r, k := s.receiver, rec.id()
	switch {
	case s.seen == nil:
		if !rec.Gone && r.full(k) {
			return ErrLimit
		}
	case rec.Gone:
		if elem, seen := s.seen[k]; seen {
			delete(s.seen, k)
			if s.count != nil {
				decrement(s.count, rec.Topic)
			}
			if elem != nil {
				s.pending.Remove(elem)
				return nil
			}
		}
	default:
		return s.replayPut(k, rec)
	}
	r.apply(k, rec)
	return nil
}

func (s *Stream[T, O]) replayPut(k key[T], rec Record[T, O]) error {
	r := s.receiver
	elem, seen := s.seen[k]
	if !seen && s.count != nil {
		if s.count[rec.Topic] >= r.MaxKeys {
			return ErrLimit
		}
		s.count[rec.Topic]++
	}
	switch {
	case elem != nil:
		elem.Value = rec.clone()
		return nil
	case !seen && r.full(k):
		s.seen[k] = s.pending.PushBack(rec.clone())
		return nil
	case !seen:
		s.seen[k] = nil
	}
	r.apply(k, rec)
	return nil
}

func (r *Receiver[T, O]) full(k key[T]) bool {
	if r.MaxKeys <= 0 || r.count[k.topic] < r.MaxKeys {
		return false
	}
	_, had := r.state[k]
	return !had
}

func decrement[T comparable](counts map[T]int, topic T) {
	counts[topic]--
	if counts[topic] == 0 {
		delete(counts, topic)
	}
}

// finishReplay removes keys omitted from the first replay (s.receiver.mu held).
func (s *Stream[T, O]) finishReplay(origin O) {
	if s.seen == nil {
		return
	}
	for k, old := range s.receiver.state {
		if _, seen := s.seen[k]; !seen {
			s.receiver.drop(k, old, origin)
		}
	}
	for elem := s.pending.Front(); elem != nil; elem = elem.Next() {
		rec, _ := elem.Value.(Record[T, O])
		s.receiver.insert(rec.id(), rec)
	}
	s.clearReplay()
}

func (s *Stream[T, O]) clearReplay() {
	s.pending.Init()
	s.seen, s.count = nil, nil
}

// End detaches the current reader, preserving its state for the next Begin.
// Puts still waiting for the first synced mark are discarded; changes already
// applied to visible keys remain.
// It treats EOF as a clean end and returns ErrReplaced for a superseded stream.
func (s *Stream[T, O]) End(err error) error {
	r := s.receiver
	r.mu.Lock()
	s.clearReplay()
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

// deliver starts with r.mu held and releases it before returning.
// Transfer one notification at a time. The uncalled tail stays ahead of
// reentrant updates and Close can discard it even during a callback.
func (r *Receiver[T, O]) deliver() {
	if r.busy || len(r.queue) == 0 {
		r.mu.Unlock()
		return
	}
	r.busy = true
	defer func() {
		r.busy = false
		r.mu.Unlock()
	}()
	for len(r.queue) > 0 {
		d := r.queue[0]
		r.queue[0] = delivery[T, O]{}
		r.queue = r.queue[1:]
		if len(r.queue) == 0 {
			r.queue = nil
		}
		r.notify(d)
	}
}

// notify restores the lock even when a callback unwinds the dispatcher.
func (r *Receiver[T, O]) notify(d delivery[T, O]) {
	r.mu.Unlock()
	defer r.mu.Lock()
	if d.refresh {
		r.OnRefresh(d.rec)
	} else {
		r.OnChange(d.rec)
	}
}

// apply sets one record (r.mu held).
func (r *Receiver[T, O]) apply(k key[T], rec Record[T, O]) {
	old, had := r.state[k]
	if rec.Gone {
		if had {
			r.drop(k, old, rec.Origin)
		}
		return
	}
	if !had {
		r.insert(k, rec.clone())
		return
	}
	if old.Origin == rec.Origin && string(old.Body) == string(rec.Body) {
		if r.OnRefresh != nil {
			r.queue = append(r.queue, delivery[T, O]{rec: old, refresh: true})
		}
		return
	}
	r.store(k, rec.clone())
}

func (r *Receiver[T, O]) insert(k key[T], rec Record[T, O]) {
	r.count[rec.Topic]++
	r.store(k, rec)
}

func (r *Receiver[T, O]) store(k key[T], rec Record[T, O]) {
	r.state[k] = rec
	if r.OnChange != nil {
		r.queue = append(r.queue, delivery[T, O]{rec: rec})
	}
}

// drop removes one key (r.mu held).
func (r *Receiver[T, O]) drop(k key[T], old Record[T, O], origin O) {
	delete(r.state, k)
	decrement(r.count, old.Topic)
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
// pending notifications still in the queue. A callback already dispatched
// can finish after Close returns. A later Begin starts
// with an empty state.
func (r *Receiver[T, O]) Close() []Record[T, O] {
	r.mu.Lock()
	cur := r.cur
	r.cur = nil
	r.gen++
	r.queue = nil
	gone := make([]Record[T, O], 0, len(r.state))
	for _, old := range r.state {
		gone = append(gone, Record[T, O]{Topic: old.Topic, Key: old.Key, Gone: true})
	}
	r.state, r.count = nil, nil
	r.mu.Unlock()
	if cur != nil {
		cur()
	}
	return gone
}
