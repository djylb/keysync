package keystream

import (
	"errors"
	"io"
	"testing"
	"time"
)

// Topic and key can contain arbitrary bytes. A newer stream takes ownership
// before the old reader's cancellation is delivered.
func TestReplacedGeneration(t *testing.T) {
	var r Receiver[string, int]
	var cancelled bool
	first := r.Begin(func() { cancelled = true })
	put := func(s *Stream[string, int], topic, key string) {
		t.Helper()
		err := s.Apply(Record[string, int]{Topic: topic, Key: []byte(key), Body: []byte("v")}, false)
		if err != nil {
			t.Fatal(err)
		}
	}
	put(first, "a\x00", "b")
	put(first, "a", "\x00b")
	next := r.Begin(nil)
	if !cancelled {
		t.Fatal("old reader still active")
	}
	if err := first.Apply(Record[string, int]{}, true); !errors.Is(err, ErrReplaced) {
		t.Fatalf("old synced: %v", err)
	}
	if err := first.End(nil); !errors.Is(err, ErrReplaced) {
		t.Fatalf("old FIN: %v", err)
	}
	put(next, "a", "\x00b")
	if len(r.Records()) != 2 {
		t.Fatal("incomplete replay dropped a key")
	}
	if err := next.Apply(Record[string, int]{}, true); err != nil {
		t.Fatal(err)
	}
	if _, ok := r.Get("a\x00", []byte("b")); ok {
		t.Fatal("omitted key kept after synced")
	}
	if _, ok := r.Get("a", []byte("\x00b")); !ok {
		t.Fatal("repeated key dropped")
	}
	if err := next.End(nil); err != nil {
		t.Fatal(err)
	}
}

func TestReceiverOwnsAppliedBytes(t *testing.T) {
	type record = Record[int, string]
	var r Receiver[int, string]
	var changes, refreshes []record
	r.OnChange = func(rec record) {
		changes = append(changes, rec)
		// Reading state from a callback must be safe.
		if body, ok := r.Get(rec.Topic, rec.Key); !ok || string(body) != string(rec.Body) {
			t.Fatalf("state at callback = %q, %t", body, ok)
		}
	}
	r.OnRefresh = func(rec record) { refreshes = append(refreshes, rec) }
	cancelled := false
	s := r.Begin(func() { cancelled = true })
	key, body := []byte("key"), []byte("one")
	rec := record{Origin: "peer", Topic: 7, Key: key, Body: body, Received: time.Unix(1, 0)}
	if err := s.Apply(rec, false); err != nil {
		t.Fatal(err)
	}
	key[0], body[0] = 'x', 'x'
	stored, ok := r.Get(7, []byte("key"))
	if !ok || string(stored) != "one" || len(changes) != 1 ||
		string(changes[0].Key) != "key" || string(changes[0].Body) != "one" {
		t.Fatalf("after input reuse: Get = %q, %t; changes = %+v", stored, ok, changes)
	}

	key[0], body[0] = 'k', 'o'
	rec.Received = time.Unix(2, 0)
	if err := s.Apply(rec, false); err != nil {
		t.Fatal(err)
	}
	if len(changes) != 1 || len(refreshes) != 1 || refreshes[0].Received != changes[0].Received {
		t.Fatalf("repeat put: changes = %+v, refreshes = %+v", changes, refreshes)
	}

	gone := r.Close()
	if !cancelled || len(gone) != 1 || !gone[0].Gone || string(gone[0].Key) != "key" ||
		len(r.Records()) != 0 || len(changes) != 1 {
		t.Fatalf("close: cancelled = %t, gone = %+v, changes = %+v", cancelled, gone, changes)
	}
	if err := s.End(io.EOF); !errors.Is(err, ErrReplaced) {
		t.Fatalf("closed stream End = %v", err)
	}
	if err := r.Begin(nil).End(io.EOF); err != nil {
		t.Fatalf("new stream End = %v", err)
	}
}
