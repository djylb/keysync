package keystream_test

import (
	"errors"
	"io"
	"runtime"
	"testing"
	"time"

	"github.com/djylb/keysync/keystream"
)

// Topic and key can contain arbitrary bytes. A newer stream takes ownership
// before the old reader's cancellation is delivered.
func TestReplacedGeneration(t *testing.T) {
	t.Parallel()
	var r keystream.Receiver[string, int]
	var cancelled bool
	first := r.Begin(func() { cancelled = true })
	put := func(s *keystream.Stream[string, int], topic, key string) {
		t.Helper()
		err := s.Apply(keystream.Record[string, int]{Topic: topic, Key: []byte(key), Body: []byte("v")}, false)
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
	if err := first.Apply(keystream.Record[string, int]{}, true); !errors.Is(err, keystream.ErrReplaced) {
		t.Fatalf("old synced: %v", err)
	}
	if err := first.End(nil); !errors.Is(err, keystream.ErrReplaced) {
		t.Fatalf("old FIN: %v", err)
	}
	put(next, "a", "\x00b")
	if len(r.Records()) != 2 {
		t.Fatal("incomplete replay dropped a key")
	}
	if err := next.Apply(keystream.Record[string, int]{}, true); err != nil {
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
	t.Parallel()
	type record = keystream.Record[int, string]
	var r keystream.Receiver[int, string]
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
	checkAppliedBytes(t, &r, changes)

	key[0], body[0] = 'k', 'o'
	rec.Received = time.Unix(2, 0)
	if err := s.Apply(rec, false); err != nil {
		t.Fatal(err)
	}
	if len(changes) != 1 || len(refreshes) != 1 || refreshes[0].Received != changes[0].Received {
		t.Fatalf("repeat put: changes = %+v, refreshes = %+v", changes, refreshes)
	}

	gone := r.Close()
	if !cancelled || len(changes) != 1 {
		t.Fatalf("close: cancelled = %t, gone = %+v, changes = %+v", cancelled, gone, changes)
	}
	checkClosedReceiver(t, &r, s, gone)
}

func checkAppliedBytes(t *testing.T, r *keystream.Receiver[int, string], changes []keystream.Record[int, string]) {
	t.Helper()
	stored, ok := r.Get(7, []byte("key"))
	if !ok || string(stored) != "one" || len(changes) != 1 ||
		string(changes[0].Key) != "key" || string(changes[0].Body) != "one" {
		t.Fatalf("after input reuse: Get = %q, %t; changes = %+v", stored, ok, changes)
	}
}

func checkClosedReceiver(t *testing.T, r *keystream.Receiver[int, string], s *keystream.Stream[int, string], gone []keystream.Record[int, string]) {
	t.Helper()
	if len(gone) != 1 || !gone[0].Gone || string(gone[0].Key) != "key" || len(r.Records()) != 0 {
		t.Fatalf("close: gone = %+v, remaining = %+v", gone, r.Records())
	}
	if err := s.End(io.EOF); !errors.Is(err, keystream.ErrReplaced) {
		t.Fatalf("closed stream End = %v", err)
	}
	if err := r.Begin(nil).End(io.EOF); err != nil {
		t.Fatalf("new stream End = %v", err)
	}
}

func TestReplayAtCapacity(t *testing.T) {
	t.Parallel()
	type record = keystream.Record[int, int]
	r := keystream.Receiver[int, int]{MaxKeys: 1}
	var changes []record
	r.OnChange = func(rec record) { changes = append(changes, rec) }
	old := r.Begin(nil)
	if err := old.Apply(record{Key: []byte("old")}, false); err != nil {
		t.Fatal(err)
	}
	s := r.Begin(nil)
	rec := record{Key: []byte("new"), Body: []byte("first")}
	if err := s.Apply(rec, false); err != nil {
		t.Fatal(err)
	}
	rec.Body = []byte("last")
	if err := s.Apply(rec, false); err != nil {
		t.Fatal(err)
	}
	rec.Key[0], rec.Body[0] = 'x', 'x'
	if _, ok := r.Get(0, []byte("old")); !ok || len(r.Records()) != 1 {
		t.Fatal("incomplete replay displaced old state or exceeded capacity")
	}
	if err := s.Apply(record{}, true); err != nil {
		t.Fatal(err)
	}
	checkReplacement(t, &r, changes)
}

func checkReplacement(t *testing.T, r *keystream.Receiver[int, int], changes []keystream.Record[int, int]) {
	t.Helper()
	if body, ok := r.Get(0, []byte("new")); !ok || string(body) != "last" || len(r.Records()) != 1 {
		t.Fatalf("replacement snapshot = %+v", r.Records())
	}
	if len(changes) != 3 || !changes[1].Gone || string(changes[2].Key) != "new" {
		t.Fatalf("changes = %+v", changes)
	}
}

func TestReplacedDuringFilter(t *testing.T) {
	t.Parallel()
	type record = keystream.Record[int, int]
	var r keystream.Receiver[int, int]
	r.Accept = func(record) bool {
		r.Begin(nil)
		return false
	}
	if err := r.Begin(nil).Apply(record{}, false); !errors.Is(err, keystream.ErrReplaced) {
		t.Fatalf("replaced stream returned %v", err)
	}
}

func TestKeyLimitReportsOverflow(t *testing.T) {
	t.Parallel()
	type record = keystream.Record[int, int]
	r := keystream.Receiver[int, int]{MaxKeys: 1}
	s := r.Begin(nil)
	if err := s.Apply(record{}, false); err != nil {
		t.Fatal(err)
	}
	if err := s.Apply(record{Key: []byte("excess")}, false); !errors.Is(err, keystream.ErrLimit) {
		t.Error("accepted excess replay key")
	}
	if err := s.Apply(record{}, true); err != nil {
		t.Fatal(err)
	}
	if err := s.Apply(record{Key: []byte("excess")}, false); !errors.Is(err, keystream.ErrLimit) {
		t.Error("accepted excess live key")
	}
}

func BenchmarkReceiverReplay(b *testing.B) {
	type record = keystream.Record[int, int]
	r := keystream.Receiver[int, int]{MaxKeys: 100}
	keys := make([]record, r.MaxKeys)
	for i := range keys {
		keys[i].Key = []byte{byte(i)}
	}
	b.ReportAllocs()
	for b.Loop() {
		s := r.Begin(nil)
		for _, rec := range keys {
			if err := s.Apply(rec, false); err != nil {
				b.Fatal(err)
			}
		}
		if err := s.Apply(record{}, true); err != nil {
			b.Fatal(err)
		}
	}
}

func FuzzReplay(f *testing.F) {
	f.Add([]byte{3, 4, 5, 6, 0x84, 6})
	f.Add([]byte{0x80, 0x81, 0x82})
	f.Add([]byte{0, 1, 2, 3, 4, 5, 6, 7})
	f.Add([]byte{2, 2, 3, 3, 3, 4, 4, 5})
	f.Fuzz(func(t *testing.T, ops []byte) {
		const limit = 3
		type record = keystream.Record[int, int]
		r := keystream.Receiver[int, int]{MaxKeys: limit}
		old := r.Begin(nil)
		for k := range byte(limit) {
			if err := old.Apply(record{Key: []byte{k}}, false); err != nil {
				t.Fatal(err)
			}
		}

		for {
			s := r.Begin(nil)
			want := make(map[byte]byte)
			n := min(len(ops), 4)
			for _, op := range ops[:n] {
				applyOp(t, s, want, limit, op)
			}
			if err := s.Apply(record{}, true); err != nil {
				t.Fatal(err)
			}
			checkReplay(t, &r, want)
			ops = ops[n:]
			if len(ops) == 0 {
				break
			}
		}
	})
}

func applyOp(t *testing.T, s *keystream.Stream[int, int], want map[byte]byte, limit int, op byte) {
	t.Helper()
	type record = keystream.Record[int, int]
	k := op & 7
	rec := record{Key: []byte{k}, Body: []byte{op}, Gone: op >= 128}
	_, existed := want[k]
	err := s.Apply(rec, false)
	switch {
	case !rec.Gone && !existed && len(want) == limit:
		if !errors.Is(err, keystream.ErrLimit) {
			t.Fatalf("excess key %d returned %v", k, err)
		}
	case err != nil:
		t.Fatal(err)
	case rec.Gone:
		delete(want, k)
	default:
		want[k] = op
	}
}

func checkReplay(t *testing.T, r *keystream.Receiver[int, int], want map[byte]byte) {
	t.Helper()
	if len(r.Records()) != len(want) {
		t.Fatalf("records = %+v, want %v", r.Records(), want)
	}
	for k, value := range want {
		if got, ok := r.Get(0, []byte{k}); !ok || len(got) != 1 || got[0] != value {
			t.Fatalf("key %d = %v, want %d", k, got, value)
		}
	}
}

func TestReceiverAfterCallbackPanic(t *testing.T) {
	t.Parallel()
	type record = keystream.Record[int, int]
	var r keystream.Receiver[int, int]
	calls := 0
	r.OnChange = func(record) {
		calls++
		if calls == 1 {
			panic("callback")
		}
	}
	func() {
		defer func() {
			if recover() != "callback" {
				t.Fatal("expected callback panic")
			}
		}()
		if err := r.Begin(nil).Apply(record{}, false); err != nil {
			t.Fatal(err)
		}
	}()
	r.Close()
	if err := r.Begin(nil).Apply(record{}, false); err != nil {
		t.Fatal(err)
	}
	if calls != 2 {
		t.Fatalf("callbacks after restart: %d", calls)
	}
}

const closeDuringCallback = "close"
const exitCallback = "goexit"

func TestCallbackUnwind(t *testing.T) {
	t.Parallel()
	for _, exit := range []string{"panic", exitCallback, closeDuringCallback} {
		t.Run(exit, func(t *testing.T) {
			t.Parallel()
			testCallbackExit(t, exit)
		})
	}
}

func testCallbackExit(t *testing.T, exit string) {
	t.Helper()
	type record = keystream.Record[int, int]
	var r keystream.Receiver[int, int]
	s := r.Begin(nil)
	put := func(key string) {
		if err := s.Apply(record{Key: []byte(key)}, false); err != nil {
			t.Error(err)
		}
	}
	var got []record
	r.OnChange = func(rec record) {
		if !rec.Gone && len(got) == 0 {
			return
		}
		got = append(got, rec)
		if len(got) != 1 {
			return
		}
		if exit == closeDuringCallback {
			r.Close()
			s = r.Begin(nil)
		}
		put("nested")
		if exit == exitCallback {
			runtime.Goexit()
		}
		panic("callback")
	}
	put("a")
	put("b")
	s = r.Begin(nil)
	unwindRemoval(t, s, exit)
	put("after")
	checkDeliveries(t, got, exit)
}

func unwindRemoval(t *testing.T, s *keystream.Stream[int, int], exit string) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer func() {
			v := recover()
			if (exit == exitCallback && v != nil) || (exit != exitCallback && v != "callback") {
				t.Error(v)
			}
		}()
		if err := s.Apply(keystream.Record[int, int]{}, true); err != nil {
			t.Error(err)
		}
		t.Error("callback returned")
	}()
	<-done
}

func checkDeliveries(t *testing.T, got []keystream.Record[int, int], exit string) {
	t.Helper()
	removals := 2
	if exit == closeDuringCallback {
		removals = 1
	}
	if len(got) != removals+2 || !got[0].Gone || string(got[removals].Key) != "nested" || string(got[removals+1].Key) != "after" {
		t.Fatalf("deliveries: %+v", got)
	}
	if removals == 2 && (!got[1].Gone || string(got[0].Key) == string(got[1].Key)) {
		t.Fatal("repeated or missing removal")
	}
}
func TestInterruptedReplayAtCapacity(t *testing.T) {
	t.Parallel()
	type record = keystream.Record[int, int]
	r := keystream.Receiver[int, int]{MaxKeys: 1}
	s := r.Begin(nil)
	if err := s.Apply(record{Key: []byte("old")}, false); err != nil {
		t.Fatal(err)
	}
	if err := s.Apply(record{}, true); err != nil {
		t.Fatal(err)
	}
	for i := range byte(8) {
		s = r.Begin(nil)
		if err := s.Apply(record{Key: []byte{i}}, false); err != nil {
			t.Fatal(err)
		}
		if err := s.End(nil); err != nil {
			t.Fatal(err)
		}
		if _, ok := r.Get(0, []byte("old")); !ok || len(r.Records()) != 1 {
			t.Fatal(r.Records())
		}
	}
}

func BenchmarkReceiverRefresh(b *testing.B) {
	type record = keystream.Record[int, int]
	for _, callback := range []bool{false, true} {
		name := "plain"
		var r keystream.Receiver[int, int]
		if callback {
			name = "with_callback"
			r.OnRefresh = func(record) {}
		}
		b.Run(name, func(b *testing.B) {
			s := r.Begin(nil)
			rec := record{Key: []byte("key"), Body: []byte("value")}
			if err := s.Apply(rec, false); err != nil {
				b.Fatal(err)
			}
			if err := s.Apply(record{}, true); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				if err := s.Apply(rec, false); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
