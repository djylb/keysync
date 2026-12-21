package keystream

import "testing"

func TestRemovedKeysReleaseMetadata(t *testing.T) {
	t.Parallel()
	r := Receiver[int, int]{MaxKeys: 1}
	s := r.Begin(nil)
	for i := range 10 {
		rec := Record[int, int]{Topic: i}
		if err := s.Apply(rec, false); err != nil {
			t.Fatal(err)
		}
		rec.Gone = true
		if err := s.Apply(rec, false); err != nil {
			t.Fatal(err)
		}
	}
	if len(s.seen) != 0 || len(r.count) != 0 {
		t.Fatalf("retained %d keys and %d topics", len(s.seen), len(r.count))
	}
}

func TestCloseReclaimsTopics(t *testing.T) {
	t.Parallel()
	var r Receiver[int, int]
	s := r.Begin(nil)
	if err := s.Apply(Record[int, int]{Topic: 1}, false); err != nil {
		t.Fatal(err)
	}
	r.Close()
	if len(r.count) != 0 {
		t.Fatal(r.count)
	}
}
