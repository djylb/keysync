package keysync_test

import (
	"cmp"
	"math"
	"slices"
	"testing"

	"github.com/djylb/keysync"
)

type segment uint64

func TestKeyOrderAndPacking(t *testing.T) {
	t.Parallel()
	keys := []keysync.Key[segment]{
		{}, {Shard: math.MaxUint32}, {Seg: 1}, {Seg: math.MaxUint32, Shard: math.MaxUint32},
	}
	for _, a := range keys {
		if got := keysync.Unpack[segment](a.Pack()); got != a {
			t.Fatalf("round trip of %v gave %v", a, got)
		}
		for _, b := range keys {
			if got := a.Compare(b); got != cmp.Compare(a.Pack(), b.Pack()) {
				t.Fatalf("Compare(%v, %v) = %d disagrees with packed order", a, b, got)
			}
		}
	}
}

type shard struct {
	hash     [16]byte
	revision int
}

func (s shard) ShardHash() [16]byte { return s.hash }

func TestDiffAgainstMap(t *testing.T) {
	t.Parallel()
	const (
		domain      = "inventory\x00"
		rounds byte = 8
	)
	var table keysync.Table[shard]
	var digest keysync.Digest[segment]
	before := map[uint64]shard{}
	for round := range rounds {
		next, after, want := nextSnapshot(round, table, before)
		got := slices.Collect(keysync.Diff(table, next))
		if !slices.Equal(got, want) {
			t.Fatalf("round %d: diff = %v, want %v", round, got, want)
		}
		for _, packed := range got {
			k := keysync.Unpack[segment](packed)
			if v, ok := table.Get(packed); ok {
				digest.Remove(domain, k, v.hash)
			}
			if v, ok := next.Get(packed); ok {
				digest.Add(domain, k, v.hash)
			}
		}
		var rebuilt keysync.Digest[segment]
		for packed, v := range after {
			rebuilt.Add(domain, keysync.Unpack[segment](packed), v.hash)
		}
		if digest.Sum() != rebuilt.Sum() {
			t.Fatalf("round %d: incremental and rebuilt digests differ", round)
		}
		table, before = next, after
	}
}

func nextSnapshot(round byte, next keysync.Table[shard], before map[uint64]shard) (keysync.Table[shard], map[uint64]shard, []uint64) {
	const keys byte = 64
	after := map[uint64]shard{}
	var want []uint64
	// Visit keys in packed order. Across rounds, some keys disappear,
	// some hashes change, and others keep their hash but change revision.
	for i := range keys {
		k := keysync.Key[segment]{Seg: segment(i / 8), Shard: uint32(i % 8)}.Pack()
		if (i+round)%5 == 0 {
			next = next.Without(k)
		} else {
			v := shard{hash: [16]byte{i, (round + i%3) / 3}, revision: int(round)}
			after[k] = v
			next = next.With(k, v)
		}
		a, had := before[k]
		b, has := after[k]
		if had != has || a.hash != b.hash {
			want = append(want, k)
		}
	}
	return next, after, want
}
