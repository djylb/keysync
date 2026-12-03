package keysync

import (
	"iter"

	"github.com/djylb/pmap"
)

// Table is a persistent shard snapshot indexed by Key.Pack. Its zero value
// is empty. Snapshots share unchanged subtrees and support concurrent reads.
// Callers own the values and must keep their shard hashes stable.
type Table[V any] = pmap.Map[uint64, V]

// Diff identifies added, removed and replaced shards by content hash.
// Keys are yielded in segment and shard order, skipping shared subtrees.
func Diff[V interface{ ShardHash() [16]byte }](old, next Table[V]) iter.Seq[uint64] {
	return pmap.Diff(old, next, func(a, b V) bool { return a.ShardHash() == b.ShardHash() })
}
