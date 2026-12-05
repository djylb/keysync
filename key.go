// Package keysync provides packed shard keys, persistent tables, and incremental
// digests for synchronizing snapshots.
package keysync

import (
	"cmp"
	"math"
)

// Key identifies one shard of one segment.
type Key[S ~uint64] struct {
	Seg   S
	Shard uint32
}

const shardBits = 32

// Compare orders keys by segment, then shard.
func (k Key[S]) Compare(o Key[S]) int {
	if c := cmp.Compare(k.Seg, o.Seg); c != 0 {
		return c
	}
	return cmp.Compare(k.Shard, o.Shard)
}

// Pack places the low 32 bits of Seg above Shard. For packing to preserve
// identity and Compare order, segment numbers must fit in 32 bits.
func (k Key[S]) Pack() uint64 { return uint64(k.Seg)<<shardBits | uint64(k.Shard) }

// Unpack restores the two components of a packed key.
func Unpack[S ~uint64](u uint64) Key[S] {
	return Key[S]{Seg: S(u >> shardBits), Shard: uint32(u & math.MaxUint32)}
}
