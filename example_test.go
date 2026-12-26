package keysync_test

import (
	"fmt"

	"github.com/djylb/keysync"
)

// block is a shard known by the hash of its content.
type block struct{ hash [16]byte }

func (b block) ShardHash() [16]byte { return b.hash }

// Find what changed between two versions of a table.
func ExampleDiff() {
	first := keysync.Key[uint64]{Seg: 1, Shard: 0}
	second := keysync.Key[uint64]{Seg: 1, Shard: 1}

	var sent keysync.Table[block]
	sent = sent.With(first.Pack(), block{hash: [16]byte{0xa1}})
	current := sent.With(second.Pack(), block{hash: [16]byte{0xb2}})

	for packed := range keysync.Diff(sent, current) {
		key := keysync.Unpack[uint64](packed)
		fmt.Println("send segment", key.Seg, "shard", key.Shard)
	}
	// Output: send segment 1 shard 1
}

// Two sides that hold the same shards have the same digest, in whatever
// order they got them.
func ExampleDigest() {
	const domain = "catalog\x00"
	a := keysync.Key[uint64]{Seg: 1, Shard: 0}
	b := keysync.Key[uint64]{Seg: 1, Shard: 1}
	hashA, hashB := [16]byte{0xa1}, [16]byte{0xb2}

	var here, there keysync.Digest[uint64]
	here.Add(domain, a, hashA)
	here.Add(domain, b, hashB)
	there.Add(domain, b, hashB)
	fmt.Println(here.Sum() == there.Sum())
	there.Add(domain, a, hashA)
	fmt.Println(here.Sum() == there.Sum())
	// Output:
	// false
	// true
}
