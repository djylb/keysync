package keysync_test

import (
	"fmt"
	"testing"

	"github.com/djylb/keysync"
)

func TestDigestKnownAnswers(t *testing.T) {
	t.Parallel()
	// These vectors use an eight-byte big-endian segment, a four-byte big-endian
	// shard, and the 16 hash bytes. SHAKE256 expands each element to 2048 bytes.
	k := keysync.Key[uint64]{Seg: 0x0102030405060708, Shard: 0x90abcdef}
	h := [16]byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}
	check := func(t *testing.T, d keysync.Digest[uint64], want string) {
		t.Helper()
		if got := fmt.Sprintf("%x", d.Sum()); got != want {
			t.Fatalf("sum = %s, want %s", got, want)
		}
	}
	var empty keysync.Digest[uint64]
	check(t, empty, "e5a00aa9991ac8a5ee3109844d84a55583bd20572ad3ffcd42792f3c36b183ad")
	for domain, want := range map[string]string{
		"":            "9b916eecd3fb6375b68545812f42e3fd53627f5dd671c8ad1bdcadccaf78825f",
		"catalog":     "d9cfbc2e9f05a00e2c3a0888c889cef2a609d74b84cb06995d86affa8c1096a2",
		"catalog\x00": "2c97682b945436ff8b8105756963f7bdcd6803ad3372901a38c720b2dd10ef72",
	} {
		t.Run(fmt.Sprintf("domain=%q", domain), func(t *testing.T) {
			t.Parallel()
			d := empty
			d.Add(domain, k, h)
			check(t, d, want)
		})
	}
	d := empty
	d.Add("catalog\x00", k, h)
	d.Add("catalog\x00", keysync.Key[uint64]{Seg: 42, Shard: 7}, [16]byte{0xff})
	check(t, d, "f6061e9a2c61791951a02959f45026f93b968944d469faebf379444f3fc23fbf")
}

func TestDigestOrderAndRemoval(t *testing.T) {
	t.Parallel()
	const domain = "inventory\x00"
	key := keysync.Key[uint64]{Seg: 7, Shard: 99}
	h1, h2 := [16]byte{1}, [16]byte{2}
	var left, right keysync.Digest[uint64]
	empty := left.Sum()
	left.Add(domain, key, h1)
	left.Add(domain, key, h2)
	right.Add(domain, key, h2)
	right.Add(domain, key, h1)
	if left.Sum() != right.Sum() {
		t.Fatal("reversing insertion order changed the sum")
	}

	left.Remove(domain, key, h1)
	right.Remove(domain, key, h2)
	right.Add(domain, key, h2)
	right.Remove(domain, key, h1)
	if left.Sum() != right.Sum() {
		t.Fatal("removing and restoring a contribution changed the sum")
	}
	left.Add(domain, key, h2)
	if left.Sum() == empty {
		t.Fatal("repeated contribution cancelled")
	}
	left.Remove(domain, key, h2)
	left.Remove(domain, key, h2)
	if left.Sum() != empty {
		t.Fatal("removing all contributions did not restore the empty sum")
	}
}
