package keysync

import (
	"crypto/sha256"
	"crypto/sha3"
	"encoding/binary"
)

// Digest incrementally tracks shard contributions in 1024 uint16 lanes.
// Its zero value represents an empty table. A Digest can be copied for an
// independent snapshot. Synchronize shared access when any caller mutates it.
type Digest[S ~uint64] struct {
	v [ltLanes]uint16
}

const ltLanes = 1024

// element is the vector of one shard.
func element[S ~uint64](domain string, k Key[S], h [16]byte) []byte {
	b := make([]byte, 0, len(domain)+8+4+16)
	b = append(b, domain...)
	b = binary.BigEndian.AppendUint64(b, uint64(k.Seg))
	b = binary.BigEndian.AppendUint32(b, k.Shard)
	b = append(b, h[:]...)
	return sha3.SumSHAKE256(b, 2*ltLanes)
}

// Add adds one contribution. Supply the exact domain bytes, including any
// separator or trailing NUL used by the protocol. Repeated calls count each
// occurrence. To replace a hash, remove the old one before adding the new.
func (d *Digest[S]) Add(domain string, k Key[S], h [16]byte) {
	e := element(domain, k, h)
	for i := range d.v {
		d.v[i] += binary.LittleEndian.Uint16(e[2*i:])
	}
}

// Remove subtracts one contribution using the same domain, key and hash as Add.
// The caller tracks membership.
func (d *Digest[S]) Remove(domain string, k Key[S], h [16]byte) {
	e := element(domain, k, h)
	for i := range d.v {
		d.v[i] -= binary.LittleEndian.Uint16(e[2*i:])
	}
}

// Sum returns SHA-256 of the 1024 lanes encoded in little-endian order.
func (d *Digest[S]) Sum() [32]byte {
	var b [2 * ltLanes]byte
	for i, x := range d.v {
		binary.LittleEndian.PutUint16(b[2*i:], x)
	}
	return sha256.Sum256(b[:])
}
