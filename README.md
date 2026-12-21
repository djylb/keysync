# keysync

`github.com/djylb/keysync` provides persistent shard tables, ordered differences
by content hash, and incremental digests. A packed key holds a 32-bit segment
number and a 32-bit shard number. Both peers supply the exact same digest
domain bytes, including any trailing NUL.

```go
const domain = "catalog/v1\x00"
key := keysync.Key[uint64]{Seg: 2, Shard: 7}
hash := [16]byte{1}

var digest keysync.Digest[uint64]
digest.Add(domain, key, hash)
fmt.Printf("%x\n", digest.Sum())
digest.Remove(domain, key, hash)
```

`github.com/djylb/keysync/keystream` publishes a snapshot followed by changes.
The host supplies the encoder, snapshot marker and transport. On the receiving
side, begin one stream per reader and pass decoded records in wire order.

```go
var receiver keystream.Receiver[string, uint64] // topic, origin
stream := receiver.Begin(nil)
record := keystream.Record[string, uint64]{
    Topic: "catalog", Key: []byte("blue"), Body: []byte("ready"),
}
if err := stream.Apply(record, false); err != nil {
    return stream.End(err)
}
// The decoder has reached the end-of-snapshot marker.
if err := stream.Apply(keystream.Record[string, uint64]{}, true); err != nil {
    return stream.End(err)
}
return stream.End(io.EOF)
```

A positive `Receiver.MaxKeys` bounds visible keys and incoming replay keys
separately per topic. When old keys fill a topic, replacements wait for the
first synced mark. Ending the stream before that mark discards staged puts.
Changes already applied to visible keys remain in effect. Handle
`errors.Is(err, keystream.ErrLimit)` from `Apply` as an incomplete update.
End that stream and resolve the capacity mismatch before retrying.
Nonpositive limits allow any number of keys.
