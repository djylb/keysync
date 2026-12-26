# keysync

**Keep a copy of a keyed data set up to date on another machine by sending only
what changed.**

When two sides hold the same large set, sending all of it after every change is
wasteful, and sending only changes goes wrong as soon as one is lost. This
library has the parts for doing it right: compare versions, check that both sides
agree, and stream changes so that a reconnect repairs everything.

Use it when

- a server pushes settings or status entries to many clients, whose connections
  break and come back;
- you keep versions of a large table, cut into pieces, and want to know which
  pieces differ;
- two sides want to check with 32 bytes that they hold the same content.

It is not a database or a message queue: everything is in memory, and a receiver
sees the latest value of a key, not each step on the way. One side writes and the
other follows; it does not merge edits made on both sides. You bring the
connection and the encoding.

What sets it apart:

- After a reconnect, the sender repeats its snapshot. The receiver keeps its
  state meanwhile and then removes exactly the keys that were not repeated.
- Several changes to one key that wait for a slow connection go out as one.
- Comparing two versions of a table skips the parts they share.
- Adding or removing one piece updates the digest without reading the others,
  and the order does not matter.

```sh
go get github.com/djylb/keysync
```

Requires Go 1.27.3.

| You want | Package |
| --- | --- |
| versions of a table, their differences, a digest | `keysync` |
| to stream a snapshot and its changes | `keysync/keystream` |

## Find what changed

```go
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
```

`block` is your type; it needs a method `ShardHash() [16]byte`.

## Follow a stream

The receiving side starts a stream per connection and applies each decoded
record. `true` stands for the sender's end-of-snapshot mark.

```go
stream := receiver.Begin(nil)
for _, r := range records {
	if err := stream.Apply(r, false); err != nil {
		return stream.End(err)
	}
}
if err := stream.Apply(record{}, true); err != nil {
	return stream.End(err)
}
return stream.End(io.EOF)
```

The sending side is a `keystream.Sender`: call `Put` and `Delete` as things
change, and leave `Run` to open connections, retry and send.

## Good to know

- Both sides must pass the same domain string to a `Digest`, byte for byte.
- `Receiver.MaxKeys` limits the keys per topic. After `ErrLimit` the copy is
  incomplete: end the stream and fix the limit before you retry.
- A new `Begin` replaces the stream before it, whose `Apply` then returns
  `ErrReplaced`.
- Record keys and bodies passed to callbacks are read-only.

See the [API reference](https://pkg.go.dev/github.com/djylb/keysync) for the rest.

## License

[Apache-2.0](LICENSE)
