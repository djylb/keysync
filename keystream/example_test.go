package keystream_test

import (
	"fmt"
	"io"

	"github.com/djylb/keysync/keystream"
)

// The receiver keeps its state when a stream breaks. The next stream repeats
// the snapshot, and a key it leaves out is removed at the synced mark.
func ExampleReceiver() {
	type record = keystream.Record[string, string]
	receiver := keystream.Receiver[string, string]{
		OnChange: func(r record) {
			if r.Gone {
				fmt.Printf("%s removed\n", r.Key)
				return
			}
			fmt.Printf("%s = %s\n", r.Key, r.Body)
		},
	}
	// receive applies what one connection brought, up to the synced mark.
	receive := func(records ...record) error {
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
	}

	sky := record{Topic: "color", Key: []byte("sky"), Body: []byte("blue")}
	leaf := record{Topic: "color", Key: []byte("leaf"), Body: []byte("green")}
	fmt.Println(receive(sky, leaf))
	fmt.Println(receive(sky))
	// Output:
	// sky = blue
	// leaf = green
	// <nil>
	// leaf removed
	// <nil>
}
