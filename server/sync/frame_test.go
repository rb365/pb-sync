package sync

import (
	"bytes"
	"encoding/json"
	"fmt"
	"testing"
)

// All connections' frames refer to one copy of a large list's rows.
func TestFramesShareLargeChanges(t *testing.T) {
	large := []byte(`["` + string(bytes.Repeat([]byte("x"), largeChanges)) + `"]`)
	small := []byte(`["y"]`)
	want := fmt.Sprintf(`{"t":"sync","seq":7,"subs":[{"id":"a","ch":%s},{"id":"b","reset":true,"shape":[1],"ch":%s},{"id":"c","error":{"code":"x","message":"y"}},{"id":"d","ch":%s}],"acks":[{"id":"1","result":null},{"id":"2","result":3}]}`, small, large, large)
	for i := 0; i < 2; i++ {
		f := &frame{
			subs: []item{subChanges("a", small), subReset("b", []byte("[1]"), large), subError("c", "x", "y"), subChanges("d", large)},
			acks: [][]byte{ackResult("1", ""), ackResult("2", "3")},
		}
		m := f.encode(7)
		if got := bytes.Join(m, nil); string(got) != want || !json.Valid(got) || m.len() != len(want) {
			t.Fatalf("got %.200s\nwant %.200s", got, want)
		}
		if len(m) != 5 || &m[1][0] != &large[0] || &m[3][0] != &large[0] {
			t.Fatalf("%d pieces; the large ones were copied", len(m))
		}
	}
	f := &frame{subs: []item{subChanges("a", small)}}
	if m := f.encode(7); len(m) != 1 || string(m[0]) != `{"t":"sync","seq":7,"subs":[{"id":"a","ch":["y"]}],"acks":[]}` {
		t.Fatalf("%s", m)
	}
}
