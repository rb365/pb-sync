package sync

import (
	"bytes"
	"encoding/json"
	"fmt"
	"testing"
	"time"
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

// The loop waits while most frames are unsent, not for the last ones, and not for ever.
func TestSendWait(t *testing.T) {
	u := &unsent{fewer: make(chan struct{}, 1)}
	s := newSendQueue(u)
	took := func(most time.Duration) time.Duration { t0 := time.Now(); u.wait(most); return time.Since(t0) }
	u.mark(16) // go on at 2
	for i := 0; i < 16; i++ {
		s.put(message{[]byte("x")}, 100)
	}
	if d := took(20 * time.Millisecond); d < 20*time.Millisecond || d > time.Second {
		t.Fatalf("waited %v for clients that do not read", d)
	}
	go func() {
		time.Sleep(20 * time.Millisecond)
		u.add(-13)
		time.Sleep(20 * time.Millisecond)
		u.add(-1)
	}()
	if d := took(10 * time.Second); d < 40*time.Millisecond || d > time.Second {
		t.Fatalf("waited %v", d)
	}
	if d := took(10 * time.Second); d > time.Second {
		t.Fatalf("waited %v with 2 frames left", d)
	}
	s.close()
	s.put(message{[]byte("x")}, 100)
	if n := u.n.Load(); n != 2 {
		t.Fatalf("%d unsent, want 2: a closed queue discards", n)
	}
}
