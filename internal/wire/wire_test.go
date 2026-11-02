package wire

import (
	"bytes"
	"testing"
)

func TestSyncRoundTrip(t *testing.T) {
	payload := []byte{0x01, 0x02, 0xff, 0x00}
	frame := EncodeSync(SyncStep1, payload)
	msg, rest, err := Decode(frame)
	if err != nil {
		t.Fatal(err)
	}
	if len(rest) != 0 || msg.Type != MsgSync || msg.SyncSub != SyncStep1 || !bytes.Equal(msg.Data, payload) {
		t.Fatalf("decoded %+v rest %x", msg, rest)
	}
}

func TestHocuspocusAuthFrame(t *testing.T) {
	// Provider 4.8: varstring(name) · auth · token subtype · varstring(token) · varstring(version)
	body := EncodeAuth(AuthToken, "pb-token")
	body = AppendVarString(body, "4.8.0")
	frame := Prefix("wiki/home", body)

	addr, rest, err := SplitPrefix(frame)
	if err != nil {
		t.Fatal(err)
	}
	if addr != "wiki/home" {
		t.Fatalf("address %q", addr)
	}
	msg, tail, err := Decode(rest)
	if err != nil {
		t.Fatal(err)
	}
	if msg.Type != MsgAuth || msg.AuthSub != AuthToken || msg.Text != "pb-token" {
		t.Fatalf("auth %+v", msg)
	}
	ver, _, err := ReadVarString(tail)
	if err != nil || ver != "4.8.0" {
		t.Fatalf("version %q err %v", ver, err)
	}

	ack := Prefix("wiki/home", EncodeAuth(AuthAuthenticated, ScopeReadWrite))
	addr, rest, err = SplitPrefix(ack)
	if err != nil {
		t.Fatal(err)
	}
	msg, rest, err = Decode(rest)
	if err != nil || len(rest) != 0 {
		t.Fatal(err, rest)
	}
	if msg.AuthSub != AuthAuthenticated || msg.Text != ScopeReadWrite || addr != "wiki/home" {
		t.Fatalf("ack %+v %s", msg, addr)
	}
}

func TestSyncStatusVarint(t *testing.T) {
	frame := EncodeSyncStatus(true)
	msg, rest, err := Decode(frame)
	if err != nil || len(rest) != 0 {
		t.Fatal(err, rest)
	}
	if msg.Type != MsgSyncStatus || len(msg.Data) != 1 || msg.Data[0] != 1 {
		t.Fatalf("%+v", msg)
	}
}

func TestControlAndSessionAddress(t *testing.T) {
	pong, ok := IsControl(EncodePong())
	if !ok || !pong {
		t.Fatalf("pong %v %v", pong, ok)
	}
	_, ok = IsControl(EncodePing())
	if !ok {
		t.Fatal("ping")
	}
	raw := "notes\x00sess"
	frame := Prefix(raw, EncodeQueryAwareness())
	addr, rest, err := SplitPrefix(frame)
	if err != nil {
		t.Fatal(err)
	}
	if addr != raw {
		t.Fatalf("addr %q", addr)
	}
	msg, rest, err := Decode(rest)
	if err != nil || len(rest) != 0 || msg.Type != MsgQueryAwareness {
		t.Fatalf("%+v %v %x", msg, err, rest)
	}
}

func TestVarUintBoundaries(t *testing.T) {
	for _, n := range []uint64{0, 127, 128, 16383, 16384, 1 << 21} {
		buf := AppendVarUint(nil, n)
		got, k, err := ReadVarUint(buf)
		if err != nil || got != n || k != len(buf) {
			t.Fatalf("n=%d got=%d k=%d err=%v buf=%x", n, got, k, err, buf)
		}
	}
}
