package ejson

import (
	"encoding/json"
	"testing"
	"time"
)

func TestDateRoundTrip(t *testing.T) {
	in := time.Date(2026, 11, 2, 15, 4, 5, 123000000, time.UTC)
	raw, err := json.Marshal(Encode(in))
	if err != nil {
		t.Fatal(err)
	}
	var decoded any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatal(err)
	}
	got, ok := Decode(decoded).(time.Time)
	if !ok {
		t.Fatalf("got %#v", decoded)
	}
	if !got.Equal(in.Truncate(time.Millisecond)) {
		t.Fatalf("got %s want %s", got, in)
	}
}

func TestBinaryRoundTrip(t *testing.T) {
	raw, err := json.Marshal(Encode([]byte{0, 1, 255, 10}))
	if err != nil {
		t.Fatal(err)
	}
	var decoded any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatal(err)
	}
	got, ok := Decode(decoded).([]byte)
	if !ok {
		t.Fatalf("got %#v", Decode(decoded))
	}
	if string(got) != string([]byte{0, 1, 255, 10}) {
		t.Fatalf("got %v", got)
	}
}

func TestEscapeLiteralDateKey(t *testing.T) {
	// A user value that looks like an EJSON date must survive as a plain map.
	literal := map[string]any{"$date": float64(10000)}
	raw, err := json.Marshal(Encode(literal))
	if err != nil {
		t.Fatal(err)
	}
	var decoded any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatal(err)
	}
	got, ok := Decode(decoded).(map[string]any)
	if !ok {
		t.Fatalf("got %#v", Decode(decoded))
	}
	if _, isTime := got["$date"].(time.Time); isTime {
		t.Fatalf("literal $date was decoded as a time: %#v", got)
	}
	if got["$date"] != float64(10000) {
		t.Fatalf("got %#v", got)
	}
}

func TestEscapeOneLevelStillDecodesNested(t *testing.T) {
	// {"$escape": {"$date": {"$date": 32491}}} is the key "$date" mapped to a Date.
	wire := map[string]any{
		"$escape": map[string]any{
			"$date": map[string]any{"$date": float64(32491)},
		},
	}
	got, ok := Decode(wire).(map[string]any)
	if !ok {
		t.Fatalf("got %#v", Decode(wire))
	}
	when, ok := got["$date"].(time.Time)
	if !ok {
		t.Fatalf("nested date not decoded: %#v", got)
	}
	if when.UnixMilli() != 32491 {
		t.Fatalf("millis %d", when.UnixMilli())
	}
}

func TestPlainValues(t *testing.T) {
	in := map[string]any{"name": "City desk", "n": float64(2), "ok": true}
	out, ok := Decode(Encode(in)).(map[string]any)
	if !ok {
		t.Fatal(Encode(in))
	}
	if out["name"] != "City desk" || out["n"] != float64(2) || out["ok"] != true {
		t.Fatalf("%#v", out)
	}
}
