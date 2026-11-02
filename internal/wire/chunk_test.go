package wire

import (
	"encoding/json"
	"testing"
)

func TestChunkRoundTrip(t *testing.T) {
	parts := []any{
		map[string]any{"pokeID": "p1", "rowsPatch": []any{}},
		map[string]any{"pokeID": "p1", "gotQueriesPatch": []any{map[string]any{"op": "put", "hash": "abc"}}},
	}
	chunks, err := EncodePokeParts(parts, DefaultChunkBytes)
	if err != nil {
		t.Fatal(err)
	}
	if len(chunks) != 1 {
		t.Fatalf("chunks: %d", len(chunks))
	}
	if chunks[0][0] != PokeChunkMessageType {
		t.Fatalf("type byte %d", chunks[0][0])
	}
	var got []map[string]any
	if err := json.Unmarshal(chunks[0][1:], &got); err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0]["pokeID"] != "p1" || got[1]["pokeID"] != "p1" {
		t.Fatalf("%#v", got)
	}
}

func TestChunkEmpty(t *testing.T) {
	chunks, err := EncodePokeParts(nil, DefaultChunkBytes)
	if err != nil {
		t.Fatal(err)
	}
	if len(chunks) != 1 || string(chunks[0]) != "\x00[]" {
		t.Fatalf("%q", chunks[0])
	}
}

func TestChunkSplits(t *testing.T) {
	parts := []any{map[string]any{"pokeID": "p", "note": "abcdefghij"}}
	chunks, err := EncodePokeParts(parts, 8)
	if err != nil {
		t.Fatal(err)
	}
	if len(chunks) < 2 {
		t.Fatalf("expected a split, got %d", len(chunks))
	}
	var all []byte
	for _, c := range chunks {
		if c[0] != 0 {
			t.Fatal("missing type byte")
		}
		all = append(all, c[1:]...)
	}
	var got []map[string]any
	if err := json.Unmarshal(all, &got); err != nil {
		t.Fatalf("join %q: %v", all, err)
	}
	if len(got) != 1 {
		t.Fatalf("%#v", got)
	}
}
