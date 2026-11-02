// Package wire speaks the Zero sync websocket framing from protocol 53
// (@rocicorp/zero 1.11.3). Poke bodies travel as binary chunks: a leading
// 0 byte, then a slice of the UTF-8 JSON array of poke-part bodies. The
// chunker follows zero-cache's PokeChunkEncoder (Apache-2.0).
package wire

import "encoding/json"

// PokeChunkMessageType is the first byte of every binary poke chunk.
const PokeChunkMessageType = 0

// DefaultChunkBytes is zero-cache's 1 MiB poke chunk.
const DefaultChunkBytes = 1 << 20

// PokeChunkEncoder streams a JSON array of poke-part bodies.
type PokeChunkEncoder struct {
	limit   int
	buf     []byte
	n       int
	patches int
	done    bool
}

// NewPokeChunkEncoder returns an encoder that flushes at limit bytes,
// including the type byte. limit must be at least 5.
func NewPokeChunkEncoder(limit int) *PokeChunkEncoder {
	if limit < 5 {
		limit = 5
	}
	e := &PokeChunkEncoder{limit: limit, buf: make([]byte, limit)}
	e.buf[0] = PokeChunkMessageType
	e.n = 1
	return e
}

// AddPatch appends one poke-part body. serialized is the JSON object, not
// the ["pokePart", ...] tuple. emit receives zero or more chunks; the
// encoder reuses its buffer, so emit must copy if it retains the slice.
func (e *PokeChunkEncoder) AddPatch(serialized []byte, emit func([]byte) error) error {
	if e.done {
		return errFinished
	}
	prefix := []byte(",")
	if e.patches == 0 {
		prefix = []byte("[")
	}
	e.patches++
	if err := e.write(prefix, emit); err != nil {
		return err
	}
	return e.write(serialized, emit)
}

// Finish closes the JSON array and flushes the tail.
func (e *PokeChunkEncoder) Finish(emit func([]byte) error) error {
	if e.done {
		return errFinished
	}
	e.done = true
	tail := []byte("]")
	if e.patches == 0 {
		tail = []byte("[]")
	}
	if err := e.write(tail, emit); err != nil {
		return err
	}
	return e.flush(emit)
}

func (e *PokeChunkEncoder) write(p []byte, emit func([]byte) error) error {
	for len(p) > 0 {
		space := e.limit - e.n
		if space == 0 {
			if err := e.flush(emit); err != nil {
				return err
			}
			space = e.limit - e.n
		}
		n := len(p)
		if n > space {
			n = space
		}
		copy(e.buf[e.n:], p[:n])
		e.n += n
		p = p[n:]
		if e.n == e.limit {
			if err := e.flush(emit); err != nil {
				return err
			}
		}
	}
	return nil
}

func (e *PokeChunkEncoder) flush(emit func([]byte) error) error {
	if e.n == 1 {
		return nil
	}
	if err := emit(e.buf[:e.n]); err != nil {
		return err
	}
	e.n = 1
	return nil
}

type finishedError struct{}

func (finishedError) Error() string { return "poke chunk encoder is finished" }

var errFinished finishedError

// EncodePokeParts encodes part bodies into binary chunks.
func EncodePokeParts(parts []any, chunkBytes int) ([][]byte, error) {
	enc := NewPokeChunkEncoder(chunkBytes)
	var chunks [][]byte
	emit := func(b []byte) error {
		chunks = append(chunks, append([]byte(nil), b...))
		return nil
	}
	for _, part := range parts {
		raw, err := json.Marshal(part)
		if err != nil {
			return nil, err
		}
		if err := enc.AddPatch(raw, emit); err != nil {
			return nil, err
		}
	}
	if err := enc.Finish(emit); err != nil {
		return nil, err
	}
	return chunks, nil
}
