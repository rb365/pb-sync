// Package wire encodes and decodes the y-protocols sync envelopes used by
// y-websocket 3.x and the Hocuspocus provider 4.x outer frame.
//
// y-websocket puts one message in each WebSocket frame:
//
//	varuint(type) · payload
//
// Hocuspocus 4 prefixes every data frame with the document address and
// sends application pings as a single unprefixed byte:
//
//	varstring(documentName) · varuint(type) · payload
//	0x09  ping, 0x0a  pong
//
// Auth subtypes match @hocuspocus/common 4.8 (Token=0, PermissionDenied=1,
// Authenticated=2). The ygo server package still documents the older
// numbering; do not copy those constants.
package wire

import (
	"errors"
	"fmt"
	"unicode/utf8"
)

const (
	MsgSync               byte = 0
	MsgAwareness          byte = 1
	MsgAuth               byte = 2
	MsgQueryAwareness     byte = 3
	MsgSyncReply          byte = 4
	MsgStateless          byte = 5
	MsgBroadcastStateless byte = 6
	MsgClose              byte = 7
	MsgSyncStatus         byte = 8
	MsgPing               byte = 9
	MsgPong               byte = 10
)

const (
	SyncStep1  byte = 0
	SyncStep2  byte = 1
	SyncUpdate byte = 2
)

const (
	AuthToken            byte = 0
	AuthPermissionDenied byte = 1
	AuthAuthenticated    byte = 2
)

const (
	ScopeReadWrite = "read-write"
	ScopeReadOnly  = "readonly"
)

var (
	ErrTruncated = errors.New("wire: truncated")
	ErrOverflow  = errors.New("wire: varint overflow")
	ErrUTF8      = errors.New("wire: invalid utf-8")
	ErrFormat    = errors.New("wire: bad message")
)

// Message is one decoded envelope, without a Hocuspocus document prefix.
type Message struct {
	Type    byte
	SyncSub byte
	AuthSub byte
	Data    []byte // sync payload or awareness update
	Text    string // auth token/reason/scope, stateless payload, close reason
}

func AppendVarUint(buf []byte, n uint64) []byte {
	for n > 0x7f {
		buf = append(buf, byte(n&0x7f)|0x80)
		n >>= 7
	}
	return append(buf, byte(n&0x7f))
}

func ReadVarUint(buf []byte) (uint64, int, error) {
	var n uint64
	var shift uint
	for i, b := range buf {
		if i == 10 && b > 1 {
			return 0, 0, ErrOverflow
		}
		n |= uint64(b&0x7f) << shift
		if b&0x80 == 0 {
			return n, i + 1, nil
		}
		shift += 7
		if shift >= 64 {
			return 0, 0, ErrOverflow
		}
	}
	return 0, 0, ErrTruncated
}

func AppendVarString(buf []byte, s string) []byte {
	buf = AppendVarUint(buf, uint64(len(s)))
	return append(buf, s...)
}

func ReadVarString(buf []byte) (string, int, error) {
	raw, n, err := ReadVarBytes(buf)
	if err != nil {
		return "", 0, err
	}
	if !utf8.Valid(raw) {
		return "", 0, ErrUTF8
	}
	return string(raw), n, nil
}

func AppendVarBytes(buf, b []byte) []byte {
	buf = AppendVarUint(buf, uint64(len(b)))
	return append(buf, b...)
}

func ReadVarBytes(buf []byte) ([]byte, int, error) {
	length, header, err := ReadVarUint(buf)
	if err != nil {
		return nil, 0, err
	}
	end := header + int(length)
	if end < header || end > len(buf) {
		return nil, 0, ErrTruncated
	}
	return buf[header:end], end, nil
}

// Prefix prepends a Hocuspocus document address. An empty address returns
// a copy of msg, which is the y-websocket shape.
func Prefix(address string, msg []byte) []byte {
	if address == "" {
		out := make([]byte, len(msg))
		copy(out, msg)
		return out
	}
	out := AppendVarString(nil, address)
	return append(out, msg...)
}

// SplitPrefix reads a leading varstring. The returned address may contain
// a trailing NUL and session id; callers split that themselves.
func SplitPrefix(frame []byte) (address string, rest []byte, err error) {
	address, n, err := ReadVarString(frame)
	if err != nil {
		return "", nil, err
	}
	return address, frame[n:], nil
}

// IsControl reports an unprefixed Hocuspocus ping or pong. Those frames
// are a single byte so they are not mistaken for a varstring length.
func IsControl(frame []byte) (pong bool, ok bool) {
	if len(frame) != 1 {
		return false, false
	}
	switch frame[0] {
	case MsgPing:
		return false, true
	case MsgPong:
		return true, true
	default:
		return false, false
	}
}

func EncodeSync(sub byte, payload []byte) []byte {
	buf := AppendVarUint(nil, uint64(MsgSync))
	buf = AppendVarUint(buf, uint64(sub))
	return AppendVarBytes(buf, payload)
}

func EncodeAwareness(update []byte) []byte {
	buf := AppendVarUint(nil, uint64(MsgAwareness))
	return AppendVarBytes(buf, update)
}

// EncodeAwarenessNone is a valid empty awareness update (zero clients).
// Awareness.Encode(nil) means "everyone", so the empty snapshot is built here.
func EncodeAwarenessNone() []byte {
	return EncodeAwareness([]byte{0})
}

func EncodeQueryAwareness() []byte {
	return AppendVarUint(nil, uint64(MsgQueryAwareness))
}

func EncodeAuth(sub byte, text string) []byte {
	buf := AppendVarUint(nil, uint64(MsgAuth))
	buf = AppendVarUint(buf, uint64(sub))
	return AppendVarString(buf, text)
}

func EncodeStateless(payload string) []byte {
	buf := AppendVarUint(nil, uint64(MsgStateless))
	return AppendVarString(buf, payload)
}

func EncodeClose(reason string) []byte {
	buf := AppendVarUint(nil, uint64(MsgClose))
	return AppendVarString(buf, reason)
}

// EncodeSyncStatus emits the Hocuspocus sync-status flag. The payload is a
// lib0 varint, and 0/1 encode as a single byte. y-websocket connections must
// not be sent this: the client logs an unknown type and ignores the frame.
func EncodeSyncStatus(applied bool) []byte {
	buf := AppendVarUint(nil, uint64(MsgSyncStatus))
	if applied {
		return append(buf, 1)
	}
	return append(buf, 0)
}

func EncodePing() []byte { return []byte{MsgPing} }
func EncodePong() []byte { return []byte{MsgPong} }

// Decode reads one message. rest may be a version string (Hocuspocus auth)
// or another y-websocket message; callers decide whether to continue.
func Decode(buf []byte) (Message, []byte, error) {
	if len(buf) == 0 {
		return Message{}, nil, ErrTruncated
	}
	typeU, n, err := ReadVarUint(buf)
	if err != nil {
		return Message{}, nil, err
	}
	if typeU > 255 {
		return Message{}, nil, fmt.Errorf("%w: type %d", ErrFormat, typeU)
	}
	msg := Message{Type: byte(typeU)}
	buf = buf[n:]
	switch msg.Type {
	case MsgSync, MsgSyncReply:
		sub, n, err := ReadVarUint(buf)
		if err != nil {
			return Message{}, nil, err
		}
		if sub > 2 {
			return Message{}, nil, fmt.Errorf("%w: sync subtype %d", ErrFormat, sub)
		}
		buf = buf[n:]
		payload, n, err := ReadVarBytes(buf)
		if err != nil {
			return Message{}, nil, err
		}
		msg.SyncSub = byte(sub)
		msg.Data = append([]byte(nil), payload...)
		return msg, buf[n:], nil
	case MsgAwareness:
		payload, n, err := ReadVarBytes(buf)
		if err != nil {
			return Message{}, nil, err
		}
		msg.Data = append([]byte(nil), payload...)
		return msg, buf[n:], nil
	case MsgAuth:
		sub, n, err := ReadVarUint(buf)
		if err != nil {
			return Message{}, nil, err
		}
		buf = buf[n:]
		msg.AuthSub = byte(sub)
		// TokenSyncRequest is a bare subtype with no string. Anything else
		// carries a varstring. A short remainder is left for the caller.
		if len(buf) == 0 {
			return msg, buf, nil
		}
		text, n, err := ReadVarString(buf)
		if err != nil {
			return Message{}, nil, err
		}
		msg.Text = text
		return msg, buf[n:], nil
	case MsgQueryAwareness, MsgPing, MsgPong:
		return msg, buf, nil
	case MsgStateless, MsgBroadcastStateless:
		text, n, err := ReadVarString(buf)
		if err != nil {
			return Message{}, nil, err
		}
		msg.Text = text
		return msg, buf[n:], nil
	case MsgClose:
		if len(buf) == 0 {
			return msg, buf, nil
		}
		text, n, err := ReadVarString(buf)
		if err != nil {
			return msg, buf, nil
		}
		msg.Text = text
		return msg, buf[n:], nil
	case MsgSyncStatus:
		if len(buf) == 0 {
			return Message{}, nil, ErrTruncated
		}
		msg.Data = []byte{buf[0]}
		return msg, buf[1:], nil
	default:
		return Message{}, nil, fmt.Errorf("%w: type %d", ErrFormat, msg.Type)
	}
}
