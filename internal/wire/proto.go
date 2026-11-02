package wire

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/url"
)

// ProtocolVersion is the only sync protocol this server speaks.
// @rocicorp/zero 1.11.3 sets PROTOCOL_VERSION to 53. Older clients that
// still want JSON pokePart messages (protocol <= 51) are rejected.
const ProtocolVersion = 53

// DecodeSecProtocol reads the Sec-WebSocket-Protocol token produced by
// zero-protocol encodeSecProtocols: encodeURIComponent(btoa(JSON)).
func DecodeSecProtocol(token string) (init []json.RawMessage, auth string, err error) {
	if token == "" {
		return nil, "", fmt.Errorf("missing sec-websocket-protocol")
	}
	unescaped, err := url.PathUnescape(token)
	if err != nil {
		return nil, "", err
	}
	raw, err := base64.StdEncoding.DecodeString(unescaped)
	if err != nil {
		raw, err = base64.RawStdEncoding.DecodeString(unescaped)
		if err != nil {
			return nil, "", fmt.Errorf("sec-protocol base64: %w", err)
		}
	}
	var wrap struct {
		InitConnectionMessage json.RawMessage `json:"initConnectionMessage"`
		AuthToken             string          `json:"authToken"`
	}
	if err := json.Unmarshal(raw, &wrap); err != nil {
		return nil, "", err
	}
	auth = wrap.AuthToken
	if len(wrap.InitConnectionMessage) == 0 || string(wrap.InitConnectionMessage) == "null" {
		return nil, auth, nil
	}
	if err := json.Unmarshal(wrap.InitConnectionMessage, &init); err != nil {
		return nil, "", err
	}
	return init, auth, nil
}

// Message is a decoded upstream tuple ["type", body].
type Message struct {
	Type string
	Body json.RawMessage
}

// DecodeUpstream parses one client text frame.
func DecodeUpstream(data []byte) (Message, error) {
	var parts []json.RawMessage
	if err := json.Unmarshal(data, &parts); err != nil {
		return Message{}, err
	}
	if len(parts) < 1 {
		return Message{}, fmt.Errorf("empty message")
	}
	var typ string
	if err := json.Unmarshal(parts[0], &typ); err != nil {
		return Message{}, err
	}
	var body json.RawMessage
	if len(parts) > 1 {
		body = parts[1]
	}
	return Message{Type: typ, Body: body}, nil
}

// Downstream encodes a server tuple.
func Downstream(typ string, body any) ([]byte, error) {
	return json.Marshal([]any{typ, body})
}
