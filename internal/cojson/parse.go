package cojson

import (
	"bytes"
	"encoding/json"
	"fmt"
)

type inSession struct {
	ID    string
	After int
	Txs   [][]byte
	Sig   string
}

type inMessage struct {
	Action       string
	ID           string
	HeaderIsBool bool
	HeaderBool   bool
	HeaderObj    []byte
	Sessions     map[string]int
	IsCorrection bool
	New          []inSession
	Expect       map[string]int
	HasExpect    bool
	Values       [][2]string
	Priority     int
}

// ParseFrame splits a websocket text frame the way cojson-transport-ws does:
// one JSON value, or several separated by newlines. A bad line drops the frame.
func ParseFrame(payload []byte) ([]inMessage, error) {
	if len(bytes.TrimSpace(payload)) == 0 {
		return nil, nil
	}
	parts := bytes.Split(payload, []byte("\n"))
	var msgs []inMessage
	for _, part := range parts {
		part = bytes.TrimSpace(part)
		if len(part) == 0 {
			continue
		}
		msg, err := parseMessage(part)
		if err != nil {
			return nil, err
		}
		msgs = append(msgs, msg)
	}
	return msgs, nil
}

func parseMessage(raw []byte) (inMessage, error) {
	var probe struct {
		Action       string          `json:"action"`
		Type         string          `json:"type"`
		ID           string          `json:"id"`
		Header       json.RawMessage `json:"header"`
		Sessions     map[string]int  `json:"sessions"`
		IsCorrection bool            `json:"isCorrection"`
		New          json.RawMessage `json:"new"`
		Expect       json.RawMessage `json:"expectContentUntil"`
		Values       json.RawMessage `json:"values"`
		Priority     int             `json:"priority"`
	}
	if err := json.Unmarshal(raw, &probe); err != nil {
		return inMessage{}, err
	}
	if probe.Action == "" && probe.Type == "ping" {
		return inMessage{Action: "ping"}, nil
	}
	msg := inMessage{
		Action:       probe.Action,
		ID:           probe.ID,
		Sessions:     probe.Sessions,
		IsCorrection: probe.IsCorrection,
		Priority:     probe.Priority,
	}
	if msg.Sessions == nil {
		msg.Sessions = emptySessions()
	} else {
		msg.Sessions = cloneSessions(msg.Sessions)
	}
	isBool, flag, obj, err := parseHeaderField(probe.Header)
	if err != nil {
		return inMessage{}, err
	}
	msg.HeaderIsBool = isBool
	msg.HeaderBool = flag
	msg.HeaderObj = obj

	sessions, err := parseSessionsOrdered(probe.New)
	if err != nil {
		return inMessage{}, err
	}
	msg.New = sessions

	if len(bytes.TrimSpace(probe.Expect)) > 0 && string(bytes.TrimSpace(probe.Expect)) != "null" {
		var expect map[string]int
		if err := json.Unmarshal(probe.Expect, &expect); err != nil {
			return inMessage{}, err
		}
		msg.Expect = expect
		msg.HasExpect = true
	}
	if probe.Action == "reconcile" && len(bytes.TrimSpace(probe.Values)) > 0 {
		var values [][2]string
		if err := json.Unmarshal(probe.Values, &values); err != nil {
			return inMessage{}, fmt.Errorf("reconcile values: %w", err)
		}
		msg.Values = values
	}
	return msg, nil
}

func parseHeaderField(raw json.RawMessage) (bool, bool, []byte, error) {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || bytes.Equal(raw, []byte("null")) {
		return false, false, nil, nil
	}
	switch raw[0] {
	case 't', 'f':
		var b bool
		if err := json.Unmarshal(raw, &b); err != nil {
			return false, false, nil, err
		}
		return true, b, nil, nil
	case '{':
		return false, false, append([]byte(nil), raw...), nil
	default:
		return false, false, nil, fmt.Errorf("unsupported header")
	}
}

func parseSessionsOrdered(raw json.RawMessage) ([]inSession, error) {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || bytes.Equal(raw, []byte("null")) {
		return nil, nil
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	tok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	delim, ok := tok.(json.Delim)
	if !ok || delim != '{' {
		return nil, fmt.Errorf("content.new must be an object")
	}
	var out []inSession
	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return nil, err
		}
		key, ok := keyTok.(string)
		if !ok {
			return nil, fmt.Errorf("content.new key")
		}
		var body struct {
			After           int               `json:"after"`
			NewTransactions []json.RawMessage `json:"newTransactions"`
			LastSignature   string            `json:"lastSignature"`
		}
		if err := dec.Decode(&body); err != nil {
			return nil, err
		}
		txs := make([][]byte, len(body.NewTransactions))
		for i, tx := range body.NewTransactions {
			txs[i] = append([]byte(nil), tx...)
		}
		out = append(out, inSession{
			ID:    key,
			After: body.After,
			Txs:   txs,
			Sig:   body.LastSignature,
		})
	}
	if _, err := dec.Token(); err != nil {
		return nil, err
	}
	return out, nil
}
