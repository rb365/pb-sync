package cojson

import (
	"bytes"
	"encoding/json"
	"strconv"
)

// Session is one signer's append-only transaction log inside a CoValue.
type Session struct {
	ID                      string
	Txs                     [][]byte
	LastSignature           string
	SignatureAfter          map[int]string
	BytesSinceLastSignature int
}

// CoValue is the durable header plus every session log.
type CoValue struct {
	ID           string
	Header       []byte
	Sessions     map[string]*Session
	SessionOrder []string
	Deleted      bool
}

func newCoValue(id string) *CoValue {
	return &CoValue{
		ID:       id,
		Sessions: map[string]*Session{},
	}
}

func (cv *CoValue) ensureSession(id string) *Session {
	s := cv.Sessions[id]
	if s != nil {
		return s
	}
	s = &Session{ID: id, SignatureAfter: map[int]string{}}
	cv.Sessions[id] = s
	cv.SessionOrder = append(cv.SessionOrder, id)
	return s
}

// Known returns the verified (stored) frontier. Deleted CoValues advertise
// only their delete sessions, matching cojson's knownState().
func (cv *CoValue) Known() KnownState {
	ks := KnownState{Header: cv != nil && cv.Header != nil, Sessions: emptySessions()}
	if cv == nil {
		return ks
	}
	for _, sid := range cv.SessionOrder {
		if cv.Deleted && !IsDeleteSession(sid) {
			continue
		}
		s := cv.Sessions[sid]
		if s == nil {
			continue
		}
		ks.Sessions[sid] = len(s.Txs)
	}
	return ks
}

// appendPlan is the storage delta for one session inside a content message.
type appendPlan struct {
	SessionID string
	NewTxs    [][]byte
	NewLast   int
	Bytes     int
	SigAfter  int // absolute tx index, or -1
	Signature string
	Noop      bool
}

// PlanAppend decides which transactions in a content-message session are new.
// A gap (after > our length) is invalid and must be corrected, matching
// getNewTransactionsFromContentMessage + StorageApiSync.putNewTxs.
func PlanAppend(currentLen, bytesSince, after int, txs [][]byte, sig string) (appendPlan, bool) {
	if currentLen < after {
		return appendPlan{}, true
	}
	offset := currentLen - after
	if offset > len(txs) {
		return appendPlan{Noop: true}, false
	}
	newTxs := txs[offset:]
	if len(newTxs) == 0 {
		return appendPlan{Noop: true}, false
	}
	size := 0
	for _, tx := range newTxs {
		size += TxSize(tx)
	}
	newLast := currentLen + len(newTxs)
	sigAfter := -1
	newBytes := bytesSince + size
	if bytesSince+size > MaxRecommendedTxSize {
		sigAfter = newLast - 1
		newBytes = 0
	}
	return appendPlan{
		NewTxs:    newTxs,
		NewLast:   newLast,
		Bytes:     newBytes,
		SigAfter:  sigAfter,
		Signature: sig,
	}, false
}

func (cv *CoValue) applyPlans(header []byte, plans []appendPlan, deleted bool) {
	if cv.Header == nil && len(header) > 0 {
		cv.Header = append([]byte(nil), header...)
	}
	for _, pl := range plans {
		if pl.Noop {
			continue
		}
		s := cv.ensureSession(pl.SessionID)
		s.Txs = append(s.Txs, pl.NewTxs...)
		s.LastSignature = pl.Signature
		s.BytesSinceLastSignature = pl.Bytes
		if pl.SigAfter >= 0 {
			if s.SignatureAfter == nil {
				s.SignatureAfter = map[int]string{}
			}
			s.SignatureAfter[pl.SigAfter] = pl.Signature
		}
	}
	if deleted {
		cv.Deleted = true
	}
}

// TxSize matches getTransactionSize: private payloads are measured by
// encryptedChanges, trusting payloads by the stringified changes.
func TxSize(tx []byte) int {
	var probe struct {
		Privacy          string `json:"privacy"`
		EncryptedChanges string `json:"encryptedChanges"`
		Changes          string `json:"changes"`
	}
	if err := json.Unmarshal(tx, &probe); err != nil {
		return len(tx)
	}
	if probe.Privacy == "private" {
		return len(probe.EncryptedChanges)
	}
	return len(probe.Changes)
}

type piece struct {
	includeHeader bool
	order         []string
	sessions      map[string]*pieceSession
	expect        map[string]int
}

type pieceSession struct {
	after  int
	txs    []json.RawMessage
	last   string
	hasSig bool
}

func newPiece() *piece {
	return &piece{sessions: map[string]*pieceSession{}}
}

func (p *piece) addTx(sessionID string, tx []byte, txIdx int, sig string) {
	sc := p.sessions[sessionID]
	raw := json.RawMessage(tx)
	if sc == nil {
		p.sessions[sessionID] = &pieceSession{
			after:  txIdx,
			txs:    []json.RawMessage{raw},
			last:   sig,
			hasSig: sig != "",
		}
		p.order = append(p.order, sessionID)
		return
	}
	sc.txs = append(sc.txs, raw)
	sc.last = sig
	sc.hasSig = sig != ""
}

// BuildContentPieces ports VerifiedState.newContentSince. peer == nil means
// the peer has nothing. The returned messages are ready to write on the socket.
func BuildContentPieces(cv *CoValue, peer *KnownState) [][]byte {
	if cv == nil || cv.Header == nil {
		return nil
	}
	current := newPiece()
	pieces := []*piece{current}
	pieceSize := 0

	startNew := func() {
		current = newPiece()
		pieces = append(pieces, current)
		pieceSize = 0
	}
	moveSession := func(sessionID string) {
		sc := current.sessions[sessionID]
		if sc == nil {
			return
		}
		delete(current.sessions, sessionID)
		current.order = removeString(current.order, sessionID)
		np := newPiece()
		np.sessions[sessionID] = sc
		np.order = []string{sessionID}
		// Insert immediately before the current (last) piece.
		pieces = append(pieces, nil)
		copy(pieces[len(pieces)-1:], pieces[len(pieces)-2:])
		pieces[len(pieces)-2] = np
	}

	var sessionSent map[string]int
	if peer != nil {
		sessionSent = peer.Sessions
	}

	for _, sid := range cv.SessionOrder {
		if cv.Deleted && !IsDeleteSession(sid) {
			continue
		}
		log := cv.Sessions[sid]
		if log == nil {
			continue
		}
		startFrom := 0
		if sessionSent != nil {
			startFrom = sessionSent[sid]
		}
		if startFrom < 0 {
			startFrom = 0
		}
		currentSessionSize := 0
		for txIdx := startFrom; txIdx < len(log.Txs); txIdx++ {
			isLast := txIdx == len(log.Txs)-1
			tx := log.Txs[txIdx]
			currentSessionSize += TxSize(tx)
			if sig, ok := log.SignatureAfter[txIdx]; ok && sig != "" {
				current.addTx(sid, tx, txIdx, sig)
				moveSession(sid)
				currentSessionSize = 0
				continue
			}
			if isLast {
				current.addTx(sid, tx, txIdx, log.LastSignature)
				if currentSessionSize > MaxRecommendedTxSize {
					moveSession(sid)
				} else if pieceSize+currentSessionSize > MaxRecommendedTxSize {
					startNew()
				} else {
					pieceSize += currentSessionSize
				}
				continue
			}
			current.addTx(sid, tx, txIdx, "")
		}
	}

	includeHeader := peer == nil || !peer.Header
	if includeHeader {
		pieces[0].includeHeader = true
	}

	var withContent []*piece
	for _, p := range pieces {
		if p.includeHeader || len(p.sessions) > 0 {
			withContent = append(withContent, p)
		}
	}
	if len(withContent) == 0 {
		return nil
	}
	if len(withContent) > 1 {
		target := map[string]int{}
		if sessionSent != nil {
			target = sessionSent
		}
		withContent[0].expect = KnownStateToSend(cv.Known().Sessions, target)
	}

	priority := PriorityFromHeader(cv.Header)
	out := make([][]byte, 0, len(withContent))
	for _, p := range withContent {
		out = append(out, encodePiece(cv, p, priority))
	}
	return out
}

func removeString(xs []string, s string) []string {
	out := make([]string, 0, len(xs))
	for _, x := range xs {
		if x != s {
			out = append(out, x)
		}
	}
	return out
}

// encodePiece writes the content message with session keys in piece order.
// encoding/json sorts map keys, and a delete session in the same message is
// processed by the client in object order.
func encodePiece(cv *CoValue, p *piece, priority int) []byte {
	var buf bytes.Buffer
	buf.WriteString(`{"action":"content","id":`)
	id, _ := json.Marshal(cv.ID)
	buf.Write(id)
	if p.includeHeader && len(cv.Header) > 0 {
		buf.WriteString(`,"header":`)
		buf.Write(cv.Header)
	}
	buf.WriteString(`,"priority":`)
	buf.WriteString(strconv.Itoa(priority))
	buf.WriteString(`,"new":{`)
	first := true
	for _, sid := range p.order {
		sc := p.sessions[sid]
		if sc == nil {
			continue
		}
		if !first {
			buf.WriteByte(',')
		}
		first = false
		key, _ := json.Marshal(sid)
		buf.Write(key)
		buf.WriteString(`:{"after":`)
		buf.WriteString(strconv.Itoa(sc.after))
		buf.WriteString(`,"newTransactions":[`)
		for i, tx := range sc.txs {
			if i > 0 {
				buf.WriteByte(',')
			}
			buf.Write(tx)
		}
		buf.WriteString(`],"lastSignature":`)
		sig, _ := json.Marshal(sc.last)
		buf.Write(sig)
		buf.WriteByte('}')
	}
	buf.WriteByte('}')
	if len(p.expect) > 0 {
		buf.WriteString(`,"expectContentUntil":`)
		expect, err := json.Marshal(p.expect)
		if err == nil {
			buf.Write(expect)
		} else {
			buf.WriteString(`{}`)
		}
	}
	buf.WriteByte('}')
	return buf.Bytes()
}

type knownJSON struct {
	Action       string         `json:"action"`
	ID           string         `json:"id"`
	Header       bool           `json:"header"`
	Sessions     map[string]int `json:"sessions"`
	IsCorrection bool           `json:"isCorrection,omitempty"`
}

func marshalKnown(action, id string, header bool, sessions map[string]int, correction bool) []byte {
	if sessions == nil {
		sessions = emptySessions()
	}
	buf, err := json.Marshal(knownJSON{
		Action:       action,
		ID:           id,
		Header:       header,
		Sessions:     sessions,
		IsCorrection: correction,
	})
	if err != nil {
		return nil
	}
	return buf
}

// PriorityFromHeader matches getPriorityFromHeader.
func PriorityFromHeader(header []byte) int {
	if len(bytes.TrimSpace(header)) == 0 {
		return PriorityMedium
	}
	var h struct {
		Type    string `json:"type"`
		Ruleset struct {
			Type string `json:"type"`
		} `json:"ruleset"`
		Meta json.RawMessage `json:"meta"`
	}
	if err := json.Unmarshal(header, &h); err != nil {
		return PriorityMedium
	}
	metaType := metaTypeOf(h.Meta)
	if metaType == "account" || h.Ruleset.Type == "group" {
		return PriorityHigh
	}
	if h.Type == "costream" && metaType == "binary" {
		return PriorityLow
	}
	return PriorityMedium
}

func metaTypeOf(meta json.RawMessage) string {
	meta = bytes.TrimSpace(meta)
	if len(meta) == 0 || meta[0] != '{' {
		return ""
	}
	var m struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(meta, &m); err != nil {
		return ""
	}
	return m.Type
}
