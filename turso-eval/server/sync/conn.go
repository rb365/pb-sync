package sync

import (
	"encoding/json"
	"net/http"
	"time"

	"github.com/gorilla/websocket"
	"github.com/pocketbase/pocketbase/core"
)

// conn is one WebSocket connection. subs and closed are owned by the loop;
// only the loop writes to send (and closes it).
type conn struct {
	id     uint64
	user   string
	ws     *websocket.Conn
	send   chan []byte
	subs   map[string]*connSub
	closed bool
}

func (c *conn) closeNow() { _ = c.ws.Close() }

var upgrader = websocket.Upgrader{
	ReadBufferSize:    4096,
	WriteBufferSize:   16384,
	EnableCompression: false, // no permessage-deflate
	CheckOrigin:       func(*http.Request) bool { return true },
}

type inMsg struct {
	T     string  `json:"t"`
	Token string  `json:"token"`
	ID    string  `json:"id"`
	Q     string  `json:"q"`
	M     string  `json:"m"`
	Args  Args    `json:"args"`
	Since *uint64 `json:"since"`
}

func protoErr(code, msg string) []byte {
	return []byte(`{"t":"err","code":` + jq(code) + `,"message":` + jq(msg) + `}`)
}

// HandleWS serves the sync protocol on a WebSocket.
func (e *Engine) HandleWS(re *core.RequestEvent) error {
	ws, err := upgrader.Upgrade(re.Response, re.Request, nil)
	if err != nil {
		return nil // the upgrader has answered
	}
	// The HTTP server's read/write deadlines stay on a hijacked connection.
	_ = ws.NetConn().SetDeadline(time.Time{})
	ws.SetReadLimit(1 << 20)

	// The first message must authenticate.
	_ = ws.SetReadDeadline(time.Now().Add(30 * time.Second))
	var m inMsg
	_, data, err := ws.ReadMessage()
	if err == nil {
		err = json.Unmarshal(data, &m)
	}
	if err != nil || m.T != "auth" {
		_ = ws.WriteMessage(websocket.TextMessage, protoErr("proto", "expected auth"))
		ws.Close()
		return nil
	}
	rec, err := e.app.FindAuthRecordByToken(m.Token, core.TokenTypeAuth)
	if err != nil {
		_ = ws.WriteMessage(websocket.TextMessage, protoErr("auth", "invalid or expired token"))
		ws.Close()
		return nil
	}
	_ = ws.SetReadDeadline(time.Time{})
	c := &conn{id: e.connSeq.Add(1), user: rec.Id, ws: ws,
		send: make(chan []byte, e.opts.Queue), subs: map[string]*connSub{}}
	hello := `{"t":"hello","user":` + jq(c.user) + `,"build":` + jq(e.opts.Build) + `}`
	if err := ws.WriteMessage(websocket.TextMessage, []byte(hello)); err != nil {
		ws.Close()
		return nil
	}
	go c.writer()
	e.push(request{kind: reqConn, c: c})
	defer e.push(request{kind: reqGone, c: c})

	for {
		_, data, err := ws.ReadMessage()
		if err != nil {
			ws.Close()
			return nil
		}
		var m inMsg
		if err := json.Unmarshal(data, &m); err != nil {
			e.push(request{kind: reqRaw, c: c, msg: protoErr("proto", "bad json")})
			continue
		}
		switch m.T {
		case "sub":
			e.push(request{kind: reqSub, c: c, id: m.ID, query: m.Q, args: m.Args, since: m.Since})
		case "unsub":
			e.push(request{kind: reqUnsub, c: c, id: m.ID})
		case "call":
			// Inline, not in a goroutine: calls from one connection run in the
			// order they were sent (as Meteor does), at the cost of not reading
			// that connection's next message until the method returns.
			e.call(c, m.ID, m.M, m.Args)
		default:
			e.push(request{kind: reqRaw, c: c, msg: protoErr("proto", "unknown message type "+jq(m.T))})
		}
	}
}

// writer sends queued frames until the loop closes the queue.
func (c *conn) writer() {
	for msg := range c.send {
		_ = c.ws.SetWriteDeadline(time.Now().Add(10 * time.Second))
		if err := c.ws.WriteMessage(websocket.TextMessage, msg); err != nil {
			c.ws.Close()
			for range c.send { // drain until the loop drops the connection
			}
			return
		}
	}
	c.ws.Close()
}
