package ddp

import (
	"bufio"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"log"
	"net"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/pocketbase/pocketbase/core"
)

// Server is a DDP endpoint. One Server is shared by every websocket.
type Server struct {
	app core.App

	mu         sync.Mutex
	dispatchMu sync.Mutex
	sessions   map[string]*Session

	pubs    map[string]Publication
	methods map[string]MethodFunc

	trace bool
}

func NewServer(app core.App) *Server {
	return &Server{
		app:      app,
		sessions: map[string]*Session{},
		pubs:     map[string]Publication{},
		methods:  map[string]MethodFunc{},
		trace:    os.Getenv("DDP_TRACE") == "1",
	}
}

func (s *Server) Publication(p Publication) {
	s.pubs[p.Name] = p
}

func (s *Server) Method(name string, fn MethodFunc) {
	s.methods[name] = fn
}

func (s *Server) publication(name string) (Publication, bool) {
	p, ok := s.pubs[name]
	return p, ok
}

func (s *Server) method(name string) (MethodFunc, bool) {
	fn, ok := s.methods[name]
	return fn, ok
}

func (s *Server) cares(collection string) bool {
	if collection == "" {
		return false
	}
	for _, p := range s.pubs {
		for _, c := range p.Collections {
			if c == collection {
				return true
			}
		}
	}
	return false
}

func (s *Server) add(sess *Session) {
	s.mu.Lock()
	s.sessions[sess.id] = sess
	s.mu.Unlock()
}

func (s *Server) drop(sess *Session) {
	s.mu.Lock()
	if s.sessions[sess.id] == sess {
		delete(s.sessions, sess.id)
	}
	s.mu.Unlock()
}

// Dispatch fans a committed record change out to every connected session.
// PocketBase calls this from OnRecordAfter*Success, which runs on the
// goroutine that saved the record and only after the transaction commits.
func (s *Server) Dispatch(ev Event) {
	if !s.cares(ev.Collection) {
		return
	}
	s.dispatchMu.Lock()
	defer s.dispatchMu.Unlock()
	s.mu.Lock()
	sessions := make([]*Session, 0, len(s.sessions))
	for _, sess := range s.sessions {
		sessions = append(sessions, sess)
	}
	s.mu.Unlock()
	for _, sess := range sessions {
		sess.handleEvent(ev)
	}
}

// Handle upgrades an HTTP request to a DDP websocket and blocks until the
// socket closes. Meteor's raw websocket endpoint is /websocket.
func (s *Server) Handle(w http.ResponseWriter, r *http.Request) {
	conn, err := websocket.Accept(&hijackCleaner{ResponseWriter: w}, r, &websocket.AcceptOptions{
		// The demo is a local tool. simpleddp and the Vite origin must be able
		// to open the socket without an allow-list. This is not an auth check.
		InsecureSkipVerify: true,
	})
	if err != nil {
		log.Printf("ddp accept: %v", err)
		return
	}
	conn.SetReadLimit(1 << 20)
	sess := s.newSession(conn)
	sess.readLoop()
}

// hijackCleaner clears the net.Conn deadline after the upgrade. PocketBase's
// HTTP server sets ReadTimeout and WriteTimeout; those deadlines otherwise
// stick to a hijacked websocket and kill an idle chat (Go issue 32314).
type hijackCleaner struct {
	http.ResponseWriter
}

func (h hijackCleaner) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	hj := findHijacker(h.ResponseWriter)
	if hj == nil {
		return nil, nil, errors.New("websocket: response does not allow hijack")
	}
	conn, rw, err := hj.Hijack()
	if err != nil {
		return nil, nil, err
	}
	_ = conn.SetDeadline(time.Time{})
	return conn, rw, nil
}

func findHijacker(w http.ResponseWriter) http.Hijacker {
	for w != nil {
		if h, ok := w.(http.Hijacker); ok {
			return h
		}
		u, ok := w.(interface{ Unwrap() http.ResponseWriter })
		if !ok {
			return nil
		}
		w = u.Unwrap()
	}
	return nil
}

func randomID() string {
	var buf [16]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return hex.EncodeToString([]byte(time.Now().Format(time.RFC3339Nano)))
	}
	return hex.EncodeToString(buf[:])
}
