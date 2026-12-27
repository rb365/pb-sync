package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"github.com/gorilla/websocket"
	"io"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// Client is one benchmark client (one logged-in agent, one connection).
// All three adapters implement it. The driver never looks inside payloads except
// through OnData (bench marker scan), so the per-message work is the same for all.
type Client interface {
	// Login authenticates with email + password and keeps the resulting session
	// token. Not part of any timed phase (password hashing cost is excluded).
	Login(ctx context.Context) error
	// Connect opens the transport and authenticates it with the token from Login.
	Connect(ctx context.Context) error
	// Load subscribes the live inbox and the live conversation view and returns
	// once both are ready (initial data received).
	Load(ctx context.Context) error
	// Send writes one message through the system's normal write path and returns
	// once the write has been accepted (method result / ack / REST response).
	Send(ctx context.Context, conversation, text string) error
	// Disconnect drops the connection abruptly.
	Disconnect()
	// Reconnect reconnects and re-establishes both live views; returns when the
	// system says they are ready (resume for pbsync, full reload for PocketBase,
	// resubscribe for Meteor). "Current" is then checked by the driver.
	Reconnect(ctx context.Context) error
	// Bytes is the number of application payload bytes read so far.
	Bytes() int64
}

// ClientSpec is everything an adapter needs to know about one client.
type ClientSpec struct {
	Index     int
	BaseURL   string // http://127.0.0.1:port
	Email     string
	Password  string
	UserID    string
	Workspace string
	ViewConv  string
	// FilterWorkspace (pocketbase-simple, isolated layout only): add a workspace
	// filter to the SSE subscriptions, since the simple rule does not isolate.
	FilterWorkspace bool
	// FastLogin: see -fast-login.
	FastLogin bool
	// OnData is called for every application payload unit the client reads
	// (WebSocket message, SSE event data, REST response body) with its read time.
	OnData func(data []byte, recv time.Time)
}

func newClient(system string, spec ClientSpec) Client {
	switch systemAdapter(system) {
	case "pbsync":
		return &pbsyncClient{spec: spec}
	case "pocketbase":
		return &pbClient{spec: spec}
	case "meteor":
		return &meteorClient{spec: spec, flat: system == "meteor-flat"}
	}
	panic("unknown system " + system)
}

func systemAdapter(system string) string {
	switch system {
	case "pbsync-incremental", "pbsync-rerun":
		return "pbsync"
	case "pocketbase-join", "pocketbase-simple":
		return "pocketbase"
	case "meteor", "meteor-flat":
		return "meteor"
	}
	return ""
}

// ---- shared helpers ----

var httpTransport = &http.Transport{
	// No HTTP compression anywhere: Go would otherwise send Accept-Encoding: gzip.
	DisableCompression:  true,
	MaxIdleConns:        4096,
	MaxIdleConnsPerHost: 4096,
	// Caps REST connections (and so file descriptors and ports) at large N;
	// requests beyond it wait for a free connection. SSE uses its own transport.
	MaxConnsPerHost: 1024,
	IdleConnTimeout: 90 * time.Second,
	DialContext:     dialTCP,
	Proxy:           nil, // localhost only; never go through HTTPS_PROXY
}

var httpClient = &http.Client{Transport: httpTransport}

// sseHTTPClient uses its own transport so long-lived SSE streams do not occupy
// the idle pool used for REST calls.
var sseHTTPClient = &http.Client{Transport: &http.Transport{
	DisableCompression:  true,
	MaxIdleConnsPerHost: 4096,
	DialContext:         dialTCP,
	Proxy:               nil,
}}

// readBody reads a whole response body and counts its bytes.
func readBody(r io.Reader, ctr *atomic.Int64) ([]byte, error) {
	var buf bytes.Buffer
	n, err := buf.ReadFrom(r)
	ctr.Add(n)
	return buf.Bytes(), err
}

func randomID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// waiter is a one-shot result slot keyed by id (method calls, acks).
type waiters struct {
	mu sync.Mutex
	m  map[string]chan error
}

func (w *waiters) add(id string) chan error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.m == nil {
		w.m = map[string]chan error{}
	}
	ch := make(chan error, 1)
	w.m[id] = ch
	return ch
}

func (w *waiters) done(id string, err error) {
	w.mu.Lock()
	ch := w.m[id]
	delete(w.m, id)
	w.mu.Unlock()
	if ch != nil {
		ch <- err
	}
}

func (w *waiters) failAll(err error) {
	w.mu.Lock()
	m := w.m
	w.m = nil
	w.mu.Unlock()
	for _, ch := range m {
		ch <- err
	}
}

func waitErr(ctx context.Context, ch chan error) error {
	select {
	case err := <-ch:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

var errClosed = fmt.Errorf("connection closed")

// ---- source addresses ----
//
// One client host has ~28k ephemeral ports per (source, destination) pair
// (net.ipv4.ip_local_port_range 32768-60999). For very large N the load
// generator spreads its connections over several loopback source addresses
// (127.0.0.1, 127.0.0.2, ...; all of 127/8 is local on Linux).

var (
	sourceAddrs []*net.TCPAddr
	sourceNext  atomic.Uint64
)

func setSourceAddrs(n int) {
	sourceAddrs = nil
	for i := 1; i <= n && n > 1; i++ {
		sourceAddrs = append(sourceAddrs, &net.TCPAddr{IP: net.IPv4(127, 0, byte(i/250), byte(i%250+1))})
	}
}

func dialTCP(ctx context.Context, network, addr string) (net.Conn, error) {
	d := net.Dialer{Timeout: 20 * time.Second, KeepAlive: 30 * time.Second}
	if len(sourceAddrs) > 0 {
		d.LocalAddr = sourceAddrs[sourceNext.Add(1)%uint64(len(sourceAddrs))]
	}
	return d.DialContext(ctx, network, addr)
}

// wsDialer: no compression, small buffers (we send little; large frames are
// read into their own allocation anyway), source address spreading.
func wsDialer() *websocket.Dialer {
	return &websocket.Dialer{
		HandshakeTimeout:  30 * time.Second,
		EnableCompression: false,
		Proxy:             nil,
		NetDialContext:    dialTCP,
		ReadBufferSize:    2048,
		WriteBufferSize:   1024,
	}
}
