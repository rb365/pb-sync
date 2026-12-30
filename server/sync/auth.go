package sync

import (
	"database/sql"
	"errors"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/pocketbase/pocketbase/core"
	"github.com/pocketbase/pocketbase/tools/security"
)

// A socket ends with its login: when the token expires (sweepLogins), and when
// PocketBase would no longer accept the token because the user was deleted or
// the record's tokenKey changed, as after a new password (checkLogin).

// login is what a connection's token proved.
type login struct {
	coll, user string
	key        string    // the record's tokenKey, part of the key its tokens are signed with
	exp        time.Time // zero: the token does not expire
	pos        uint64    // the loop's position before the record was read
}

func (l *login) expired(now time.Time) bool { return !l.exp.IsZero() && !now.Before(l.exp) }

const (
	msgBadToken = "invalid or expired token"
	msgExpired  = "the token has expired"
	msgRevoked  = "the token is no longer valid"
)

func (e *Engine) login(token string) (*login, error) {
	l := &login{pos: e.pos.Load()}
	rec, err := e.app.FindAuthRecordByToken(token, core.TokenTypeAuth)
	if err != nil {
		return nil, errors.New(msgBadToken)
	}
	l.coll, l.user, l.key = rec.Collection().Name, rec.Id, rec.TokenKey()
	if e.schema[l.coll] == nil {
		// e.g. _superusers: the loop would not see its records change
		return nil, errors.New("users of this collection cannot connect")
	}
	claims, err := security.ParseUnverifiedJWT(token) // verified above
	if err != nil {
		return nil, errors.New(msgBadToken)
	}
	exp, err := claims.GetExpirationTime()
	if err != nil {
		return nil, errors.New(msgBadToken)
	}
	if exp != nil {
		l.exp = exp.Time
	}
	return l, nil
}

// authRow is a changed row of an auth collection.
type authRow struct{ coll, id string }

// checkLogins drops the connections whose login a batch may have ended: those
// of the changed users, and new ones that authenticated before an auth row
// changed and arrived after the loop had processed that change.
func (e *Engine) checkLogins(sn *snap, changed map[authRow]bool, authSeq uint64, reqs []request) {
	if len(changed) > 0 {
		for _, c := range e.conns {
			if changed[authRow{c.login.coll, c.user}] {
				e.checkLogin(sn, c, c.login)
			}
		}
	}
	for _, r := range reqs {
		if r.kind == reqConn && e.authSeq > r.c.login.pos {
			e.checkLogin(sn, r.c, r.c.login)
		}
	}
	e.authSeq = max(e.authSeq, authSeq)
}

// checkLogin compares a login with the user's record now; false: the
// connection has been dropped.
func (e *Engine) checkLogin(sn *snap, c *conn, l *login) bool {
	var key string
	err := sn.tx.QueryRow("SELECT tokenKey FROM "+quoteIdent(l.coll)+" WHERE id = ?", l.user).Scan(&key)
	if err == nil && key == l.key {
		return true
	}
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		e.app.Logger().Error("pbsync: check of a login failed", "error", err)
	}
	e.expel(c, msgRevoked)
	return false
}

// sweepLogins drops the connections whose token has expired (every Options.AuthSweep).
func (e *Engine) sweepLogins(now time.Time) {
	for _, c := range e.conns {
		if c.login.expired(now) {
			e.expel(c, msgExpired)
		}
	}
}

// expel tells a client that its login has ended and closes the connection.
func (e *Engine) expel(c *conn, msg string) {
	if c.closed {
		return
	}
	c.expelled.Store(true)
	e.sendTo(c, message{protoErr("auth", msg)})
	e.dropConn(c) // the writer sends what is queued, then closes the socket
}

// reauth handles a second auth message on the reader goroutine: a new token of
// the same user takes the place of the old one. It returns the token's expiry.
func (e *Engine) reauth(c *conn, token string) (exp time.Time) {
	l, err := e.login(token)
	if err == nil && (l.user != c.user || l.coll != c.coll) {
		err = errors.New("the token belongs to another user")
	}
	if err != nil {
		e.refuse(c, err.Error())
		return
	}
	e.push(request{kind: reqAuth, c: c, login: l})
	return l.exp
}

// refuse has the loop expel the connection; its reader ignores what still arrives.
func (e *Engine) refuse(c *conn, msg string) {
	c.expelled.Store(true)
	e.push(request{kind: reqExpel, c: c, id: msg})
}

// checkOrigin applies Options.Origins to an upgrade request. A request without
// an Origin header is not from a browser. A page served by this server itself
// (the Origin's host is the request's) is always allowed: browsers send Origin
// for same-origin sockets too, and the list is usually written for the others.
func (e *Engine) checkOrigin(r *http.Request) bool {
	origin := r.Header.Get("Origin")
	if len(e.opts.Origins) == 0 || origin == "" || slices.Contains(e.opts.Origins, origin) {
		return true
	}
	u, err := url.Parse(origin)
	return err == nil && strings.EqualFold(u.Host, r.Host)
}
