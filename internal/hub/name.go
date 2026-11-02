package hub

import (
	"errors"
	"net/http"
	"regexp"
	"strings"
)

var errBadName = errors.New("hub: bad document name")

// docNameRe matches the documents.name field pattern so a room the
// websocket accepts can also be stored as a PocketBase row.
var docNameRe = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_./-]{0,511}$`)

func cleanDocName(name string) (string, error) {
	name = strings.Trim(name, "/")
	if !docNameRe.MatchString(name) {
		return "", errBadName
	}
	for _, seg := range strings.Split(name, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return "", errBadName
		}
	}
	return name, nil
}

func documentFromAddress(raw string) (string, error) {
	doc := raw
	if i := strings.IndexByte(raw, 0); i >= 0 {
		doc = raw[:i]
	}
	return cleanDocName(doc)
}

func ywsDocName(r *http.Request) (string, error) {
	p := r.URL.Path
	switch {
	case strings.HasPrefix(p, "/yjs/"):
		p = strings.TrimPrefix(p, "/yjs/")
	case p == "/yjs":
		p = ""
	default:
		if i := strings.Index(p, "/yjs/"); i >= 0 {
			p = p[i+len("/yjs/"):]
		}
	}
	return cleanDocName(p)
}

func tokenFromRequest(r *http.Request) string {
	if t := strings.TrimSpace(r.URL.Query().Get("token")); t != "" {
		return t
	}
	h := r.Header.Get("Authorization")
	if len(h) > 7 && strings.EqualFold(h[:7], "Bearer ") {
		return strings.TrimSpace(h[7:])
	}
	return ""
}

func forceReadFromRequest(r *http.Request) bool {
	return r.URL.Query().Get("access") == "read"
}
