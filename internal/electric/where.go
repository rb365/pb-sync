package electric

import (
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"
)

// CompiledWhere is a safe fragment of a user WHERE clause.
// SQL is rendered with a qualifier so it can target either a real table
// or a one-row subquery. Parameters use dbx placeholders {:pN} / {:sN}.
type CompiledWhere struct {
	expr     expr
	Idents   []string
	MaxParam int
}

func CompileWhere(input string) (*CompiledWhere, error) {
	input = strings.TrimSpace(input)
	if input == "" {
		return &CompiledWhere{}, nil
	}
	if len(input) > 8000 {
		return nil, fmt.Errorf("where clause is too long")
	}
	p := &parser{src: input}
	p.tokenize()
	if p.err != nil {
		return nil, p.err
	}
	ex, err := p.parseOr()
	if err != nil {
		return nil, err
	}
	if p.peek().kind != tokEOF {
		return nil, fmt.Errorf("unexpected token %q", p.peek().lit)
	}
	cw := &CompiledWhere{expr: ex}
	seen := map[string]struct{}{}
	var walk func(expr)
	walk = func(e expr) {
		if e == nil {
			return
		}
		switch n := e.(type) {
		case *identExpr:
			if _, ok := seen[n.name]; !ok {
				seen[n.name] = struct{}{}
				cw.Idents = append(cw.Idents, n.name)
			}
		case *paramExpr:
			if n.n > cw.MaxParam {
				cw.MaxParam = n.n
			}
		case *unaryExpr:
			walk(n.inner)
		case *binaryExpr:
			walk(n.left)
			walk(n.right)
		case *listExpr:
			walk(n.inner)
			for _, it := range n.items {
				walk(it)
			}
		}
	}
	walk(ex)
	if cw.MaxParam > 64 {
		return nil, fmt.Errorf("too many where parameters")
	}
	return cw, nil
}

// SQL renders the clause. paramPrefix is "p" for the shape where and "s" for a subset where.
// An empty clause renders as "1".
func (c *CompiledWhere) SQL(qualifier, paramPrefix string) string {
	if c == nil || c.expr == nil {
		return "1"
	}
	return c.expr.sql(qualifier, paramPrefix)
}

func quoteIdent(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

type expr interface {
	sql(qualifier, paramPrefix string) string
}

type identExpr struct{ name string }

func (e *identExpr) sql(qualifier, _ string) string {
	return quoteIdent(qualifier) + "." + quoteIdent(e.name)
}

type paramExpr struct{ n int }

func (e *paramExpr) sql(_, paramPrefix string) string {
	return "{:" + paramPrefix + fmt.Sprint(e.n) + "}"
}

type stringExpr struct{ v string }

func (e *stringExpr) sql(_, _ string) string {
	return "'" + strings.ReplaceAll(e.v, "'", "''") + "'"
}

type numberExpr struct{ v string }

func (e *numberExpr) sql(_, _ string) string { return e.v }

type boolExpr struct{ v bool }

func (e *boolExpr) sql(_, _ string) string {
	if e.v {
		return "1"
	}
	return "0"
}

type nullExpr struct{}

func (e *nullExpr) sql(_, _ string) string { return "NULL" }

type unaryExpr struct {
	op    string
	inner expr
}

func (e *unaryExpr) sql(q, p string) string {
	return "(" + e.op + " " + e.inner.sql(q, p) + ")"
}

type binaryExpr struct {
	op          string
	left, right expr
}

func (e *binaryExpr) sql(q, p string) string {
	return "(" + e.left.sql(q, p) + " " + e.op + " " + e.right.sql(q, p) + ")"
}

type listExpr struct {
	op    string // IN or NOT IN
	inner expr
	items []expr
}

func (e *listExpr) sql(q, p string) string {
	parts := make([]string, len(e.items))
	for i, it := range e.items {
		parts[i] = it.sql(q, p)
	}
	return "(" + e.inner.sql(q, p) + " " + e.op + " (" + strings.Join(parts, ", ") + "))"
}

type tokenKind int

const (
	tokEOF tokenKind = iota
	tokIdent
	tokString
	tokNumber
	tokParam
	tokOp
	tokLParen
	tokRParen
	tokComma
)

type token struct {
	kind tokenKind
	lit  string
	n    int
}

type parser struct {
	src  string
	i    int
	toks []token
	pos  int
	err  error
}

func (p *parser) tokenize() {
	for p.err == nil {
		p.skipSpace()
		if p.i >= len(p.src) {
			p.toks = append(p.toks, token{kind: tokEOF})
			return
		}
		r, w := utf8.DecodeRuneInString(p.src[p.i:])
		switch r {
		case '(':
			p.toks = append(p.toks, token{kind: tokLParen, lit: "("})
			p.i += w
		case ')':
			p.toks = append(p.toks, token{kind: tokRParen, lit: ")"})
			p.i += w
		case ',':
			p.toks = append(p.toks, token{kind: tokComma, lit: ","})
			p.i += w
		case '\'':
			p.scanString()
		case '"':
			p.scanQuotedIdent()
		case '$':
			p.scanParam()
		default:
			if isIdentStart(r) {
				p.scanIdent()
			} else if r == '-' || unicode.IsDigit(r) {
				p.scanNumber()
			} else if isOpStart(r) {
				p.scanOp()
			} else {
				p.err = fmt.Errorf("unexpected character %q in where clause", r)
				return
			}
		}
		if len(p.toks) > 500 {
			p.err = fmt.Errorf("where clause is too complex")
			return
		}
	}
}

func (p *parser) skipSpace() {
	for p.i < len(p.src) {
		r, w := utf8.DecodeRuneInString(p.src[p.i:])
		if r == '-' && p.i+1 < len(p.src) && p.src[p.i+1] == '-' {
			p.err = fmt.Errorf("comments are not allowed in where clauses")
			return
		}
		if r == '/' && p.i+1 < len(p.src) && p.src[p.i+1] == '*' {
			p.err = fmt.Errorf("comments are not allowed in where clauses")
			return
		}
		if r == ';' {
			p.err = fmt.Errorf("unexpected character ';' in where clause")
			return
		}
		if !unicode.IsSpace(r) {
			return
		}
		p.i += w
	}
}

func (p *parser) scanString() {
	p.i++ // opening
	var b strings.Builder
	for p.i < len(p.src) {
		r, w := utf8.DecodeRuneInString(p.src[p.i:])
		if r == '\'' {
			if p.i+w < len(p.src) && p.src[p.i+w] == '\'' {
				b.WriteByte('\'')
				p.i += w + 1
				continue
			}
			p.i += w
			p.toks = append(p.toks, token{kind: tokString, lit: b.String()})
			return
		}
		b.WriteRune(r)
		p.i += w
	}
	p.err = fmt.Errorf("unterminated string in where clause")
}

func (p *parser) scanQuotedIdent() {
	p.i++
	var b strings.Builder
	for p.i < len(p.src) {
		r, w := utf8.DecodeRuneInString(p.src[p.i:])
		if r == '"' {
			if p.i+w < len(p.src) && p.src[p.i+w] == '"' {
				b.WriteByte('"')
				p.i += w + 1
				continue
			}
			p.i += w
			if b.Len() == 0 {
				p.err = fmt.Errorf("empty identifier")
				return
			}
			p.toks = append(p.toks, token{kind: tokIdent, lit: b.String()})
			return
		}
		b.WriteRune(r)
		p.i += w
	}
	p.err = fmt.Errorf("unterminated identifier")
}

func (p *parser) scanParam() {
	p.i++
	start := p.i
	for p.i < len(p.src) && unicode.IsDigit(rune(p.src[p.i])) {
		p.i++
	}
	if start == p.i {
		p.err = fmt.Errorf("expected parameter number after $")
		return
	}
	n := 0
	for _, c := range p.src[start:p.i] {
		n = n*10 + int(c-'0')
	}
	if n <= 0 {
		p.err = fmt.Errorf("parameter numbers start at 1")
		return
	}
	p.toks = append(p.toks, token{kind: tokParam, lit: "$" + p.src[start:p.i], n: n})
}

func (p *parser) scanIdent() {
	start := p.i
	for p.i < len(p.src) {
		r, w := utf8.DecodeRuneInString(p.src[p.i:])
		if !isIdentCont(r) {
			break
		}
		p.i += w
	}
	p.toks = append(p.toks, token{kind: tokIdent, lit: p.src[start:p.i]})
}

func (p *parser) scanNumber() {
	start := p.i
	if p.src[p.i] == '-' {
		p.i++
	}
	sawDigit := false
	for p.i < len(p.src) && unicode.IsDigit(rune(p.src[p.i])) {
		sawDigit = true
		p.i++
	}
	if p.i < len(p.src) && p.src[p.i] == '.' {
		p.i++
		for p.i < len(p.src) && unicode.IsDigit(rune(p.src[p.i])) {
			sawDigit = true
			p.i++
		}
	}
	if !sawDigit {
		p.err = fmt.Errorf("invalid number")
		return
	}
	p.toks = append(p.toks, token{kind: tokNumber, lit: p.src[start:p.i]})
}

func (p *parser) scanOp() {
	rest := p.src[p.i:]
	for _, op := range []string{"<>", "!=", "<=", ">=", "=", "<", ">"} {
		if strings.HasPrefix(rest, op) {
			p.toks = append(p.toks, token{kind: tokOp, lit: op})
			p.i += len(op)
			return
		}
	}
	p.err = fmt.Errorf("unexpected operator")
}

func isIdentStart(r rune) bool {
	return unicode.IsLetter(r) || r == '_'
}

func isIdentCont(r rune) bool {
	return unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_'
}

func isOpStart(r rune) bool {
	return r == '=' || r == '!' || r == '<' || r == '>'
}

func (p *parser) peek() token {
	if p.pos >= len(p.toks) {
		return token{kind: tokEOF}
	}
	return p.toks[p.pos]
}

func (p *parser) next() token {
	t := p.peek()
	if p.pos < len(p.toks) {
		p.pos++
	}
	return t
}

func (p *parser) parseOr() (expr, error) {
	left, err := p.parseAnd()
	if err != nil {
		return nil, err
	}
	for p.isKeyword("or") {
		p.next()
		right, err := p.parseAnd()
		if err != nil {
			return nil, err
		}
		left = &binaryExpr{op: "OR", left: left, right: right}
	}
	return left, nil
}

func (p *parser) parseAnd() (expr, error) {
	left, err := p.parseNot()
	if err != nil {
		return nil, err
	}
	for p.isKeyword("and") {
		p.next()
		right, err := p.parseNot()
		if err != nil {
			return nil, err
		}
		left = &binaryExpr{op: "AND", left: left, right: right}
	}
	return left, nil
}

func (p *parser) parseNot() (expr, error) {
	if p.isKeyword("not") {
		// NOT IN / NOT LIKE are handled inside the predicate when NOT follows a value.
		// A leading NOT wraps the next not-expression, unless it is "NOT IN" which is invalid here.
		p.next()
		inner, err := p.parseNot()
		if err != nil {
			return nil, err
		}
		return &unaryExpr{op: "NOT", inner: inner}, nil
	}
	return p.parsePred()
}

func (p *parser) parsePred() (expr, error) {
	if p.peek().kind == tokLParen {
		p.next()
		inner, err := p.parseOr()
		if err != nil {
			return nil, err
		}
		if p.peek().kind != tokRParen {
			return nil, fmt.Errorf("expected closing parenthesis")
		}
		p.next()
		return inner, nil
	}
	left, err := p.parseValue()
	if err != nil {
		return nil, err
	}
	if p.isKeyword("is") {
		p.next()
		neg := false
		if p.isKeyword("not") {
			neg = true
			p.next()
		}
		if !p.isKeyword("null") {
			return nil, fmt.Errorf("expected NULL after IS")
		}
		p.next()
		op := "IS"
		if neg {
			op = "IS NOT"
		}
		return &binaryExpr{op: op, left: left, right: &nullExpr{}}, nil
	}
	neg := false
	if p.isKeyword("not") {
		neg = true
		p.next()
	}
	if p.isKeyword("in") {
		p.next()
		items, err := p.parseList()
		if err != nil {
			return nil, err
		}
		op := "IN"
		if neg {
			op = "NOT IN"
		}
		return &listExpr{op: op, inner: left, items: items}, nil
	}
	if p.isKeyword("like") {
		p.next()
		right, err := p.parseValue()
		if err != nil {
			return nil, err
		}
		op := "LIKE"
		if neg {
			op = "NOT LIKE"
		}
		return &binaryExpr{op: op, left: left, right: right}, nil
	}
	if neg {
		return nil, fmt.Errorf("unexpected NOT")
	}
	if p.peek().kind == tokOp {
		op := p.next().lit
		right, err := p.parseValue()
		if err != nil {
			return nil, err
		}
		sqlOp := op
		if sqlOp == "!=" {
			sqlOp = "<>"
		}
		return &binaryExpr{op: sqlOp, left: left, right: right}, nil
	}
	return left, nil
}

func (p *parser) parseList() ([]expr, error) {
	if p.peek().kind != tokLParen {
		return nil, fmt.Errorf("expected ( after IN")
	}
	p.next()
	var items []expr
	if p.peek().kind == tokRParen {
		return nil, fmt.Errorf("empty IN list")
	}
	for {
		v, err := p.parseValue()
		if err != nil {
			return nil, err
		}
		items = append(items, v)
		if p.peek().kind == tokComma {
			p.next()
			continue
		}
		break
	}
	if p.peek().kind != tokRParen {
		return nil, fmt.Errorf("expected ) after IN list")
	}
	p.next()
	return items, nil
}

func (p *parser) parseValue() (expr, error) {
	t := p.peek()
	switch t.kind {
	case tokIdent:
		p.next()
		switch strings.ToLower(t.lit) {
		case "true":
			return &boolExpr{v: true}, nil
		case "false":
			return &boolExpr{v: false}, nil
		case "null":
			return &nullExpr{}, nil
		case "and", "or", "not", "in", "is", "like":
			return nil, fmt.Errorf("unexpected keyword %s", t.lit)
		default:
			return &identExpr{name: t.lit}, nil
		}
	case tokString:
		p.next()
		return &stringExpr{v: t.lit}, nil
	case tokNumber:
		p.next()
		return &numberExpr{v: t.lit}, nil
	case tokParam:
		p.next()
		return &paramExpr{n: t.n}, nil
	default:
		return nil, fmt.Errorf("expected value, got %q", t.lit)
	}
}

func (p *parser) isKeyword(word string) bool {
	t := p.peek()
	return t.kind == tokIdent && strings.EqualFold(t.lit, word)
}

// OrderItem is one term of a subset ORDER BY.
type OrderItem struct {
	Col   string
	Desc  bool
	Nulls string // "", "FIRST", "LAST"
}

func ParseOrderBy(input string) ([]OrderItem, error) {
	input = strings.TrimSpace(input)
	if input == "" {
		return nil, fmt.Errorf("order_by is empty")
	}
	if len(input) > 2000 {
		return nil, fmt.Errorf("order_by is too long")
	}
	p := &parser{src: input}
	p.tokenize()
	if p.err != nil {
		return nil, p.err
	}
	var items []OrderItem
	for {
		t := p.peek()
		if t.kind != tokIdent {
			return nil, fmt.Errorf("expected column in order_by")
		}
		name := t.lit
		if isOrderKeyword(name) {
			return nil, fmt.Errorf("expected column in order_by")
		}
		p.next()
		item := OrderItem{Col: name}
		if p.peek().kind == tokIdent {
			switch strings.ToLower(p.peek().lit) {
			case "asc":
				p.next()
			case "desc":
				item.Desc = true
				p.next()
			}
		}
		if p.isKeyword("nulls") {
			p.next()
			if p.isKeyword("first") {
				item.Nulls = "FIRST"
				p.next()
			} else if p.isKeyword("last") {
				item.Nulls = "LAST"
				p.next()
			} else {
				return nil, fmt.Errorf("expected FIRST or LAST after NULLS")
			}
		}
		items = append(items, item)
		if p.peek().kind == tokComma {
			p.next()
			continue
		}
		break
	}
	if p.peek().kind != tokEOF {
		return nil, fmt.Errorf("unexpected token %q in order_by", p.peek().lit)
	}
	return items, nil
}

func isOrderKeyword(s string) bool {
	switch strings.ToLower(s) {
	case "asc", "desc", "nulls", "first", "last", "and", "or", "not":
		return true
	default:
		return false
	}
}

func RenderOrderBy(items []OrderItem, qualifier string) string {
	parts := make([]string, len(items))
	for i, it := range items {
		dir := "ASC"
		if it.Desc {
			dir = "DESC"
		}
		s := quoteIdent(qualifier) + "." + quoteIdent(it.Col) + " " + dir
		if it.Nulls != "" {
			s += " NULLS " + it.Nulls
		}
		parts[i] = s
	}
	return strings.Join(parts, ", ")
}
