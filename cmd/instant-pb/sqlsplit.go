package main

// splitSQLStatements splits a SQL script on semicolons that are not inside
// quotes, identifiers, or comments. PocketBase migrations send more than one
// statement in a single Exec, which some drivers reject.
func splitSQLStatements(script string) []string {
	var out []string
	start := 0
	inSingle, inDouble, inBacktick, inBracket := false, false, false, false
	inLineComment, inBlockComment := false, false
	for i := 0; i < len(script); i++ {
		c := script[i]
		next := byte(0)
		if i+1 < len(script) {
			next = script[i+1]
		}
		switch {
		case inLineComment:
			if c == '\n' {
				inLineComment = false
			}
		case inBlockComment:
			if c == '*' && next == '/' {
				inBlockComment = false
				i++
			}
		case inSingle:
			if c == '\'' {
				if next == '\'' {
					i++
				} else {
					inSingle = false
				}
			}
		case inDouble:
			if c == '"' {
				if next == '"' {
					i++
				} else {
					inDouble = false
				}
			}
		case inBacktick:
			if c == '`' {
				inBacktick = false
			}
		case inBracket:
			if c == ']' {
				inBracket = false
			}
		case c == '-' && next == '-':
			inLineComment = true
			i++
		case c == '/' && next == '*':
			inBlockComment = true
			i++
		case c == '\'':
			inSingle = true
		case c == '"':
			inDouble = true
		case c == '`':
			inBacktick = true
		case c == '[':
			inBracket = true
		case c == ';':
			if stmt := trimSQL(script[start:i]); stmt != "" {
				out = append(out, stmt)
			}
			start = i + 1
		}
	}
	if stmt := trimSQL(script[start:]); stmt != "" {
		out = append(out, stmt)
	}
	return out
}

func trimSQL(s string) string {
	for len(s) > 0 && (s[0] == ' ' || s[0] == '\n' || s[0] == '\t' || s[0] == '\r') {
		s = s[1:]
	}
	for len(s) > 0 && (s[len(s)-1] == ' ' || s[len(s)-1] == '\n' || s[len(s)-1] == '\t' || s[len(s)-1] == '\r') {
		s = s[:len(s)-1]
	}
	return s
}
