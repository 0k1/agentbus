package redact

import (
	"bytes"
	"encoding/json"
	"strings"
)

// A JSONRule says which strings of a JSON document are matched. Nil matches
// every string, keys included: a request body, which is all conversation.
type JSONRule struct {
	// Own are the keys whose values AgentBus made itself (an event's kind and
	// ids): their values are never matched, a list's or an object's whole, so a value that was remembered
	// by mistake cannot change them. A key's name is AgentBus's too, so keys
	// are not matched either, except under Free.
	Own map[string]bool
	// Free are the keys whose values are any JSON, made by someone else (a
	// program's data, a tool's input): every string under them is matched,
	// keys included, whatever its name.
	Free map[string]bool
	// Secret says a key names a secret: every string and number under it is
	// replaced whole. With it, every other string is matched, keys included, as
	// under a nil rule.
	Secret func(key string) bool
}

// Text is s, what an outside service answered, with what String hides hidden. A name
// that says its value is a secret hides the rest of a text (String). In a JSON
// document that would take every entry after it, so there it hides no more than the
// string it stands in, or the value of the key it is, and the document stays valid.
func Text(s string) string {
	switch t := strings.TrimLeft(s, " \t\r\n"); {
	case t == "" || (t[0] != '{' && t[0] != '['), !json.Valid([]byte(s)):
		return String(s)
	}
	return string(walkStrings([]byte(s), &JSONRule{Secret: namesSecret}, func(v string) string { return String(v) }))
}

// namesSecret says String hides what follows key in a text. A bare "key" is no such
// name: an issue's key is not a secret.
func namesSecret(key string) bool { return named.MatchString(key + ":") }

// walkStrings is b, JSON, with each string the rule matches passed through
// f as its decoded text. A string f changes is encoded again; every other
// byte is kept as it was, so a key, white space and escapes stay as they
// were. A number is passed through f as its text too, but only where any
// JSON goes (a nil rule, or under a Free key), never in AgentBus's own
// fields: an all-digit cookie a tool echoes as a number is a credential
// too. A number f changes becomes a JSON string of what f made of it
// ("[hidden]"), so the document stays valid; a reader that wants a number
// there gets a string. b that is not valid JSON is matched as plain text,
// whole.
func walkStrings(b []byte, rule *JSONRule, f func(string) string) []byte {
	if !json.Valid(b) {
		return []byte(f(string(b)))
	}
	type level struct {
		object bool
		free   bool   // under a Free key
		own    bool   // under an Own key: nothing in it is matched
		key    string // an object's current key
		ownVal bool   // the current key's value is AgentBus's own
		secret bool   // under a key that names a secret
		hidVal bool   // the current key names one
	}
	var stack []level
	free := rule == nil || rule.Secret != nil
	hide := func(string) string { return Marker }
	// at is f, or hide where the value that comes is a secret.
	at := func() func(string) string {
		if top := len(stack) - 1; top >= 0 && (stack[top].secret || stack[top].hidVal) {
			return hide
		}
		return f
	}
	out := make([]byte, 0, len(b))
	expectKey := false
	for i := 0; i < len(b); {
		c := b[i]
		switch c {
		case '"':
			j := i + 1
			for b[j] != '"' {
				if b[j] == '\\' {
					j++
				}
				j++
			}
			tok := b[i : j+1]
			var s string
			_ = json.Unmarshal(tok, &s) // valid: json.Valid held
			top := len(stack) - 1
			switch {
			case top >= 0 && stack[top].own:
				out = append(out, tok...)
				expectKey = false
			case expectKey:
				if free || (top >= 0 && stack[top].free) {
					out = appendString(out, tok, s, f)
				} else {
					out = append(out, tok...)
				}
				if top >= 0 {
					stack[top].key = s
					stack[top].ownVal = !stack[top].free && rule != nil && rule.Own[s]
					stack[top].hidVal = rule != nil && rule.Secret != nil && rule.Secret(s)
				}
				expectKey = false
			case top >= 0 && stack[top].object && stack[top].ownVal:
				out = append(out, tok...)
			default:
				out = appendString(out, tok, s, at())
			}
			i = j + 1
			continue
		case '{', '[':
			fr, own, secret := free, false, false
			if top := len(stack) - 1; top >= 0 {
				l := stack[top]
				fr = l.free || (l.object && rule != nil && rule.Free[l.key])
				own = l.own || (l.object && l.ownVal)
				secret = l.secret || l.hidVal
			}
			stack = append(stack, level{object: c == '{', free: fr, own: own, secret: secret})
			expectKey = c == '{'
		case '}', ']':
			stack = stack[:len(stack)-1]
		case ',':
			expectKey = len(stack) > 0 && stack[len(stack)-1].object
		default:
			if c == '-' || '0' <= c && c <= '9' {
				j := i + 1
				for j < len(b) && strings.IndexByte("+-.eE0123456789", b[j]) >= 0 {
					j++
				}
				num := b[i:j]
				anyJSON := free
				if top := len(stack) - 1; top >= 0 {
					l := stack[top]
					anyJSON = !l.own && !(l.object && l.ownVal) &&
						(l.free || (l.object && rule != nil && rule.Free[l.key]))
				}
				if anyJSON {
					out = appendNumber(out, num, at())
				} else {
					out = append(out, num...)
				}
				i = j
				continue
			}
		}
		out = append(out, c)
		i++
	}
	return out
}

// appendNumber appends num, a JSON number, or f of its text as a JSON string
// when f changes it.
func appendNumber(out, num []byte, f func(string) string) []byte {
	s := string(num)
	if r := f(s); r != s {
		return appendString(out, nil, s, func(string) string { return r })
	}
	return append(out, num...)
}

// appendString appends tok, a JSON string whose text is s, or f(s) encoded
// again when f changes it.
func appendString(out, tok []byte, s string, f func(string) string) []byte {
	r := f(s)
	if r == s {
		return append(out, tok...)
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(r)
	return append(out, bytes.TrimRight(buf.Bytes(), "\n")...)
}
