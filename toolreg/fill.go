package toolreg

// A package's one call (packages, kind tool): an api run whose path and body
// hold references to the tool's inputs, {inputs.<name>}. Here is the one
// reading of a reference, for the package check and for the call.

import (
	"encoding/json"
	"regexp"
	"strings"
)

// inputRef is a reference to an input, in a package's call.
var inputRef = regexp.MustCompile(`\{inputs\.([a-z][a-z0-9_]{0,63})\}`)

// InputRefs are the inputs s names, in order, and whether s is one reference
// and nothing else. ok is false when s holds the start of a reference that is
// none, such as {inputs.Name}, {steps.x} or $inputs.x: sent as text, it would
// be a mistake nobody sees.
func InputRefs(s string) (names []string, alone, ok bool) {
	for _, m := range inputRef.FindAllStringSubmatch(s, -1) {
		names = append(names, m[1])
		alone = m[0] == s
	}
	rest := inputRef.ReplaceAllString(s, "")
	for _, start := range []string{"{inputs", "{steps", "$inputs"} {
		if strings.Contains(rest, start) {
			return nil, false, false
		}
	}
	return names, alone, true
}

// FillInputs is v, a value of a package's call, with its references filled
// from args in one pass, so a value that holds a reference is never read as
// one. A reference that stands alone takes its input's value, whatever its
// type; has is false when that input is absent, and an object or a list then
// leaves it out. Inside a text an input is written as text, an absent one as
// nothing.
func FillInputs(v any, args map[string]any) (filled any, has bool) {
	switch v := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(v))
		for k, e := range v {
			if f, has := FillInputs(e, args); has {
				out[k] = f
			}
		}
		return out, true
	case []any:
		out := make([]any, 0, len(v))
		for _, e := range v {
			if f, has := FillInputs(e, args); has {
				out = append(out, f)
			}
		}
		return out, true
	case string:
		if names, alone, _ := InputRefs(v); alone {
			val, has := args[names[0]]
			return val, has
		}
		return inputRef.ReplaceAllStringFunc(v, func(m string) string {
			return InputText(args[inputRef.FindStringSubmatch(m)[1]])
		}), true
	}
	return v, true
}

// InputText is an input's value as text: a string as it is, nothing for an
// absent one, and any other value as JSON.
func InputText(v any) string {
	switch v := v.(type) {
	case nil:
		return ""
	case string:
		return v
	}
	b, _ := json.Marshal(v)
	return string(b)
}
