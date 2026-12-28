package redact

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestTextHidesNoMoreThanAStringOfJSON(t *testing.T) {
	const key = "sk-ant-abcdefghijklmnop"
	for _, c := range []struct{ name, in, want string }{
		{"a label in one entry leaves the next", `[{"n":1,"title":"credentials: skip two tests"},{"n":2,"title":"second"}]`,
			`[{"n":1,"title":"credentials: [hidden]"},{"n":2,"title":"second"}]`},
		{"a header in a body", `{"body":"send Authorization: Bearer abc\nand more","state":"open"}`,
			`{"body":"send Authorization: [hidden]","state":"open"}`},
		{"a key that names a secret", `{"token":"plain words","next":"kept"}`, `{"token":"[hidden]","next":"kept"}`},
		{"a number under one", `{"password":1234,"id":1234}`, `{"password":"[hidden]","id":1234}`},
		{"all that is under one", `{"credentials":{"user":"ann","ids":[7,"x"]},"id":7}`,
			`{"credentials":{"user":"[hidden]","ids":["[hidden]","[hidden]"]},"id":7}`},
		{"true and null stay", `{"token":null,"secret":true}`, `{"token":null,"secret":true}`},
		{"a bare key is none", `{"key":"PROJ-12","max_tokens":5}`, `{"key":"PROJ-12","max_tokens":5}`},
		{"a known shape anywhere, a key's name too", `{"a":["x ` + key + ` y"],"` + key + `":1}`, `{"a":["x [hidden] y"],"[hidden]":1}`},
		{"JSON a string holds", `{"text":"{\"api_key\":\"abc\"}","id":1}`, `{"text":"{\"api_key\":[hidden]","id":1}`},
		{"space and escapes stay", " [ \"a\\u0041\" , 1.50 ]\n", " [ \"a\\u0041\" , 1.50 ]\n"},
	} {
		got := Text(c.in)
		if got != c.want {
			t.Errorf("%s:\n got %s\nwant %s", c.name, got, c.want)
		}
		if !json.Valid([]byte(got)) {
			t.Errorf("%s: no longer JSON: %s", c.name, got)
		}
		if again := Text(got); again != got {
			t.Errorf("%s: a second pass changes it to %s", c.name, again)
		}
	}
}

func TestTextThatIsNoJSONIsAString(t *testing.T) {
	for _, s := range []string{"", "plain", "password: a b\nc", `[{"title":"token: x"`, `"token: x"`, "{} token: x"} {
		if got := Text(s); got != String(s) {
			t.Errorf("Text(%q) = %q, String gives %q", s, got, String(s))
		}
	}
}

func TestTextHidesWhatWasRemembered(t *testing.T) {
	const held = "held-value-of-this-process-1"
	Known.Remember(held)
	if got := Text(`{"a":"x ` + held + `","b":"y"}`); strings.Contains(got, held) || !strings.Contains(got, `"b":"y"`) {
		t.Errorf("got %s", got)
	}
}
