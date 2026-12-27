package toolreg

import (
	"reflect"
	"testing"
)

// A reference alone keeps its input's type and an absent one leaves its place
// out; inside a text it is text; and a value is never read as a reference.
func TestFillInputs(t *testing.T) {
	t.Parallel()
	args := map[string]any{"n": 7.0, "ok": false, "o": map[string]any{"k": "v"}, "s": "{inputs.n}", "l": []any{"a"}}
	got, _ := FillInputs(map[string]any{
		"n": "{inputs.n}", "ok": "{inputs.ok}", "o": "{inputs.o}", "l": "{inputs.l}", "gone": "{inputs.gone}",
		"text": "{inputs.s} {inputs.n} {inputs.ok} {inputs.o}[{inputs.gone}]",
		"in":   map[string]any{"gone": "{inputs.gone}", "list": []any{"{inputs.gone}", "{inputs.s}", 3}},
	}, args)
	want := map[string]any{
		"n": 7.0, "ok": false, "o": map[string]any{"k": "v"}, "l": []any{"a"},
		"text": `{inputs.n} 7 false {"k":"v"}[]`,
		"in":   map[string]any{"list": []any{"{inputs.n}", 3}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got  %#v\nwant %#v", got, want)
	}
}
