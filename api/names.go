package api

// What an answer names, and who is told. A field that names a thing says so where
// it is declared, by its tag names (event.Automation says how it is written), and
// shows is the one place that asks for them: an event of an on or an automation as
// the record holds it, and the API's views of ons, automations and runs. What the
// thing itself is about, the automation of a run or the session an on delivers to,
// its route or its event's guard has asked before.

import (
	"net/http"
	"reflect"
	"regexp"
	"strings"
	"sync"
)

// named reads f's tag: the kind of what it names, the field that names it when f
// itself does not, and whether f alone is left out for who may not read that. The
// kind text is of words AgentBus wrote, which may hold ids (tell).
func named(f reflect.StructField) (kind, by string, leave bool) {
	kind, opt, _ := strings.Cut(f.Tag.Get("names"), ",")
	kind, by, _ = strings.Cut(kind, ":")
	return kind, by, opt == "leave"
}

// shows says the caller may be told v, a pointer to a struct: it may read each
// thing v names. A field tagged leave that names one it may not read is taken out
// of v in place, and of a list the items that do, and a text has words for each such
// id (tell); r.sent says which. A session or a turn is asked by action, which reads
// the like of v in that session.
func (r *eventReader) shows(v any, action string) bool {
	return r.all || r.walk(reflect.ValueOf(v), action)
}

func (r *eventReader) walk(v reflect.Value, action string) bool {
	switch v.Kind() {
	case reflect.Pointer:
		return v.IsNil() || r.walk(v.Elem(), action)
	case reflect.Slice:
		if v.Type().Elem().Kind() == reflect.Uint8 {
			return true
		}
		for i := range v.Len() {
			if !r.walk(v.Index(i), action) {
				return false
			}
		}
		return true
	case reflect.Struct:
	default:
		return true
	}
	for i := range v.NumField() {
		f := v.Type().Field(i)
		if !f.IsExported() && !f.Anonymous { // the fields of an embedded one are sent
			continue
		}
		kind, by, leave := named(f)
		in := v.Field(i)
		reads := func(x reflect.Value) bool { return x.Len() == 0 || r.names(kind, x.String(), action) }
		ok := true
		switch {
		case kind == "":
			ok = r.walk(in, action)
		case kind == "text":
			if text := r.tell(in.String(), action); text != in.String() {
				in.SetString(text)
				r.sent[jsonName(f)] = text
			}
		case by != "":
			ok = in.Len() == 0 || reads(v.FieldByName(by))
		case in.Kind() != reflect.Slice:
			ok = reads(in)
		case leave:
			kept := reflect.MakeSlice(in.Type(), 0, in.Len())
			for i := range in.Len() {
				if reads(in.Index(i)) {
					kept = reflect.Append(kept, in.Index(i))
				}
			}
			in.Set(kept)
		default:
			for i := 0; ok && i < in.Len(); i++ {
				ok = reads(in.Index(i))
			}
		}
		if ok {
			continue
		}
		if !leave {
			return false
		}
		in.SetZero()
		r.sent[jsonName(f)] = ""
	}
	return true
}

// nameKinds are the kinds of thing a tag may name.
var nameKinds = []string{"session", "turn", "run", "automation", "agent", "key"}

// idKinds are the kinds of the ids a text may hold, by how each begins. The ids of
// sessions begin with nothing. An id is that and 16 hex digits (queue.NewID).
var idKinds = map[string]string{"": "session", "t_": "turn", "c_": "command", "ar_": "run", "am_": "automation", "a_": "agent", "key_": "key", "ws_": "workspace"}

var idIn = regexp.MustCompile(`([a-z]+_)?[0-9a-f]{16,}`)

// tell is text, which AgentBus wrote, with words in place of each id in it of a
// thing the caller may not read.
func (r *eventReader) tell(text, action string) string {
	return idIn.ReplaceAllStringFunc(text, func(id string) string {
		i := strings.IndexByte(id, '_') + 1
		kind, known := idKinds[id[:i]]
		if !known || i == 0 && len(id) != 16 || r.names(kind, id, action) {
			return id // one longer with no beginning is a digest
		}
		if kind == "agent" || kind == "automation" {
			return "an " + kind + " you may not read"
		}
		return "a " + kind + " you may not read"
	})
}

// names says the caller reads the thing of kind that value names.
func (r *eventReader) names(kind, value, action string) bool {
	switch kind {
	case "session":
		return r.c.keepsIn(action, value)
	case "turn", "command":
		return r.turn(action, value)
	case "workspace":
		return r.workspace("getWorkspace", value)
	case "run":
		return r.run(value)
	case "automation":
		if strings.HasPrefix(value, "am_") {
			value = r.automationCalled(value)
		}
		return value != "" && r.automation(value)
	case "agent":
		return r.agentCalled(value)
	case "key":
		return r.key(value, "")
	}
	return false
}

// viewTypes are the views of ons, automations and runs. An answer that holds one is
// written by writeShown: writeJSON refuses it.
var viewTypes = []reflect.Type{reflect.TypeFor[OnView](), reflect.TypeFor[RunFacts](), reflect.TypeFor[AutomationFacts](), reflect.TypeFor[AutomationView]()}

// writeShown answers with v, a pointer to an answer that holds such views, as c is
// shown it (shows).
func (a *API) writeShown(w http.ResponseWriter, c *caller, status int, v any, action string) {
	if !a.seenBy(c).shows(v, action) {
		a.internal(w) // what it is about was asked before, and is read again here
		return
	}
	encodeJSON(w, status, v)
}

var viewsIn sync.Map // reflect.Type to bool

// holdsView says a value of type t may hold one of viewTypes.
func holdsView(t reflect.Type) bool {
	if t == nil {
		return false
	}
	if is, ok := viewsIn.Load(t); ok {
		return is.(bool)
	}
	is := findsView(t, map[reflect.Type]bool{})
	viewsIn.Store(t, is)
	return is
}

func findsView(t reflect.Type, seen map[reflect.Type]bool) bool {
	if seen[t] {
		return false
	}
	seen[t] = true
	for _, v := range viewTypes {
		if t == v {
			return true
		}
	}
	switch t.Kind() {
	case reflect.Pointer, reflect.Slice, reflect.Array, reflect.Map:
		return findsView(t.Elem(), seen)
	case reflect.Struct:
		for i := range t.NumField() {
			if findsView(t.Field(i).Type, seen) {
				return true
			}
		}
	}
	return false
}
