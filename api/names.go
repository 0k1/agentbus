package api

// What an answer names, and who is told. A field that names a thing says so where
// it is declared, by its tag names (event.Automation says how it is written), and
// shows is the one place that asks for them: an event of an on or an automation as
// the record holds it, and the API's views of ons, automations and runs. What the
// thing itself is about, the automation of a run or the session an on delivers to,
// its route or its event's guard has asked before.

import (
	"reflect"
	"strings"
)

// named reads f's tag: the kind of what it names, the field that names it when f
// itself does not, and whether f alone is left out for who may not read that.
func named(f reflect.StructField) (kind, by string, leave bool) {
	kind, opt, _ := strings.Cut(f.Tag.Get("names"), ",")
	kind, by, _ = strings.Cut(kind, ":")
	return kind, by, opt == "leave"
}

// shows says the caller may be told v, a pointer to a struct: it may read each
// thing v names. A field tagged leave that names one it may not read is taken out
// of v in place, and of a list the items that do; r.left says which. A session or a
// turn is asked by action, which reads the like of v in that session.
func (r *eventReader) shows(v any, action string) bool {
	return r.all || r.walk(reflect.ValueOf(v), action)
}

func (r *eventReader) walk(v reflect.Value, action string) bool {
	switch v.Kind() {
	case reflect.Pointer:
		return v.IsNil() || r.walk(v.Elem(), action)
	case reflect.Slice:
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
		if !f.IsExported() {
			continue
		}
		kind, by, leave := named(f)
		in := v.Field(i)
		reads := func(x reflect.Value) bool { return x.Len() == 0 || r.names(kind, x.String(), action) }
		ok := true
		switch {
		case kind == "":
			ok = r.walk(in, action)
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
		r.left = append(r.left, jsonName(f))
	}
	return true
}

// nameKinds are the kinds of thing a tag may name.
var nameKinds = []string{"session", "turn", "run", "automation", "agent", "key"}

// names says the caller reads the thing of kind that value names.
func (r *eventReader) names(kind, value, action string) bool {
	switch kind {
	case "session":
		return r.c.keepsIn(action, value)
	case "turn":
		return r.turn(action, value)
	case "run":
		return r.run(value)
	case "automation":
		return r.automation(value)
	case "agent":
		return r.agentCalled(value)
	case "key":
		return r.key(value, "")
	}
	return false
}
