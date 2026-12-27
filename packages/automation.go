package packages

// The automation kind: on, what starts it, and steps, each a tool with its
// inputs, run in the order written. A step reads the automation's inputs
// ({inputs.<name>}) and what a step before it ended with
// ({steps.<id>.<field>}). This checks all the file says of itself; whether a
// step's tool is there and takes its inputs is the API's to know
// (api.CheckAutomation).
//
// What a later release brings is refused by its name, so a file written for
// one never runs here as something less than it says.

import (
	"strconv"
	"strings"

	"github.com/staysup/agentbus/toolreg"
)

// MaxSteps bounds an automation's steps.
const MaxSteps = 20

// AutomationStarts is what starts an automation.
type AutomationStarts struct {
	Call *StartsByCall `json:"call,omitempty" doc:"Started by POST /api/v0/automations/{name}/runs. Always {}."`
}

// StartsByCall is on.call. It has no field yet.
type StartsByCall struct{}

// AutomationStep is one step of an automation: one call of one tool.
type AutomationStep struct {
	ID   string         `json:"id" doc:"Its name, unique in the file. Later steps read it."`
	Uses string         `json:"uses" doc:"The tool it calls: a tool package's name, such as ask_agent, or call_api, one call on this API."`
	With map[string]any `json:"with,omitempty" doc:"The tool's inputs. For call_api: method, path and body. {inputs.<name>} is an input's value, and {steps.<id>.result} or {steps.<id>.<field>} what an earlier step ended with. Alone, a reference keeps its value's type; inside a text it is written as text."`
}

// The words of a refusal of something a later release brings.
const notYet = "is not in this release; take it out"

// laterFields are an automation's fields of a later release, each with what to
// do for now.
var laterFields = map[string]string{
	"report_to": notYet + ": a run's result goes to the session whose turn started it, and is read at GET /api/v0/automations/runs/{id}",
}

// laterSteps are a step's.
var laterSteps = map[string]string{
	"needs":        notYet + ": steps run in the order written, each once the one before it has ended",
	"keep_session": notYet + ": a later step goes on in an earlier one's session with session: \"{steps.<id>.session}\"",
}

// automationOf fills p's own fields from m, an automation package, and checks
// them.
func automationOf(p *Package, m map[string]any) *Refusal {
	for k, why := range laterFields {
		if _, there := m[k]; there {
			return refuse(k, "%s", why)
		}
	}
	if p.Package == "runs" {
		return refuse("package", "runs is the word of a route (GET /api/v0/automations/runs); pick another name")
	}
	if r := onOf(p, m); r != nil {
		return r
	}
	if r := stepsOf(p, m); r != nil {
		return r
	}
	v, there := m["outputs"]
	if !there {
		return nil
	}
	outs, ok := v.(map[string]any)
	if !ok || len(outs) == 0 {
		return refuse("outputs", "must be an object of the result's parts by name; leave it out for the last step's result")
	}
	for _, k := range sortedKeys(outs) {
		if !NameShape.MatchString(k) {
			return refuse("outputs."+k, "a name is a lowercase letter, then up to 63 lowercase letters, digits and underscores")
		}
		if _, ok := outs[k].(string); !ok {
			return refuse("outputs."+k, "must be a text, such as \"{steps.%s.result}\"", p.Steps[len(p.Steps)-1].ID)
		}
	}
	p.Outputs = outs
	return checkRefs(*p, outs, "outputs", len(p.Steps))
}

func onOf(p *Package, m map[string]any) *Refusal {
	const how = "is required: what starts it. Write on: {call: {}}, started by POST /api/v0/automations/{name}/runs"
	v, there := m["on"]
	if !there {
		return refuse("on", how)
	}
	on, ok := v.(map[string]any)
	if !ok || len(on) == 0 {
		return refuse("on", how)
	}
	for _, k := range sortedKeys(on) {
		switch k {
		case "call":
			if c, ok := on[k].(map[string]any); !ok || len(c) > 0 {
				return refuse("on.call", "must be {}")
			}
			p.On = &AutomationStarts{Call: &StartsByCall{}}
		case "schedule", "event":
			return refuse("on."+k, notYet+", and write on: {call: {}}")
		default:
			return refuse("on."+k, "is nothing that starts an automation; write on: {call: {}}")
		}
	}
	return nil
}

func stepsOf(p *Package, m map[string]any) *Refusal {
	list, ok := m["steps"].([]any)
	if !ok || len(list) == 0 {
		return refuse("steps", "is required: a list of 1 to %d steps, each with id, uses and with", MaxSteps)
	}
	if len(list) > MaxSteps {
		return refuse("steps", "has %d steps, and at most %d are allowed; make two automations of it", len(list), MaxSteps)
	}
	seen := map[string]bool{}
	for i, e := range list {
		field := "steps[" + strconv.Itoa(i) + "]"
		sm, ok := e.(map[string]any)
		if !ok {
			return refuse(field, "must be an object with id, uses and with")
		}
		for _, k := range sortedKeys(sm) {
			if why := laterSteps[k]; why != "" {
				return refuse(field+"."+k, "%s", why)
			}
			if !contains([]string{"id", "uses", "with"}, k) {
				return refuse(field+"."+k, "is not a field of a step; a step has id, uses and with")
			}
		}
		var s AutomationStep
		if s.ID, _ = sm["id"].(string); !NameShape.MatchString(s.ID) {
			return refuse(field+".id", "is required: a lowercase letter, then up to 63 lowercase letters, digits and underscores")
		}
		if seen[s.ID] {
			return refuse(field+".id", "%s is another step's id; give each step its own", s.ID)
		}
		seen[s.ID] = true
		s.Uses, _ = sm["uses"].(string)
		switch {
		case strings.Contains(s.Uses, "/"):
			return refuse(field+".uses", "an integration's tool as a step "+notYet+", and ask an agent that uses it (ask_agent)")
		case !NameShape.MatchString(s.Uses):
			return refuse(field+".uses", "is required: a tool package's name, such as ask_agent, or call_api")
		}
		if v, there := sm["with"]; there {
			if s.With, ok = v.(map[string]any); !ok {
				return refuse(field+".with", "must be an object of the tool's inputs")
			}
		}
		p.Steps = append(p.Steps, s)
		if r := checkRefs(*p, s.With, field+".with", i); r != nil {
			return r
		}
	}
	return nil
}

// checkRefs checks each reference in v, at field: an input the package has, or
// one of the first before steps.
func checkRefs(p Package, v any, field string, before int) *Refusal {
	switch v := v.(type) {
	case map[string]any:
		for _, k := range sortedKeys(v) {
			if refs, _, ok := toolreg.FileRefs(k); !ok || refs != nil {
				return refuse(field, "a field's name takes no reference; write the name out")
			}
			if r := checkRefs(p, v[k], join(field, k), before); r != nil {
				return r
			}
		}
	case []any:
		for i, e := range v {
			if r := checkRefs(p, e, field+"["+strconv.Itoa(i)+"]", before); r != nil {
				return r
			}
		}
	case string:
		if strings.Contains(v, "{event.") {
			return refuse(field, "a reference to an event "+notYet)
		}
		refs, _, ok := toolreg.FileRefs(v)
		if !ok {
			return refuse(field, "holds a reference that is none; write {inputs.<name>}, {steps.<id>.result} or {steps.<id>.<field>}")
		}
		for _, ref := range refs {
			if r := checkRef(p, ref, field, before); r != nil {
				return r
			}
		}
	}
	return nil
}

func checkRef(p Package, ref toolreg.FileRef, field string, before int) *Refusal {
	if ref.Step == "" {
		if _, there := p.input(ref.Name); !there {
			return refuse(field, "names input %s, which is not one of inputs.properties; add it there, or name one that is", ref.Name)
		}
		return nil
	}
	for i, s := range p.Steps {
		if s.ID == ref.Step && i < before {
			return nil
		}
	}
	return refuse(field, "reads step %s, which is no step before this one; a step reads only steps that have ended", ref.Step)
}

// namesNeed reads an automation's needs.agents or needs.integrations: names.
func namesNeed(v any, field, of string) ([]string, *Refusal) {
	list, ok := v.([]any)
	if !ok || len(list) == 0 {
		return nil, refuse(field, "must be a list of %s names; leave it out for none", of)
	}
	var out []string
	for i, e := range list {
		s, ok := e.(string)
		if !ok || strings.TrimSpace(s) == "" || strings.ContainsAny(s, "\r\n") {
			return nil, refuse(field+"["+strconv.Itoa(i)+"]", "must be the name of one %s", of)
		}
		if contains(out, s) {
			return nil, refuse(field+"["+strconv.Itoa(i)+"]", "%s is listed twice", s)
		}
		out = append(out, s)
	}
	return out, nil
}
