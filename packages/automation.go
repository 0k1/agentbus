package packages

// The automation kind: on, what starts it, and steps, each a tool with its
// inputs. A step starts once all it needs have ended: those its needs names, or
// with no needs the step written before it. It reads the automation's inputs
// ({inputs.<name>}) and what a step it needs, directly or through others, ended
// with ({steps.<id>.<field>}). This checks all the file says of itself; whether
// a step's tool is there and takes its inputs is the API's to know
// (api.CheckAutomation).
//
// What a later release brings is refused by its name, so a file written for
// one never runs here as something less than it says.

import (
	"regexp"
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
	Uses string         `json:"uses" doc:"The tool it calls: a tool package's name, such as ask_agent; an integration's tool as <integration>/<tool>, such as github/list_pull_requests, with the integration in needs.integrations; or call_api, one call on this API."`
	With map[string]any `json:"with,omitempty" doc:"The tool's inputs. For call_api: method, path and body. {inputs.<name>} is an input's value, and {steps.<id>.result} or {steps.<id>.<field>} what a step it needs ended with, directly or through others. Alone, a reference keeps its value's type; inside a text it is written as text."`
	// Needs is nil for a step that says nothing, and empty for needs: [].
	Needs []string `json:"needs,omitzero" doc:"The steps that must have ended completed before it starts, by id. Absent: the step written before it. Empty: none, so it starts at once."`
}

// NeedsOf are the ids of the steps that step i of p needs directly.
func (p Package) NeedsOf(i int) []string {
	if n := p.Steps[i].Needs; n != nil || i == 0 {
		return n
	}
	return []string{p.Steps[i-1].ID}
}

// serviceTool is a step's uses that names an integration's tool, as an
// integration package names both.
var serviceTool = regexp.MustCompile(`^([a-z]{1,32})/([a-z]+(?:_[a-z]+)*)$`)

// ServiceTool is the integration and the tool s uses, when it uses one.
func (s AutomationStep) ServiceTool() (integration, tool string, ok bool) {
	m := serviceTool.FindStringSubmatch(s.Uses)
	if m == nil {
		return "", "", false
	}
	return m[1], m[2], true
}

// The words of a refusal of something a later release brings.
const notYet = "is not in this release; take it out"

// laterSteps are a step's.
var laterSteps = map[string]string{
	"keep_session": notYet + ": a later step goes on in an earlier one's session with session: \"{steps.<id>.session}\"",
}

// automationOf fills p's own fields from m, an automation package, and checks
// them.
func automationOf(p *Package, m map[string]any) *Refusal {
	if p.Package == "runs" {
		return refuse("package", "runs is the word of a route (GET /api/v0/automations/runs); pick another name")
	}
	if r := onOf(p, m); r != nil {
		return r
	}
	if r := stepsOf(p, m); r != nil {
		return r
	}
	if r := reportToOf(p, m); r != nil {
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
	return checkRefs(*p, outs, "outputs", nil)
}

// reportToOf reads report_to: a session's id, or inputs that make one. It is
// known when the run starts, so it reads no step.
func reportToOf(p *Package, m map[string]any) *Refusal {
	const how = "must be a session's id, or an input that holds one, such as \"{inputs.session}\"; leave it out for the session whose turn starts the run"
	v, there := m["report_to"]
	if !there {
		return nil
	}
	if p.ReportTo, _ = v.(string); strings.TrimSpace(p.ReportTo) == "" {
		return refuse("report_to", how)
	}
	refs, _, _ := toolreg.FileRefs(p.ReportTo)
	for _, ref := range refs {
		if ref.Step != "" {
			return refuse("report_to", "reads step %s, and it is needed as the run starts; it %s", ref.Step, how)
		}
	}
	return checkRefs(*p, p.ReportTo, "report_to", nil)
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
			if !contains([]string{"id", "uses", "with", "needs"}, k) {
				return refuse(field+"."+k, "is not a field of a step; a step has id, uses, with and needs")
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
		service, _, isService := s.ServiceTool()
		switch {
		case isService && (p.Needs == nil || !contains(p.Needs.Integrations, service)):
			return refuse(field+".uses", "uses integration %s, which is not in needs.integrations; add it there", service)
		case isService:
		case strings.Contains(s.Uses, "/"):
			return refuse(field+".uses", "must be <integration>/<tool> for an integration's tool, as its package names both, such as github/list_pull_requests")
		case !NameShape.MatchString(s.Uses):
			return refuse(field+".uses", "is required: a tool package's name, such as ask_agent, an integration's tool, such as github/list_pull_requests, or call_api")
		}
		if v, there := sm["with"]; there {
			if s.With, ok = v.(map[string]any); !ok {
				return refuse(field+".with", "must be an object of the tool's inputs")
			}
		}
		if v, there := sm["needs"]; there {
			var r *Refusal
			if s.Needs, r = stepNeeds(v, field+".needs"); r != nil {
				return r
			}
		}
		p.Steps = append(p.Steps, s)
	}
	before, r := before(*p)
	if r != nil {
		return r
	}
	for i, s := range p.Steps {
		if r := checkRefs(*p, s.With, "steps["+strconv.Itoa(i)+"].with", before[s.ID]); r != nil {
			return r
		}
	}
	return nil
}

// stepNeeds reads a step's needs: a list of ids, which may be empty.
func stepNeeds(v any, field string) ([]string, *Refusal) {
	list, ok := v.([]any)
	if !ok {
		return nil, refuse(field, "must be a list of step ids; [] starts the step at once, and with no needs it waits for the step written before it")
	}
	out := []string{}
	for i, e := range list {
		id, ok := e.(string)
		if !ok || !NameShape.MatchString(id) {
			return nil, refuse(field+"["+strconv.Itoa(i)+"]", "must be the id of one step")
		}
		if contains(out, id) {
			return nil, refuse(field+"["+strconv.Itoa(i)+"]", "%s is listed twice", id)
		}
		out = append(out, id)
	}
	return out, nil
}

// before is, for each step of p by its id, the steps it needs, directly or
// through others: those that have ended when it starts. A need that names no
// step is refused, and a circle, at a step of it that writes its needs.
func before(p Package) (map[string]map[string]bool, *Refusal) {
	at := map[string]int{}
	for i, s := range p.Steps {
		at[s.ID] = i
	}
	for i, s := range p.Steps {
		for n, id := range s.Needs {
			if _, there := at[id]; !there {
				return nil, refuse("steps["+strconv.Itoa(i)+"].needs["+strconv.Itoa(n)+"]", "%s is no step of this file; name one that is", id)
			}
		}
	}
	out := map[string]map[string]bool{}
	var visit func(i int, path []string) *Refusal
	visit = func(i int, path []string) *Refusal {
		id := p.Steps[i].ID
		for n, on := range path {
			if on != id {
				continue
			}
			for _, in := range path[n:] {
				if p.Steps[at[in]].Needs != nil {
					return refuse("steps["+strconv.Itoa(at[in])+"].needs", "goes in a circle, so none of its steps could start: %s", strings.Join(append(path[n:], id), " needs "))
				}
			}
		}
		if out[id] != nil {
			return nil
		}
		all := map[string]bool{}
		for _, need := range p.NeedsOf(i) {
			if r := visit(at[need], append(path[:len(path):len(path)], id)); r != nil {
				return r
			}
			all[need] = true
			for up := range out[need] {
				all[up] = true
			}
		}
		out[id] = all
		return nil
	}
	for i := range p.Steps {
		if r := visit(i, nil); r != nil {
			return nil, r
		}
	}
	return out, nil
}

// checkRefs checks each reference in v, at field: an input the package has, or a
// step: one of before, or any for nil.
func checkRefs(p Package, v any, field string, before map[string]bool) *Refusal {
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

func checkRef(p Package, ref toolreg.FileRef, field string, before map[string]bool) *Refusal {
	if ref.Step == "" {
		if _, there := p.input(ref.Name); !there {
			return refuse(field, "names input %s, which is not one of inputs.properties; add it there, or name one that is", ref.Name)
		}
		return nil
	}
	for _, s := range p.Steps {
		if s.ID != ref.Step {
			continue
		}
		if before == nil || before[ref.Step] {
			return nil
		}
		return refuse(field, "reads step %s, which this step does not need, so it may not have ended; add it to this step's needs", ref.Step)
	}
	return refuse(field, "reads step %s, which is no step of this file; name one that is", ref.Step)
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
