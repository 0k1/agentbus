package api

// An automation a schedule or an event starts. Its ons and the key its steps ask
// with are made as it is added (queue/starts.go says when they fire and what a
// restart does); here is what that key may do, and how a firing starts a run.
//
// The key has the lines the steps need and no other (linesOf), so it is known at
// add: who adds it must hold each one, or nothing is made. So a file that starts
// by itself writes out each agent, each integration and each automation it uses.
//
// Nobody gains by it. The key is below the key of who adds it, so it never does
// more, and ends with it. Added by a turn, its runs reach no further than that
// turn, as a run the turn starts does (runCaller). An event is heard only of a
// session the adder's key may watch (registerOn), asked at each firing, and all it
// gives a run is the turn, its session and its agent's name.

import (
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"strings"

	"github.com/staysup/agentbus/agents"
	"github.com/staysup/agentbus/event"
	"github.com/staysup/agentbus/ids"
	"github.com/staysup/agentbus/integration"
	"github.com/staysup/agentbus/packages"
	"github.com/staysup/agentbus/policy"
	"github.com/staysup/agentbus/queue"
	"github.com/staysup/agentbus/toolreg"
)

// What starts a run (event.Automation.Trigger).
const (
	byCall     = "call"
	byStep     = "step"
	bySchedule = "schedule"
	byEvent    = "event"
)

// called says a caller started the run of, who hears its result: not a step, a
// schedule or an event.
func called(of *event.Automation) bool {
	return of.Trigger != byStep && of.Trigger != bySchedule && of.Trigger != byEvent
}

const (
	chosenByInput  = "is filled in as it runs, and an automation a schedule or an event starts has a key of its own, made as it is added with the lines its steps need; write it out"
	automationGone = "the automation was removed"
	addCutShort    = "control stopped while it was being added, so nothing of it was made; add it again"
)

var errAutomationGone = errors.New("api: the automation was removed")

// given is the text a step gives v, a value of its call. fixed is false when an
// input of the run, a step or an event fills it.
func (c stepCall) given(s packages.AutomationStep, v any) (text string, fixed bool) {
	text, _ = v.(string)
	refs, alone, _ := toolreg.FileRefs(text)
	switch {
	case len(refs) == 0:
		return text, true
	case c.schema == nil || !alone:
		return text, false
	}
	w, there := s.With[refs[0].Name]
	if !there {
		props, _ := c.schema["properties"].(map[string]any)
		prop, _ := props[refs[0].Name].(map[string]any)
		return toolreg.InputText(prop["default"]), true
	}
	text = toolreg.InputText(w)
	refs, _, _ = toolreg.FileRefs(text)
	return text, len(refs) == 0
}

// object is what a line that allows step s's call names: the agent of a turn it
// starts, or the session, agent, integration or automation its path does. typ is
// "" for a call that names none.
func (c stepCall) object(s packages.AutomationStep) (typ, name string, fixed bool) {
	if c.turns() {
		name, fixed = c.given(s, c.run.Fields["agent"])
		return policy.Agent, name, fixed
	}
	if c.rt.at == atSession {
		typ = policy.Session
	} else if c.rt.at == atNone && slices.Contains([]string{policy.Agent, policy.Integration, policy.Automation}, c.rt.res) {
		typ = c.rt.res
	}
	i := slices.Index(strings.Split(c.rt.path, "/"), "{id}")
	if typ == "" || i < 0 {
		return "", "", true
	}
	name, fixed = c.given(s, strings.Split(c.run.Path, "/")[i])
	return typ, name, fixed
}

// opens says step s's call may open a session with no folder named.
func (c stepCall) opens(s packages.AutomationStep) bool {
	for _, f := range []string{"session", "folder", "folder_ref"} {
		if text, fixed := c.given(s, c.run.Fields[f]); fixed && text != "" {
			return false
		}
	}
	return true
}

// checkFixed refuses a step of an automation that starts by itself whose key's
// line cannot be known.
func checkFixed(s packages.AutomationStep, c stepCall) *packages.Refusal {
	if c.rt == nil {
		return nil
	}
	typ, name, fixed := c.object(s)
	switch {
	case typ == "" || typ == policy.Session:
		return nil
	case !fixed:
		return &packages.Refusal{Field: "with", Why: "the " + strings.ToLower(typ) + " it names " + chosenByInput}
	case name == "":
		return &packages.Refusal{Field: "with", Why: "names no " + strings.ToLower(typ) + ", and the key of an automation a schedule or an event starts needs a line for it; name it"}
	}
	if _, command := agents.Command(ids.AgentID(name)); command && c.turns() {
		return &packages.Refusal{Field: "with", Why: "a schedule or an event starts a saved agent's turn, never a command line"}
	}
	return nil
}

// asked is step s's call as the door will ask it, for its action and the object
// it is known to name: one not known yet is asked as every one of its type, so a
// line that refuses them all refuses it now, and one that refuses some, then.
func (c stepCall) asked(on string) policy.Ask {
	ask := policy.Ask{Action: c.rt.asks(), On: on}
	switch {
	case on != "" || c.rt.res == "":
	case c.rt.fresh:
		ask.On = policy.New(c.rt.res)
	default:
		ask.On = policy.Every(c.rt.res)
	}
	return ask
}

// ownStart is what an automation that starts by itself is added with: the lines of
// its key, and what its steps ask of the policy.
type ownStart struct {
	spec   policy.Spec
	needs  []policy.Ask
	filter *queue.OnFilter
	// shown is spec as a plan shows it to who adds it: an agent they may not read
	// by the word they sent for it, as one that is not there is. hidden are those
	// words, by the agent's own. Nothing is decided by either.
	shown  policy.Spec
	hidden map[string]string
}

// tell is text as shown says it.
func (own ownStart) tell(text string) string {
	for _, on := range sortedNames(own.hidden) {
		text = strings.ReplaceAll(text, on, own.hidden[on])
	}
	return text
}

// linesOf are the lines the key of p needs, whose every run has the inputs vals,
// and what is asked of them: one for each call of a step, what the steps of an
// automation it runs need too, as they ask with the same key, and startTurn on the agent of the session to that hears the
// result. An agent is asked as the saved one it is, as its turn's start asks, and
// shown as c, who adds it, may read it (ownStart.shown). Any other thing c may not
// read is as if it were not there (eventReader).
func (a *API) linesOf(c *caller, p packages.Package, vals map[string]any, to string) (own ownStart, bad *packages.Refusal) {
	see := a.seenBy(c)
	own.hidden = map[string]string{}
	var allow, shown []policy.Rule
	need := func(ask policy.Ask) {
		if !slices.Contains(own.needs, ask) {
			own.needs = append(own.needs, ask)
		}
	}
	lineAs := func(action, on, said string) {
		for _, x := range []struct {
			to *[]policy.Rule
			on string
		}{{&allow, on}, {&shown, said}} {
			r := policy.Rule{Action: action, On: x.on}
			if !slices.ContainsFunc(*x.to, func(y policy.Rule) bool { return y.String() == r.String() }) {
				*x.to = append(*x.to, r)
			}
		}
	}
	line := func(action, on string) { lineAs(action, on, on) }
	// hear is the line of a result's delivery to session, or why there is none.
	hear := func(session string) (why string) {
		if session == "" {
			return ""
		}
		id, why := see.reportsTo(session)
		if why == "" {
			on := a.agentResource(id)
			line("startTurn", on)
			need(policy.Ask{Action: "startTurn", On: on})
		}
		return why
	}
	uses := map[string][]policy.Level{}
	seen := map[string]bool{p.Package: true}
	var walk func(p packages.Package, vals map[string]any) *packages.Refusal
	walk = func(p packages.Package, vals map[string]any) *packages.Refusal {
		for i, s := range p.Steps {
			unknown := func(why string) *packages.Refusal {
				return &packages.Refusal{Field: "steps[" + strconv.Itoa(i) + "].uses", Why: why}
			}
			call, bad := stepCallOf(a.routes, a.stepTools(c), s)
			if bad == nil {
				bad = checkFixed(s, call)
			}
			if bad != nil {
				return &packages.Refusal{Field: "steps[" + strconv.Itoa(i) + "]." + bad.Field, Why: bad.Why}
			}
			if call.rt == nil {
				if call.kind == "" {
					return unknown("the integration " + call.run.Integration + " is not added here, or your key may not read it, so the line its call needs is not known; add it first")
				}
				need(useOf(call.run.Integration, call.kind))
				if l := integration.Level(call.kind); !slices.Contains(uses[call.run.Integration], l) {
					uses[call.run.Integration] = append(uses[call.run.Integration], l)
				}
				continue
			}
			if call.rt.always {
				continue
			}
			typ, name, fixed := call.object(s)
			on := ""
			if typ != "" && fixed {
				on = policy.Named(typ, name)
			}
			said := on
			if typ == policy.Agent {
				id, _ := a.namedAgentID(ids.AgentID(name))
				if on = a.agentResource(id); on != said {
					if _, seen := see.agentNamed(name); seen {
						said = on
					} else {
						own.hidden[on] = said
					}
				}
			}
			lineAs(call.rt.asks(), on, said)
			need(call.asked(on))
			if c.Turn != "" && call.turns() {
				// With the inputs filled: a session one of them names is no new one.
				filled := s
				with, _ := toolreg.FillInputs(s.With, vals)
				filled.With, _ = with.(map[string]any)
				if call, bad := stepCallOf(a.routes, a.stepTools(c), filled); bad == nil && !call.opens(filled) {
					continue
				}
				line("createSession", "") // as the ask of a turn that names no folder needs (firstTurn)
				need(policy.Ask{Action: "createSession", On: policy.New(policy.Session)})
			}
			if call.rt.op != "runAutomation" || seen[name] {
				continue
			}
			seen[name] = true
			below, there, err := see.automationNamed(name)
			if err != nil || !there {
				return unknown("runs the automation " + name + ", which is not added here, so the lines its steps need are not known; add it first")
			}
			if bad := walk(below.file, nil); bad != nil {
				return unknown("runs the automation " + name + ", and " + bad.Error())
			}
			// Where it reports, as far as it was added with it. A session the step
			// gives is asked for as the run starts.
			if vals, why, err := runInputs(below, nil); err == nil && why == "" {
				v, _ := toolreg.FillInputs(below.file.ReportTo, vals)
				if why := hear(toolreg.InputText(v)); why != "" {
					return unknown("runs the automation " + name + ", and its " + why)
				}
			}
		}
		return nil
	}
	if bad := walk(p, vals); bad != nil {
		return ownStart{}, bad
	}
	if why := hear(to); why != "" {
		return ownStart{}, &packages.Refusal{Why: why}
	}
	spec := policy.Spec{Allow: allow}
	for _, name := range sortedNames(uses) {
		on := policy.Named(policy.Integration, name)
		// use, less the levels no step needs. A maker who holds only a level holds
		// no use to hand down, and hands down that level there.
		if use := (policy.Rule{Action: policy.Use, On: on}); policy.Covered(c.Chain, policy.Spec{Allow: []policy.Rule{use}}) == nil {
			spec.Allow = append(spec.Allow, use)
			for _, l := range []policy.Level{policy.Read, policy.Write, policy.Delete, policy.Send} {
				if !slices.Contains(uses[name], l) {
					spec.Forbid = append(spec.Forbid, policy.Rule{Action: l.String(), On: on})
				}
			}
			continue
		}
		for _, l := range uses[name] {
			spec.Allow = append(spec.Allow, policy.Rule{Action: l.String(), On: on})
		}
	}
	if spec.Allow == nil {
		spec.Allow = []policy.Rule{} // none, which allows nothing
	}
	own.spec, own.shown = spec, spec
	own.shown.Allow = append(shown, spec.Allow[len(allow):]...)
	return own, nil
}

// ownStartOf is what p, which starts by itself with the inputs vals, is added
// with, as c may add it. It has answered on w when ok is false.
func (a *API) ownStartOf(w http.ResponseWriter, c *caller, p packages.Package, vals map[string]any) (own ownStart, ok bool) {
	// Asked before reportTo, which decides on the session's agent and names it.
	v, _ := toolreg.FillInputs(p.ReportTo, vals)
	if to := toolreg.InputText(v); to != "" {
		if _, why := a.seenBy(c).reportsTo(to); why != "" {
			writeError(w, http.StatusBadRequest, why)
			return own, false
		}
	}
	to, ok := a.reportTo(w, c, p, vals, false)
	if !ok {
		return own, false
	}
	var bad *packages.Refusal
	if own, bad = a.linesOf(c, p, vals, to); bad != nil {
		writeError(w, http.StatusBadRequest, bad.Error())
		return own, false
	}
	// Its ons are ons: who adds it may register them, as at POST /api/v0/ons.
	if p.On.Schedule != nil && !c.decide(a, w, "registerOn", policy.New(policy.Session)) {
		return own, false
	}
	if e := p.On.Event; e != nil {
		text := func(v string) string {
			filled, _ := toolreg.FillInputs(v, vals)
			return toolreg.InputText(filled)
		}
		own.filter = &queue.OnFilter{Session: text(e.Filter.Session), Agent: text(e.Filter.Agent)}
		if o := e.Filter.Origin; o != nil {
			own.filter.Automation = o.Automation
		}
		on := policy.Every(policy.Session)
		switch {
		case e.Filter.Session != "" && !sessionID.MatchString(own.filter.Session):
			writeError(w, http.StatusBadRequest, "on.event.filter.session: must be the id of a session, as GET /api/v0/sessions lists it")
			return own, false
		case e.Filter.Agent != "" && own.filter.Agent == "":
			writeError(w, http.StatusBadRequest, "on.event.filter.agent: must be the name of an agent")
			return own, false
		case own.filter.Session != "":
			on = policy.Named(policy.Session, own.filter.Session)
		}
		if !c.decide(a, w, "registerOn", on) {
			return own, false
		}
	}
	return own, true
}

// withOf are the inputs of p given as it is added, checked: all of them when it
// starts by itself, as nobody gives the rest then, and else those given.
func withOf(p packages.Package, with map[string]any) (vals map[string]any, bad *packages.Refusal) {
	schema, err := packageInputs(p.Inputs)
	if err != nil {
		return nil, &packages.Refusal{Field: "inputs", Why: "cannot be read"}
	}
	if !p.On.ByItself() {
		delete(schema, "required")
	}
	vals, why := inputValues(schema, with)
	if why != "" {
		return nil, &packages.Refusal{Field: "with", Why: why}
	}
	return vals, nil
}

// runHooks is what the queue asks of the runs its ons start.
func (a *API) runHooks() queue.RunHooks {
	return queue.RunHooks{Start: a.startFired, Fired: a.firedRun, Watches: a.watches}
}

func (a *API) firedRun(key string) (run string, ended bool, err error) {
	run, _, found, err := a.cfg.Store.CreatedByKey(event.AutomationRunStarted, "$.automation.run", key)
	if err != nil || !found {
		return "", false, err
	}
	if err = a.runOpen(run)(); errors.Is(err, queue.ErrRunEnded) {
		return run, true, nil
	}
	return run, false, err
}

// agentNameOf is the name of the agent of turn job j.
func (a *API) agentNameOf(j queue.Job) string {
	if a.cfg.Agents != nil {
		if name := a.cfg.Agents.Name(j.Spec.AgentID); name != "" {
			return name
		}
	}
	return string(j.Spec.AgentID)
}

// watches is queue.RunHooks.Watches. Whether the maker may watch the turn's
// session is asked of the keys above the automation's, as they are now.
func (a *API) watches(on queue.On, j queue.Job) (bool, error) {
	f := on.Filter
	if f.Session != "" && f.Session != j.Session || f.Automation != "" && (j.Links.Step == nil || j.Links.Step.Automation != f.Automation) ||
		f.Agent != "" && !strings.EqualFold(f.Agent, a.agentNameOf(j)) {
		return false, nil
	}
	k, err := a.cfg.Keys.Key(queue.DefaultTeam, on.Action.Key)
	if errors.Is(err, queue.ErrNotFound) || errors.Is(err, queue.ErrTreeRevoked) {
		return false, nil // it is going off with its key
	}
	if err != nil || len(k.Chain) < 2 {
		return false, err
	}
	return policy.Decide(k.Chain[:len(k.Chain)-1], policy.Ask{Action: "registerOn", On: policy.Named(policy.Session, j.Session)}).Allow, nil
}

// startFired is queue.RunHooks.Start: the start of a run of on's automation,
// written in the queue's write of the firing. It reads what POST
// /api/v0/automations/{name}/runs does, as the automation's own key.
func (a *API) startFired(on queue.On, f queue.Firing) (reason, why string, err error) {
	skipped := func(why string) (string, string, error) { return queue.SkipRefused, why, nil }
	m, found, err := a.liveAutomation(on.Action.Name)
	if err != nil {
		return "", "", err
	}
	if !found || m.ID != on.Action.Automation {
		return skipped(automationGone)
	}
	of := event.Automation{Name: m.Name, ID: m.ID, Version: m.Version, Digest: m.Digest, Run: queue.NewID("ar_"), Trigger: bySchedule,
		KeyID: on.Action.Key, Session: on.Maker.Session, Turn: on.Maker.Turn, On: on.ID}
	if f.Turn == "" {
		of.Due = &f.Due
	} else {
		j, err := a.cfg.Queue.JobByTurn(queue.DefaultTeam, f.Turn)
		if err != nil {
			return "", "", err
		}
		of.Trigger, of.Event = byEvent, &event.AutomationEvent{Turn: j.Turn, Session: j.Session, Agent: a.agentNameOf(j)}
	}
	vals, why, err := runInputs(m, nil)
	if err == nil {
		of.Inputs, err = json.Marshal(vals)
	}
	if err != nil {
		return "", "", err
	}
	if why != "" {
		return skipped("inputs: " + why)
	}
	c, why, err := a.runCaller(&of)
	if err != nil {
		return "", "", err
	}
	if why != "" {
		return skipped(why)
	}
	w := &answer{header: http.Header{}}
	var ok bool
	if of.ReportTo, ok = a.reportTo(w, c, m.file, vals, false); !ok {
		if why, err = w.refusal(); err != nil {
			return "", "", err
		}
		return skipped(why)
	}
	e := event.Event{ID: runStartedID(of.Run), Time: a.cfg.Now().UTC(), IdempotencyKey: f.Key()}
	e.RequestHash = requestHash("automation run", m.ID, string(of.Inputs))
	a.noteKeyUse(of.KeyID)
	err = a.cfg.Queue.FireRun(queue.DefaultTeam, of.KeyID, f, of.Run, func() error {
		// Removed since it was read.
		if now, there, err := a.liveAutomation(m.Name); err != nil {
			return err
		} else if !there || now.ID != m.ID {
			return errAutomationGone
		}
		start, err := a.startsRun(timerCause(f), e, of)
		if err == nil {
			_, _, _, err = a.cfg.Store.AppendForKey(start, "$.automation.run")
		}
		return err
	})
	switch {
	case errors.Is(err, queue.ErrCircle):
		return queue.SkipCircle, "", nil
	case errors.Is(err, queue.ErrTreeRevoked):
		return skipped(stepKeyEnded)
	case errors.Is(err, errAutomationGone):
		return skipped(automationGone)
	}
	return "", "", err
}

// refusal is why w, an answer to a request nobody sent, refused it, or that a
// fault did, to be tried again.
func (w *answer) refusal() (why string, err error) {
	var e Error
	if w.status == 0 || w.status >= 500 || json.Unmarshal(w.body.Bytes(), &e) != nil || e.Error == "" {
		return "", errTimerFault
	}
	return e.Error, nil
}

// mendStarts removes what control left half added as it stopped, between the
// record's write of an automation and the queue's commit of its key and ons, which
// is the same write: the record holds it, and its key was never made. Nobody was
// told of it. It is asked once, as the reactor starts.
func (a *API) mendStarts() error {
	all, err := a.liveAutomations()
	if err != nil || a.cfg.Keys == nil {
		return err
	}
	for _, m := range all {
		if m.KeyID == "" {
			continue
		}
		half := false
		// In the hold of the queue's lock, so an add under way is over.
		err := a.cfg.Queue.WithLive(queue.DefaultTeam, "control", func() error {
			_, err := a.cfg.Keys.KeyName(queue.DefaultTeam, m.KeyID)
			if half = errors.Is(err, queue.ErrNotFound); half {
				return nil
			}
			return err
		})
		if err == nil && half {
			err = a.endAutomation(&m.Automation, "", addCutShort, nil)
		}
		if err != nil {
			return err
		}
	}
	return nil
}
