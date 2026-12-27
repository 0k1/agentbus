package api

// A run of an automation, and its state: the events of the run in control's
// record, and nothing else (event.Automation). Each event has an id fixed by
// the run and the step, so it is written once whoever writes it again, and a
// run is read by those ids. The turn of a step is the queue's: found by the key
// the step's call carried (queue.StepTurn).

import (
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"time"

	"github.com/staysup/agentbus/event"
	"github.com/staysup/agentbus/jobs"
	"github.com/staysup/agentbus/packages"
	"github.com/staysup/agentbus/policy"
	"github.com/staysup/agentbus/queue"
	"github.com/staysup/agentbus/toolreg"
)

func automationAddedID(id string) string    { return "evt_aa_" + id }
func runStartedID(run string) string        { return "evt_ar_" + run }
func stepStartedID(run, step string) string { return "evt_as_" + run + "_" + step }
func stepEndedID(run, step string) string   { return "evt_ae_" + run + "_" + step }
func runEndedID(run string) string          { return "evt_az_" + run }

// stepIdem is the idempotency key of a step's call: the run's id, a dot and
// the step's, the same each time the call is made.
func stepIdem(run, step string) string { return run + "." + step }

// runState is a run as its events tell it.
type runState struct {
	start event.Event
	file  packages.Package
	steps []stepState // the file's, in its order
	end   *event.Event
}

type stepState struct {
	def            packages.AutomationStep
	started, ended *event.Event
}

func (st *runState) id() string { return st.start.Automation.Run }

// runState reads run; nil when there is none.
func (a *API) runState(run string) (*runState, error) {
	evs, err := a.cfg.Store.EventsByID(runStartedID(run))
	if err != nil || len(evs) == 0 {
		return nil, err
	}
	st := &runState{start: evs[0]}
	// The file the run started with, whatever has been removed or added since.
	if evs, err = a.cfg.Store.EventsByID(automationAddedID(st.start.Automation.ID)); err != nil {
		return nil, err
	}
	if len(evs) == 0 {
		return nil, errors.New("api: a run's automation is not in the record")
	}
	m, err := automationIn(evs[0])
	if err != nil {
		return nil, err
	}
	st.file = m.file
	want := []string{runEndedID(run)}
	for _, s := range m.file.Steps {
		want = append(want, stepStartedID(run, s.ID), stepEndedID(run, s.ID))
	}
	if evs, err = a.cfg.Store.EventsByID(want...); err != nil {
		return nil, err
	}
	byID := map[string]*event.Event{}
	for i := range evs {
		byID[evs[i].ID] = &evs[i]
	}
	st.end = byID[runEndedID(run)]
	for _, s := range m.file.Steps {
		st.steps = append(st.steps, stepState{def: s, started: byID[stepStartedID(run, s.ID)], ended: byID[stepEndedID(run, s.ID)]})
	}
	return st, nil
}

// runOpen is queue.StepAsk.Open for run.
func (a *API) runOpen(run string) func() error {
	return func() error {
		evs, err := a.cfg.Store.EventsByID(runEndedID(run))
		if err == nil && len(evs) > 0 {
			err = queue.ErrRunEnded
		}
		return err
	}
}

// runStopped is queue.RunStopped, from the record.
func (a *API) runStopped(run string) (bool, error) {
	evs, err := a.cfg.Store.EventsByID(runEndedID(run))
	return err == nil && len(evs) > 0 && evs[0].State == queue.TurnCanceled, err
}

// endRun writes the end of the run of, once: stored is false when it had ended.
func (a *API) endRun(of *event.Automation, state, step, why string, outputs json.RawMessage, by *event.By) (stored bool, err error) {
	return a.cfg.Store.AppendOnce(event.Event{ID: runEndedID(of.Run), Kind: event.AutomationRunEnded, Time: a.cfg.Now().UTC(), State: state, Error: why, By: by,
		Automation: &event.Automation{ID: of.ID, Name: of.Name, Run: of.Run, Step: step, Outputs: outputs}})
}

// cancelRun ends the run of stopped, and with it the open runs below it, by the
// runs each has carried since it started. One that ended by itself stays so:
// stopped is false, and nothing is written. No run starts below it after this
// (queue.RunsFor), in the hold of the queue's lock or once its end is recorded.
func (a *API) cancelRun(of *event.Automation, why string, by *event.By) (stopped bool, err error) {
	if _, err := a.endRun(of, queue.TurnCanceled, "", why, nil, by); err != nil {
		return false, err
	}
	if stopped, err = a.runStopped(of.Run); err != nil || !stopped {
		return false, err
	}
	open, err := a.cfg.Store.OpenRuns()
	for _, e := range open {
		if err == nil && slices.Contains(e.Automation.Runs, of.Run) {
			_, err = a.endRun(e.Automation, queue.TurnCanceled, "", "run "+of.Run+", which it was started below, was stopped", nil, by)
		}
	}
	return err == nil, err
}

// value is the value of a reference in the file of st: an input, or what a step
// before ended with. missing says that a step has no such field.
func (st *runState) value(r toolreg.FileRef) (v any, has, missing bool) {
	if r.Step == "" {
		var inputs map[string]any
		_ = json.Unmarshal(st.start.Automation.Inputs, &inputs)
		v, has = inputs[r.Name]
		return v, has, false
	}
	for _, s := range st.steps {
		if s.def.ID != r.Step || s.ended == nil {
			continue
		}
		of := s.ended.Automation
		if r.Name == "result" {
			return of.Answer, true, false
		}
		if of.Turn != "" {
			v, has = map[string]any{"turn": of.Turn, "session": of.Session}[r.Name]
			return v, has, !has
		}
		var fields map[string]any
		_ = json.Unmarshal(of.Fields, &fields)
		v, has = fields[r.Name]
		return v, has, !has
	}
	return nil, false, true
}

// RunRequest is the body of POST /api/v0/automations/{id}/runs.
type RunRequest struct {
	Inputs         map[string]any `json:"inputs,omitempty" doc:"The automation's inputs, by its own schema. Each is kept in the record: send no secret."`
	IdempotencyKey string         `json:"idempotency_key,omitempty" doc:"Optional, 1 to 128 characters of A-Z, a-z, 0-9 and . _ : -. The same key with the same inputs answers the run it first started; with others it is 409. A turn's key is its session's own."`
}

// StartedRun is its answer.
type StartedRun struct {
	Run      string `json:"run" doc:"The run's id (ar_ and 16 hex digits). GET /api/v0/automations/runs/{id} reads it."`
	Existing bool   `json:"existing,omitempty" doc:"True when idempotency_key had already started this run."`
}

// StoppedRun is the answer to a stop.
type StoppedRun struct {
	Run   string `json:"run" doc:"The run's id."`
	State string `json:"state" doc:"canceled."`
}

// RunFacts is one run as the list sends it.
type RunFacts struct {
	ID         string     `json:"id"`
	Automation string     `json:"automation" doc:"The automation's name."`
	Version    int        `json:"version"`
	State      string     `json:"state" doc:"working, completed, failed or canceled (stopped)."`
	Error      string     `json:"error,omitempty" doc:"Why it failed or was stopped."`
	FailedStep string     `json:"failed_step,omitempty" doc:"The step that failed."`
	Started    time.Time  `json:"started"`
	Ended      *time.Time `json:"ended,omitempty"`
}

// RunList is the answer to GET /api/v0/automations/runs.
type RunList struct {
	Runs       []RunFacts `json:"runs" doc:"Newest first."`
	NextBefore *int64     `json:"next_before" doc:"The before for the next, older page, or null when there is none."`
}

// RunView is one run.
type RunView struct {
	RunFacts
	Key     string          `json:"key" doc:"The id of the key its steps are asked with."`
	Session string          `json:"session,omitempty" doc:"The session of the turn that started it, where its result goes. Absent for an API key's."`
	Turn    string          `json:"turn,omitempty" doc:"The turn that started it."`
	Inputs  json.RawMessage `json:"inputs,omitempty"`
	Steps   []RunStep       `json:"steps" doc:"Every step of the file, in order."`
	Outputs json.RawMessage `json:"outputs,omitempty" doc:"Once completed: its result, by name."`
}

// RunStep is one step of a run.
type RunStep struct {
	ID      string     `json:"id"`
	Uses    string     `json:"uses"`
	State   string     `json:"state" doc:"waiting (not started), working, completed, failed, or canceled (its run was stopped)."`
	Turn    string     `json:"turn,omitempty" doc:"The turn it started."`
	Session string     `json:"session,omitempty" doc:"That turn's session."`
	Result  string     `json:"result,omitempty" doc:"What it ended with: its turn's last reply, or its call's answer. One over 32 KiB is cut and says where to read it whole."`
	Error   string     `json:"error,omitempty" doc:"Why it failed."`
	Started *time.Time `json:"started,omitempty"`
	Ended   *time.Time `json:"ended,omitempty"`
}

const (
	badRunRequest = "the body must be a JSON object with inputs, an object, and optionally idempotency_key"
	noRun         = "no such run; GET /api/v0/automations/runs lists them"
	runInStep     = "a step of an automation cannot start a run in this release"
	runOver       = "this run has ended"
	runKeyUsed    = "idempotency_key already started a run with other inputs; send a new key"
	runTooBig     = "inputs are at most 256 KiB"
)

// maxRunInputs bounds a run's inputs, in bytes of JSON.
const maxRunInputs = 256 << 10

// POST /api/v0/automations/{id}/runs. It writes the run's start and answers:
// the reactor starts the steps from the record.
func (a *API) runAutomation(w http.ResponseWriter, r *http.Request, name string) {
	if a.cfg.Queue == nil {
		writeError(w, http.StatusNotFound, noTurns)
		return
	}
	var body RunRequest
	if !decodeObject(r, &body) {
		writeError(w, http.StatusBadRequest, badRunRequest)
		return
	}
	if msg := checkIdempotencyKey(body.IdempotencyKey); msg != "" {
		writeError(w, http.StatusBadRequest, msg)
		return
	}
	c := callerOf(r)
	if c.step != nil {
		writeError(w, http.StatusBadRequest, runInStep)
		return
	}
	of := event.Automation{Name: name, Run: queue.NewID("ar_"), Trigger: "call", KeyID: ownKey(c), Session: c.Session, Turn: c.Turn}
	e := event.Event{ID: runStartedID(of.Run), Kind: event.AutomationRunStarted, Time: a.cfg.Now().UTC(), Automation: &of}
	if body.IdempotencyKey != "" {
		// A "/" stands in no key a caller sends, so this is no other create's.
		e.IdempotencyKey = "automation/" + name + "/" + turnScope(c) + "/" + body.IdempotencyKey
	}
	found, why := false, ""
	var was, wasHash string
	err := a.withLive(r, func() error {
		m, there, err := a.liveAutomation(name)
		if found = there; err != nil || !there {
			return err
		}
		if of.Runs, err = a.cfg.Queue.RunsFor(queue.DefaultTeam, queue.Cause{Turns: []string{c.Turn}, Runs: c.runs}); err != nil {
			return err
		}
		schema, err := packageInputs(m.file.Inputs)
		if err != nil {
			return err
		}
		var vals map[string]any
		if vals, why = inputValues(schema, body.Inputs); why != "" {
			return nil
		}
		if of.Inputs, err = json.Marshal(vals); err != nil {
			return err
		}
		if len(of.Inputs) > maxRunInputs {
			why = runTooBig
			return nil
		}
		of.ID, of.Version, of.Digest = m.ID, m.Version, m.Digest
		e.RequestHash = requestHash("automation run", m.ID, string(of.Inputs))
		was, wasHash, _, err = a.cfg.Store.AppendForKey(e, "$.automation.run")
		return err
	})
	switch {
	case writeRevoked(w, err):
	case err != nil:
		a.internal(w)
	case !found:
		writeError(w, http.StatusNotFound, noAutomation)
	case why != "":
		writeError(w, http.StatusBadRequest, "inputs: "+why)
	case was != "" && wasHash != e.RequestHash:
		writeError(w, http.StatusConflict, runKeyUsed)
	case was != "":
		writeJSON(w, http.StatusAccepted, StartedRun{Run: was, Existing: true})
	default:
		writeJSON(w, http.StatusAccepted, StartedRun{Run: of.Run})
	}
}

// ownKey is the id of the key c acts with: a turn's is its agent's, the last of
// its chain.
func ownKey(c *caller) string {
	if c.Turn != "" && len(c.Chain) > 0 {
		return c.Chain[len(c.Chain)-1].Key
	}
	return c.Acts
}

func runFacts(start event.Event, end *event.Event) RunFacts {
	of := start.Automation
	f := RunFacts{ID: of.Run, Automation: of.Name, Version: of.Version, State: queue.TurnWorking, Started: start.Time}
	if end != nil {
		f.State, f.Error, f.FailedStep, f.Ended = end.State, end.Error, end.Automation.Step, &end.Time
	}
	return f
}

// GET /api/v0/automations/runs
func (a *API) listRuns(w http.ResponseWriter, r *http.Request) {
	before, limit, ok := pageParams(w, r)
	if !ok {
		return
	}
	name := r.URL.Query().Get("automation")
	c, out := callerOf(r), RunList{Runs: []RunFacts{}}
	for len(out.Runs) < limit {
		starts, err := a.cfg.Store.WholeEventsBefore(event.AutomationRunStarted, before, limit)
		if err != nil {
			a.internal(w)
			return
		}
		for _, e := range starts {
			if len(out.Runs) == limit {
				break
			}
			before = e.Seq
			if name != "" && e.Automation.Name != name || !c.keeps("getRun", policy.Named(policy.Automation, e.Automation.Name)) {
				continue
			}
			ends, err := a.cfg.Store.EventsByID(runEndedID(e.Automation.Run))
			if err != nil {
				a.internal(w)
				return
			}
			var end *event.Event
			if len(ends) > 0 {
				end = &ends[0]
			}
			out.Runs = append(out.Runs, runFacts(e, end))
		}
		if len(starts) < limit {
			writeJSON(w, http.StatusOK, out)
			return
		}
	}
	out.NextBefore = &before
	writeJSON(w, http.StatusOK, out)
}

// GET /api/v0/automations/runs/{id}
func (a *API) getRun(w http.ResponseWriter, _ *http.Request, id string) {
	st, err := a.runState(id)
	if err == nil && st == nil {
		writeError(w, http.StatusNotFound, noRun)
		return
	}
	var v RunView
	if err == nil {
		v, err = a.runView(st)
	}
	if err != nil {
		a.internal(w)
		return
	}
	writeJSON(w, http.StatusOK, v)
}

func (a *API) runView(st *runState) (RunView, error) {
	of := st.start.Automation
	v := RunView{RunFacts: runFacts(st.start, st.end), Key: of.KeyID, Session: of.Session, Turn: of.Turn, Inputs: of.Inputs}
	if st.end != nil {
		v.Outputs = st.end.Automation.Outputs
	}
	for _, s := range st.steps {
		x := RunStep{ID: s.def.ID, Uses: s.def.Uses, State: "waiting"}
		if s.started != nil {
			x.State, x.Started = queue.TurnWorking, &s.started.Time
			if s.ended == nil && st.end != nil {
				x.State = queue.TurnCanceled
			}
		}
		if e := s.ended; e != nil {
			x.State, x.Error, x.Ended, x.Result, x.Turn, x.Session = e.State, e.Error, &e.Time, e.Automation.Answer, e.Automation.Turn, e.Automation.Session
		} else if s.started != nil {
			j, found, err := a.cfg.Queue.StepTurn(queue.DefaultTeam, queue.Step{Run: st.id(), Step: s.def.ID}, stepIdem(st.id(), s.def.ID))
			if err != nil {
				return v, err
			}
			if found {
				x.Turn, x.Session = j.Turn, j.Session
			}
		}
		v.Steps = append(v.Steps, x)
	}
	return v, nil
}

// POST /api/v0/automations/runs/{id}/stop. The run's end is written under the
// queue's lock, so nothing that carries it is made after it (queue/carries.go);
// then what does is stopped, here and, should control stop first, by the reactor
// from the record. A run stopped before is
// answered as it was then. The answer tells nothing the run holds: that is
// getRun's to allow.
func (a *API) stopRun(w http.ResponseWriter, r *http.Request, id string) {
	evs, err := a.cfg.Store.EventsByID(runStartedID(id))
	if err != nil {
		a.internal(w)
		return
	}
	if len(evs) == 0 {
		writeError(w, http.StatusNotFound, noRun)
		return
	}
	stopped := false
	err = a.withLive(r, func() (err error) {
		stopped, err = a.cancelRun(evs[0].Automation, "the run was stopped", jobs.EventBy(callerOf(r).actor()))
		return err
	})
	if writeRevoked(w, err) {
		return
	}
	if err == nil && !stopped {
		writeError(w, http.StatusConflict, runOver)
		return
	}
	if err == nil {
		err = a.cfg.Queue.StopRun(queue.DefaultTeam, id)
	}
	if err != nil {
		a.internal(w)
		return
	}
	writeJSON(w, http.StatusOK, StoppedRun{Run: id, State: queue.TurnCanceled})
}

// automationOfRun is the name of the automation run is of, for the door.
func (a *API) automationOfRun(run string) (name string, found bool, err error) {
	evs, err := a.cfg.Store.EventsByID(runStartedID(run))
	if err != nil || len(evs) == 0 {
		return "", false, err
	}
	return evs[0].Automation.Name, true, nil
}

var qAutomation = param{name: "automation", doc: "Only the runs of the automation of this name."}

// automationRoutes are /api/v0/automations.
var automationRoutes = []route{
	{method: "POST", path: "/api/v0/automations", op: "addAutomation", action: "checkAutomation", level: policy.Read, perCall: true, in: inNone, res: policy.Automation,
		tag: "Automations", summary: "Add an automation",
		doc: "Add an automation from its file, or from a package control serves. The file is a package of kind automation: a header, inputs, needs.agents and needs.integrations, on with call, 1 to 20 steps, and optionally outputs. " +
			"A step has an id, a tool it uses (a tool package, such as ask_agent, or call_api) and with, that tool's inputs. {inputs.<name>} in with is an input of the run; {steps.<id>.result}, or another field, what an earlier step ended with. " +
			"The check refuses, by field and saying how to fix it: a step with no id or two with one, a tool that is not there, an input the tool does not have or lacks, a reference to a step that is not before this one, an agent not in needs.agents, and more than 20 steps. " +
			"Refused by name, as not in this release: on.schedule, on.event, report_to, a step's needs and keep_session, and an integration's tool as a step. A step calls no route at permissions, as no tool package does, and none that makes something new and takes no idempotency_key: each call carries one made of the run's id and the step's, so a call sent again gets the same result. " +
			"The agents are not made or changed by it, and one that is missing stops no add.\n\n" +
			"With dry_run nothing is stored: the reply is the plan, each step in words, or the refusal. A dry run is checkAutomation, at read; an add is addAutomation, at permissions. To change an automation, remove it and add the new file.",
		body: NewAutomation{},
		replies: []reply{ok(201, AutomationView{}, "Added."), ok(200, AutomationPlan{}, "With dry_run: the plan, or why the file is refused."), badRequest,
			fail(404, "This service keeps no queue."), fail(409, "An automation of that name is there."), storeFailed},
		serve: plain((*API).addAutomation)},
	{method: "GET", path: "/api/v0/automations", op: "listAutomations", level: policy.Read, in: inNone, res: policy.Automation,
		tag: "Automations", summary: "List automations",
		doc:     "The automations, by name: each with the first line of its description. Only those your key may list. Run one with POST /api/v0/automations/{name}/runs.",
		query:   []param{{name: "q", doc: "Only those whose name, title or description holds this text, ignoring case."}},
		replies: []reply{ok(200, AutomationList{}, "The automations."), storeFailed},
		serve:   plain((*API).listAutomations)},
	{method: "GET", path: "/api/v0/automations/runs", op: "listRuns", action: "getRun", level: policy.Read, in: inNone, res: policy.Automation,
		tag: "Automations", summary: "List runs",
		doc:     "The runs of automations, newest first, those of removed ones too. Only those of automations your key may read runs of.",
		query:   []param{qAutomation, {name: "before", doc: "next_before of the page before.", integer: true}, {name: "limit", doc: "At most this many.", integer: true, min: 1, max: maxLimit}},
		replies: []reply{ok(200, RunList{}, "A page of runs."), badRequest, storeFailed},
		serve:   plain((*API).listRuns)},
	{method: "GET", path: "/api/v0/automations/runs/{id}", op: "getRun", level: policy.Read, in: inNone, res: policy.Automation, at: atRun,
		idDoc: "The run's id (ar_ and 16 hex digits).",
		tag:   "Automations", summary: "Get a run",
		doc: "One run: each step, its state, the turn it started and its result; the step that failed and why; and, once completed, the outputs. " +
			"It is read from the record's events of the run. Its results are read by who may read the run, whatever session a step worked in.",
		replies: []reply{ok(200, RunView{}, "The run."), fail(404, "No such run."), storeFailed},
		serve:   (*API).getRun},
	{method: "POST", path: "/api/v0/automations/runs/{id}/stop", op: "stopRun", level: policy.Write, in: inNone, res: policy.Automation, at: atRun,
		idDoc: "The run's id (ar_ and 16 hex digits).",
		tag:   "Automations", summary: "Stop a run",
		doc: "Stop a run: it ends canceled and no later step starts. Everything made below its steps is stopped with it, at any depth: turns, waiting jobs, timers and other ons (on.removed says run_stopped), and runs, and nothing below it can start more. An apply or another change of a folder that a runner has begun finishes. An agent whose turn is a step may stop its own run. " +
			"The answer is the run's id and its state; GET /api/v0/automations/runs/{id} reads the rest. A run that was stopped before is answered the same.",
		replies: []reply{ok(200, StoppedRun{}, "Stopped."), fail(404, "No such run."), fail(409, "The run has ended by itself."), storeFailed},
		serve:   (*API).stopRun},
	{method: "GET", path: "/api/v0/automations/{id}", op: "getAutomation", level: policy.Read, in: inNone, res: policy.Automation,
		idDoc: "The automation's name.",
		tag:   "Automations", summary: "Get an automation",
		doc:     "One automation, whole: its description, its inputs and its steps.",
		replies: []reply{ok(200, AutomationView{}, "The automation."), fail(404, "No such automation."), storeFailed},
		serve:   (*API).getAutomation},
	{method: "DELETE", path: "/api/v0/automations/{id}", op: "removeAutomation", level: policy.Permissions, in: inNone, res: policy.Automation,
		idDoc: "The automation's name.",
		tag:   "Automations", summary: "Remove an automation",
		doc:     "Remove an automation. Its runs that have not ended end canceled, and everything below their steps is stopped. Its agents stay, and the record keeps its file and its runs.",
		replies: []reply{{status: 204, doc: "Removed.", empty: true}, fail(404, "No such automation."), storeFailed},
		serve:   (*API).removeAutomation},
	{method: "POST", path: "/api/v0/automations/{id}/runs", op: "runAutomation", level: policy.Write, in: inNone, res: policy.Automation,
		idDoc: "The automation's name.",
		tag:   "Automations", summary: "Run an automation",
		doc: "Start a run. The reply names it at once; its steps run in the order written, each once the one before it has ended.\n\n" +
			"A step's call is made with your key, as that key is when the step starts: an API key's own, or the key of the agent whose turn asks. So a step does nothing you could not do by hand, and a key that ends in between ends the run failed. " +
			"A run a turn starts reaches no further than that turn: a step's session opens below the turn's own, where an ask of it would, and from a copy no step works in the folder as it is or asks an agent that runs with no box.\n\n" +
			"A step whose call starts a turn ends when that turn ends, with its last reply; any other ends with its call's answer. A result over 32 KiB is cut, with a line that names where to read it whole. Where a step's result goes into a prompt it is marked and fenced as that step's, never the person's words. " +
			"A step that fails ends the run: no later step starts, and none is tried again. Control may stop at any point: the run goes on from the record, and no step starts two turns. A call that cannot be made twice safely, and whose end is not known, fails the step (unknown).\n\n" +
			"When the run ends, its result is delivered once to the session whose turn started it, as a later turn. A run an API key started is read at GET /api/v0/automations/runs/{id}. A step cannot start a run.",
		body: RunRequest{},
		replies: []reply{ok(202, StartedRun{}, "The run, started or, for a retry, the one the key started."), badRequest,
			fail(404, "No such automation."), fail(409, "idempotency_key started a run with other inputs."), storeFailed},
		serve: (*API).runAutomation},
}

// cutResult is v, a value a step ended with, as a run keeps it: one over 32 KiB
// is cut, as text, with a line that says where to read it whole.
func cutResult(v any, whole string) any {
	text := toolreg.InputText(v)
	if len(text) <= maxStepResult {
		return v
	}
	note := "\n[cut here: the whole is " + strconv.Itoa(len(text)) + " bytes. " + whole + "]"
	return validCut(text, maxStepResult-len(note)) + note
}
