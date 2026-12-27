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
	"github.com/staysup/agentbus/ids"
	"github.com/staysup/agentbus/jobs"
	"github.com/staysup/agentbus/packages"
	"github.com/staysup/agentbus/policy"
	"github.com/staysup/agentbus/queue"
	"github.com/staysup/agentbus/toolreg"
)

func automationAddedID(id string) string    { return "evt_aa_" + id }
func automationRemovedID(id string) string  { return "evt_ax_" + id }
func runStartedID(run string) string        { return "evt_ar_" + run }
func stepStartedID(run, step string) string { return "evt_as_" + run + "_" + step }
func stepEndedID(run, step string) string   { return "evt_ae_" + run + "_" + step }
func runEndedID(run string) string          { return "evt_az_" + run }

// stepIdem is the idempotency key of a step's call: the run's id, a dot and
// the step's, the same each time the call is made.
func stepIdem(run, step string) string { return run + "." + step }

// runKey is the key of a run's start in the record: a "/" stands in no key a
// caller sends, so it is no other create's. A step's is of no automation's name,
// so the run is found from the step alone (runOfStep).
func runKey(name, scope, key string) string { return "automation/" + name + "/" + scope + "/" + key }

// runOfStep is the run step of run started, nil when it started none.
func (a *API) runOfStep(run, step string) (*runState, error) {
	id, _, found, err := a.cfg.Store.CreatedByKey(event.AutomationRunStarted, "$.automation.run", runKey("", queue.StepScope(run), stepIdem(run, step)))
	if err != nil || !found {
		return nil, err
	}
	return a.runState(id)
}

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

// reason is why a run or a step of one did not go on, and who says so.
type reason struct {
	text string // "" for none
	of   event.ErrorOf
}

// because is a reason of AgentBus's own, of kind why.
func because(why, text string) reason {
	return reason{text, event.ErrorOf{Author: event.ErrorAgentBus, Kind: why}}
}

func (w reason) author() *event.ErrorOf {
	if w.text == "" {
		return nil
	}
	return &w.of
}

// endRun writes the end of the run of, once: stored is false when it had ended.
func (a *API) endRun(of *event.Automation, state, step string, why reason, outputs json.RawMessage, by *event.By) (stored bool, err error) {
	return a.cfg.Store.AppendOnce(event.Event{ID: runEndedID(of.Run), Kind: event.AutomationRunEnded, Time: a.cfg.Now().UTC(), State: state, Error: why.text, ErrorOf: why.author(), By: by,
		Automation: &event.Automation{ID: of.ID, Name: of.Name, Run: of.Run, Step: step, Outputs: outputs}})
}

// cancelRun ends the run of stopped, and with it the open runs below it, by the
// runs each has carried since it started. One that ended by itself stays so:
// stopped is false, and nothing is written. No run starts below it after this
// (queue.RunsFor), in the hold of the queue's lock or once its end is recorded.
func (a *API) cancelRun(of *event.Automation, why string, by *event.By) (stopped bool, err error) {
	if _, err := a.endRun(of, queue.TurnCanceled, "", because(event.WhyStopped, why), nil, by); err != nil {
		return false, err
	}
	if err := a.removalWrote(); err != nil {
		return false, err
	}
	if stopped, err = a.runStopped(of.Run); err != nil || !stopped {
		return false, err
	}
	open, err := a.cfg.Store.OpenRunsBelow(of.Run)
	for _, e := range open {
		if err == nil {
			if _, err = a.endRun(e.Automation, queue.TurnCanceled, "", because(event.WhyStopped, "a run it was started below was stopped"), nil, by); err == nil {
				err = a.removalWrote()
			}
		}
	}
	return err == nil, err
}

// value is the value of a reference in the file of st: an input, a field of the
// event that started it, none for a run no event did, or what a step that has
// ended ended with. missing says that a step has no such field.
func (st *runState) value(r toolreg.FileRef) (v any, has, missing bool) {
	if r.Event {
		e := st.start.Automation.Event
		if e == nil {
			return nil, false, false
		}
		s := map[string]string{"turn": e.Turn, "session": e.Session, "agent": e.Agent}[r.Name]
		return s, s != "", false
	}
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
	Error      string     `json:"error,omitempty" names:"reason" doc:"Why it failed or was stopped. What an agent or a service said is told as a step's result is. AgentBus's own reason is told whole when your key may read the automation and the key the run asks with, or is that key, and else as a fixed sentence."`
	Kept       kept       `json:"-"`
	FailedStep string     `json:"failed_step,omitempty" doc:"The step that failed; of several, the first."`
	Trigger    string     `json:"trigger" doc:"What started it: call, step (a step of another run), schedule or event."`
	Started    time.Time  `json:"started"`
	Ended      *time.Time `json:"ended,omitempty"`
}

// RunList is the answer to GET /api/v0/automations/runs.
type RunList struct {
	Runs       []RunFacts `json:"runs" doc:"Newest first."`
	NextBefore *int64     `json:"next_before" doc:"The before for the next, older page, or null when there is none."`
	RunsHidden bool       `json:"runs_hidden,omitempty" doc:"With automation: true when your key may not read the runs of an automation of that name (getRun), so an empty runs does not say that there are none. Runs left out of a list of every automation are not told of."`
}

// RunView is one run.
type RunView struct {
	RunFacts
	Key      string                 `json:"key" doc:"The id of the key its steps are asked with."`
	Session  string                 `json:"session,omitempty" doc:"The session of turn. Absent for an API key's."`
	ReportTo string                 `json:"report_to,omitempty" doc:"The session its result is delivered to, by the file's report_to. Absent: that of the turn that started it by a call, if one did."`
	Turn     string                 `json:"turn,omitempty" doc:"The turn that started it, or that added the automation a schedule or an event started."`
	Due      *time.Time             `json:"due,omitempty" doc:"For schedule: when it was due, in UTC."`
	Event    *event.AutomationEvent `json:"event,omitempty" names:",leave" doc:"For event: the turn whose end started it. Absent when your key may not read that turn or its agent."`
	Origin   *event.Origin          `json:"origin,omitempty" names:"run:Run,leave" doc:"For step: the step that started it, as the origin of a turn names one: kind automation, automation, run and step, and session and turn, those of the turn that started that run. Absent when your key may not read that run."`
	Via      []string               `json:"via,omitempty" names:"automation,leave" doc:"The automations on the way to this run, by name. None of them starts, by an event or as a step, for work below it. One your key may not read is left out."`
	Inputs   json.RawMessage        `json:"inputs,omitempty"`
	Steps    []RunStep              `json:"steps" doc:"Every step of the file, in order."`
	Outputs  json.RawMessage        `json:"outputs,omitempty" doc:"Once completed: its result, by name."`
}

// RunStep is one step of a run.
type RunStep struct {
	ID      string     `json:"id"`
	Uses    string     `json:"uses"`
	State   string     `json:"state" doc:"waiting (not started, and in a run that failed or was stopped it never will), working, completed, failed, or canceled (its run was stopped)."`
	Turn    string     `json:"turn,omitempty" doc:"The turn it started."`
	Session string     `json:"session,omitempty" doc:"That turn's session."`
	Run     string     `json:"run,omitempty" names:"run,leave" doc:"The run of another automation it started. Absent when your key may not read that run."`
	Result  string     `json:"result,omitempty" doc:"What it ended with: its turn's last reply, the result of the run it started, or its call's answer. One over 32 KiB is cut and says so, and where to read it whole when that is kept: an integration's answer is not."`
	Error   string     `json:"error,omitempty" names:"reason" doc:"Why it failed, told as the run's error is."`
	Started *time.Time `json:"started,omitempty"`
	Ended   *time.Time `json:"ended,omitempty"`
	Kept    kept       `json:"-"`
}

const (
	badRunRequest = "the body must be a JSON object with inputs, an object, and optionally idempotency_key"
	noRun         = "no such run; GET /api/v0/automations/runs lists them"
	runCircle     = "skipped, reason circle: this step is below a run of that automation, which starts neither by an event nor as a step for work it is on the way to"
	noCall        = "this automation has no on.call, so only its schedule or its event starts it; add call: {} to its file to run it"
	runOver       = "this run has ended"
	runKeyUsed    = "idempotency_key already started a run with other inputs; send a new key"
	runTooBig     = "inputs are at most 256 KiB"
	noReportTo    = "report_to: no such session, so the run's result could go nowhere"
	noReportAgent = "report_to: that session has no agent yet to hear the result; ask it a first turn"
	badReportTo   = "report_to must be the id of a session, as GET /api/v0/sessions lists it"
)

// maxRunInputs bounds a run's inputs, in bytes of JSON.
const maxRunInputs = 256 << 10

// startsRun is e as the start of the run of, with what it is below as c causes
// it, or queue.ErrRunEnded. It is queue.ErrCircle for a run an event or a step
// starts when its automation is on the way there already. Nothing else makes a run's start
// (queue.TestAllWorkCarriesItsRuns). It is asked in the hold of the queue's lock
// that the start is written in.
func (a *API) startsRun(c queue.Cause, e event.Event, of event.Automation) (event.Event, error) {
	var err error
	of.Runs, of.Via, err = a.cfg.Queue.RunsFor(queue.DefaultTeam, c)
	if err == nil && (of.Trigger == byEvent || of.Trigger == byStep) && slices.Contains(of.Via, of.Name) {
		err = queue.ErrCircle
	}
	e.Kind, e.Automation = event.AutomationRunStarted, &of
	return e, err
}

// reportTo is the session the file p names for a run's result, its inputs vals
// filled in: "" for none, or for an input left out. It has answered, and says
// ok false, when there is no such session, or c may not send there: its key must
// allow a turn of that session's agent, and a turn that starts the run be let
// work there, as for an on that delivers there (limits.watch). The delivery is
// checked again when it is made (queue.DeliverRun). hears says c's own session
// hears the result as it is, being the caller's.
func (a *API) reportTo(w http.ResponseWriter, c *caller, p packages.Package, vals map[string]any, hears bool) (to string, ok bool) {
	v, _ := toolreg.FillInputs(p.ReportTo, vals)
	if to = toolreg.InputText(v); to == "" || hears && to == c.Session {
		return "", true // the caller's own, which it needs no leave to hear in
	}
	if !sessionID.MatchString(to) {
		writeError(w, http.StatusBadRequest, badReportTo)
		return "", false
	}
	id, found, err := a.cfg.Store.SessionAgent(ids.SessionID(to))
	if err == nil && !found {
		_, there, err := a.workspaceOf(to)
		switch {
		case err != nil:
			a.internal(w)
		case !there:
			writeError(w, http.StatusBadRequest, noReportTo)
		default:
			writeError(w, http.StatusBadRequest, noReportAgent)
		}
		return "", false
	}
	if err != nil {
		a.internal(w)
		return "", false
	}
	if _, ok = c.limits.watch(a, w, &OnRequest{Session: to}); !ok {
		return "", false
	}
	return to, c.decide(a, w, "startTurn", a.agentResource(id))
}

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
	of := event.Automation{Name: name, Run: queue.NewID("ar_"), Trigger: byCall, KeyID: ownKey(c), Session: c.Session, Turn: c.Turn}
	e := event.Event{ID: runStartedID(of.Run), Time: a.cfg.Now().UTC()}
	if body.IdempotencyKey != "" {
		e.IdempotencyKey = runKey(name, turnScope(c), body.IdempotencyKey)
	}
	if c.step != nil {
		s := c.step.StepAsk.Step
		of.Trigger, of.KeyID, of.Origin = byStep, c.step.key, event.StepOrigin(s.Automation, s.Run, s.Step, c.Session, c.Turn)
		e.IdempotencyKey = runKey("", turnScope(c), body.IdempotencyKey)
	}
	m, found, err := a.liveAutomation(name)
	if err != nil {
		a.internal(w)
		return
	}
	if !found {
		writeError(w, http.StatusNotFound, noAutomation)
		return
	}
	if m.file.On.Call == nil {
		writeError(w, http.StatusConflict, noCall)
		return
	}
	vals, why, err := runInputs(m, body.Inputs)
	if err == nil {
		of.Inputs, err = json.Marshal(vals)
	}
	if err != nil {
		a.internal(w)
		return
	}
	if why == "" && len(of.Inputs) > maxRunInputs {
		why = runTooBig
	}
	if why != "" {
		writeError(w, http.StatusBadRequest, "inputs: "+why)
		return
	}
	of.ID, of.Version, of.Digest = m.ID, m.Version, m.Digest
	e.RequestHash = requestHash("automation run", m.ID, string(of.Inputs))
	// made answers the run the caller's key started before.
	made := func(run, hash string) {
		if hash != e.RequestHash {
			writeError(w, http.StatusConflict, runKeyUsed)
			return
		}
		writeJSON(w, http.StatusAccepted, StartedRun{Run: run, Existing: true})
	}
	if e.IdempotencyKey != "" {
		// Before anything is read that may have changed since, such as what the
		// caller may do in report_to.
		run, hash, there, err := a.cfg.Store.CreatedByKey(event.AutomationRunStarted, "$.automation.run", e.IdempotencyKey)
		if err != nil {
			a.internal(w)
			return
		}
		if there {
			made(run, hash)
			return
		}
	}
	var ok bool
	if of.ReportTo, ok = a.reportTo(w, c, m.file, vals, of.Trigger == byCall); !ok {
		return
	}
	var was, wasHash string
	err = a.withLive(r, func() error {
		// Removed since it was read, and perhaps another added under its name.
		now, there, err := a.liveAutomation(name)
		if found = there && now.ID == m.ID; err != nil || !found {
			return err
		}
		start, err := a.startsRun(c.cause(), e, of)
		if err != nil {
			return err
		}
		was, wasHash, _, err = a.cfg.Store.AppendForKey(start, "$.automation.run")
		return err
	})
	switch {
	case writeRevoked(w, err):
	case errors.Is(err, queue.ErrCircle):
		writeError(w, http.StatusConflict, runCircle)
	case err != nil:
		a.internal(w)
	case !found:
		writeError(w, http.StatusNotFound, noAutomation)
	case was != "":
		made(was, wasHash)
	default:
		writeJSON(w, http.StatusAccepted, StartedRun{Run: of.Run})
	}
}

// runInputs are the inputs of a run of m, asked with in: one left out takes the
// value given as m was added, and then its default. why says what is wrong with
// them.
func runInputs(m automation, in map[string]any) (vals map[string]any, why string, err error) {
	schema, err := packageInputs(m.file.Inputs)
	if err != nil {
		return nil, "", err
	}
	given := map[string]any{}
	if len(m.With) > 0 {
		if err := json.Unmarshal(m.With, &given); err != nil {
			return nil, "", err
		}
	}
	for name, v := range in {
		if _, has := given[name]; !has || v != nil && v != "" {
			given[name] = v
		}
	}
	vals, why = inputValues(schema, given)
	return vals, why, nil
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
	f := RunFacts{ID: of.Run, Automation: of.Name, Version: of.Version, State: queue.TurnWorking, Trigger: of.Trigger, Started: start.Time}
	if end != nil {
		f.State, f.Error, f.FailedStep, f.Ended = end.State, end.Error, end.Automation.Step, &end.Time
		f.Kept = kept{of: end.ErrorOf, key: of.KeyID, automation: of.Name}
	}
	return f
}

// GET /api/v0/automations/runs
func (a *API) listRuns(w http.ResponseWriter, r *http.Request) {
	before, limit, ok := pageParams(w, r)
	if !ok {
		return
	}
	name, c := r.URL.Query().Get("automation"), callerOf(r)
	reads := func(name string) bool { return c.keeps("getRun", policy.Named(policy.Automation, name)) }
	out := RunList{Runs: []RunFacts{}, RunsHidden: name != "" && !reads(name)}
	if !out.RunsHidden {
		runs, more, err := a.cfg.Store.RunPage(name, before, limit, reads)
		if err != nil {
			a.internal(w)
			return
		}
		for _, run := range runs {
			out.Runs = append(out.Runs, runFacts(run.Start, run.End))
		}
		if more {
			out.NextBefore = &runs[len(runs)-1].Start.Seq
		}
	}
	a.writeShown(w, c, http.StatusOK, &out, "getTurn")
}

// GET /api/v0/automations/runs/{id}
func (a *API) getRun(w http.ResponseWriter, r *http.Request, id string) {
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
	a.writeShown(w, callerOf(r), http.StatusOK, &v, "getTurn")
}

func (a *API) runView(st *runState) (RunView, error) {
	of := st.start.Automation
	v := RunView{RunFacts: runFacts(st.start, st.end), Key: of.KeyID, Session: of.Session, ReportTo: of.ReportTo, Turn: of.Turn, Inputs: of.Inputs,
		Due: of.Due, Event: of.Event, Origin: of.Origin, Via: of.Via}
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
			x.Run, x.Kept = e.Automation.Started, kept{of: e.ErrorOf, key: of.KeyID, automation: of.Name}
		} else if s.started != nil {
			j, found, err := a.cfg.Queue.StepTurn(queue.DefaultTeam, queue.Step{Run: st.id(), Step: s.def.ID}, stepIdem(st.id(), s.def.ID))
			if err != nil {
				return v, err
			}
			if found {
				x.Turn, x.Session = j.Turn, j.Session
			} else if below, err := a.runOfStep(st.id(), s.def.ID); err != nil {
				return v, err
			} else if below != nil {
				x.Run = below.id()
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
		doc: "Add an automation from its file, or from a package control serves. The file is a package of kind automation: a header, inputs, needs.agents and needs.integrations, on with call, 1 to 20 steps, and optionally outputs and report_to. " +
			"A step has an id, a tool it uses and with, that tool's inputs. The tool is a tool package, such as ask_agent, an integration's tool, such as github/list_pull_requests, or call_api. " +
			"needs lists the steps that must have ended completed before it starts: absent, the step written before it; [], none, so it starts at once and runs beside the others. {inputs.<name>} in with is an input of the run; {steps.<id>.result}, or another field, what a step it needs, directly or through others, ended with. " +
			"report_to is the session a run's result goes to, an id or an input that holds one; absent, the session whose turn starts the run by a call. " +
			"with gives inputs as it is added: a run takes one from its call, else from with, else its default.\n\n" +
			"on says what starts it, one or more: call; schedule, {every: 30m} or {cron, timezone}; and event, {event: turn.completed, filter: {agent, session, origin: {automation}}}, whose {event.turn}, {event.session} and {event.agent} its steps may read. " +
			"A schedule and an event are ons, made with it (GET /api/v0/ons shows them) and gone with it. Each starts a run with the inputs of with, so with must give every required one. A due time control was away for is skipped (missed), and so is a start while the run that on started before has not ended (overlap), and an event of work the automation is itself on the way to (circle): on.skipped says so. " +
			"Such a run asks with the automation's own key, made as it is added, by your key and with only the lines its steps need: startTurn on each agent and on the one of the report_to session, use of each integration at the level of its tools, and the action of each other call. A line your key does not hold, or an action of theirs that it forbids, is 403, and nothing is made; you need registerOn too. The key has no value and ends with yours, and its schedule and event with it (on.removed, key_ended). " +
			"So such a file writes out each agent and automation its steps name, and what it uses is added first. Added by a turn, its runs reach no further than that turn. " +
			"For a step that goes on in one session in every run, so that its agent remembers, open the session once (POST /api/v0/sessions with that agent, and from a turn with report none, else you hear each of its turns), have the step give ask_agent session: \"{inputs.<name>}\", and add the automation with that id as the input. It is an ask in that session like any other: its turn waits behind an earlier one there.\n\n" +
			"The check refuses, by field and saying how to fix it: a step with no id or two with one, a tool that is not there, an input the tool does not have or lacks, needs that name no step or go in a circle, a reference to a step this one does not need, an agent not in needs.agents, an integration not in needs.integrations, and more than 20 steps. " +
			"An integration's tool is checked against its service's own schema when the integration is there and your key may read it (getIntegration), and in any case when the step starts. " +
			"A step calls no route at permissions, as no tool package does, and none that makes something new and takes no idempotency_key: each call carries one made of the run's id and the step's, so a call sent again gets the same result. " +
			"The agents are not made or changed by it, and one that is missing stops no add. An agent, a session, an integration or an automation your key may not read is answered as one that is not there.\n\n" +
			"With dry_run nothing is stored: the reply is the plan, each step in words and the lines of its own key, or the refusal. A dry run is checkAutomation, at read; an add is addAutomation, at permissions. To change an automation, remove it and add the new file.",
		body: NewAutomation{},
		replies: []reply{ok(201, AutomationView{}, "Added."), ok(200, AutomationPlan{}, "With dry_run: the plan, or why the file is refused."), badRequest,
			fail(404, "This service keeps no queue."), fail(403, "Your key may not add it, or does not hold a line its own key needs: rule names it."), fail(409, "An automation of that name is there, or there are too many keys."), storeFailed},
		serve: plain((*API).addAutomation)},
	{method: "GET", path: "/api/v0/automations", op: "listAutomations", level: policy.Read, in: inNone, res: policy.Automation,
		tag: "Automations", summary: "List automations",
		doc:     "The automations your key may run, by name: each with the first line of its description and what starts it. One whose on has call is run with POST /api/v0/automations/{name}/runs, by the tool run_automation where it is added. One your key may not list, read and run is left out. Each has its last run (last_run), when its schedule is next due (due), the last start it skipped (skipped) and which of its own starts have ended (ended_starts), so a page of them is one read; runs_hidden says that your key may not read its runs, which is not the same as none.",
		query:   []param{{name: "q", doc: "Only those whose name, title or description holds this text, ignoring case."}},
		replies: []reply{ok(200, AutomationList{}, "The automations."), storeFailed},
		serve:   plain((*API).listAutomations)},
	{method: "GET", path: "/api/v0/automations/runs", op: "listRuns", action: "getRun", level: policy.Read, in: inNone, res: policy.Automation,
		tag: "Automations", summary: "List runs",
		doc:     "The runs of automations, newest first, those of removed ones too. Only those of automations your key may read runs of; with automation, runs_hidden says that it is not one of them.",
		query:   []param{qAutomation, {name: "before", doc: "next_before of the page before.", integer: true}, {name: "limit", doc: "At most this many.", integer: true, min: 1, max: maxLimit}},
		replies: []reply{ok(200, RunList{}, "A page of runs."), badRequest, storeFailed},
		serve:   plain((*API).listRuns)},
	{method: "GET", path: "/api/v0/automations/runs/{id}", op: "getRun", level: policy.Read, in: inNone, res: policy.Automation, at: atRun,
		idDoc: "The run's id (ar_ and 16 hex digits).",
		tag:   "Automations", summary: "Get a run",
		doc: "One run: each step, its state, the turn it started and its result; the step that failed and why; and, once completed, the outputs. " +
			"It is read from the record's events of the run. Its results are read by who may read the run, whatever session a step worked in. " +
			"A run of an automation your key may not read runs of is refused as any other read is, with the line that refuses it, which may name the automation (403).",
		replies: []reply{ok(200, RunView{}, "The run."), fail(404, "No such run."), storeFailed},
		serve:   (*API).getRun},
	{method: "POST", path: "/api/v0/automations/runs/{id}/stop", op: "stopRun", level: policy.Write, in: inNone, res: policy.Automation, at: atRun,
		idDoc: "The run's id (ar_ and 16 hex digits).",
		tag:   "Automations", summary: "Stop a run",
		doc: "Stop a run: it ends canceled and no later step starts. Every step at work and everything made below its steps is stopped with it, at any depth: turns, calls of integrations (one that has left may have been done), waiting jobs, timers and other ons (on.removed says run_stopped), and runs, and nothing below it can start more. An apply or another change of a folder that a runner has begun finishes. An agent whose turn is a step may stop its own run. " +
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
		doc:     "Remove an automation. Its schedule and its event start nothing more, and its own key ends. Its runs that have not ended end canceled, and everything below their steps is stopped. Its agents stay, and the record keeps its file and its runs.",
		replies: []reply{{status: 204, doc: "Removed.", empty: true}, fail(404, "No such automation."), storeFailed},
		serve:   (*API).removeAutomation},
	{method: "POST", path: "/api/v0/automations/{id}/runs", op: "runAutomation", level: policy.Write, in: inNone, res: policy.Automation,
		idDoc: "The automation's name.",
		tag:   "Automations", summary: "Run an automation",
		doc: "Start a run. The reply names it at once. Each step starts once the steps it needs have ended completed, so steps that do not need each other run side by side.\n\n" +
			"A step's call is made with your key, as that key is when the step starts: an API key's own, or the key of the agent whose turn asks. (A run a schedule or an event starts asks with the automation's own.) So a step does nothing you could not do by hand, and a key that ends in between ends the run failed. " +
			"A run a turn starts reaches no further than that turn: a step's session opens below the turn's own, where an ask of it would, and from a copy no step works in the folder as it is or asks an agent that runs with no box.\n\n" +
			"A step whose call starts a turn ends when that turn ends, with its last reply. One that starts a run of another automation ends when that run does, with its outputs by name, and result the one named result; stopping this run stops that one, and no automation is started so for work it is on the way to (409, circle: the step fails). Any other ends with its call's answer. A result over 32 KiB is cut, with a line that says so. Where a step's result goes into a prompt it is marked and fenced as that step's, never the person's words; an integration's answer is marked as an outside service's. " +
			"A step that calls an integration's tool needs use on that integration, at the tool's level, and is recorded as any such call (integration.requested, with the step in origin). " +
			"After a step fails no other starts, and none is tried again. Those at work finish and are recorded; then the run ends failed and names the first that failed. " +
			"Control may stop at any point: the run goes on from the record, and no step starts two turns. A call that cannot be made twice safely, and whose end is not known, fails the step (unknown); an integration's call always is one.\n\n" +
			"When the run ends, its result is delivered once, as a later turn, to the session the file's report_to names, else to the one whose turn started it. Your key must allow startTurn on the agent of the report_to session: it is asked now (403), and again when the result is delivered. A delivery that is refused then, or whose session is archived or gone, is delivery.refused in the record, and is not tried again. Any other run is read at GET /api/v0/automations/runs/{id}.",
		body: RunRequest{},
		replies: []reply{ok(202, StartedRun{}, "The run, started or, for a retry, the one the key started."), badRequest,
			fail(403, "The key may not start a turn in the report_to session."), fail(404, "No such automation."), fail(409, "idempotency_key started a run with other inputs, the automation has no on.call, or a step asks and the automation is on the way to it."), storeFailed},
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
