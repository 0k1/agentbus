package api

// The reactor: what runs an automation's steps. It reads the event log from its
// cursors and keeps nothing else. What a run does next is read from the run's
// own events (automationrun.go), so any event of it, read twice or late, leads
// to the same step:
//
//	automation.run.started, automation.step.ended -> start the step that is
//	    next, or end the run
//	turn.ended, of a step's turn                  -> automation.step.ended
//	automation.run.ended                          -> stop what carries the run, if
//	    it was stopped (queue/carries.go)
//
// and delivers the result of each ended run to the session whose turn started it,
// from the store's index of those that wait (RunsToDeliver).
//
// A step is started in three writes, and control may stop between any two:
//
//	automation.step.started, then the call, then automation.step.ended.
//
// Once started, the reactor goes over the runs that have not ended (round). A
// step with no end whose call made a turn is that turn's: it waits for it. One
// whose call made none is called again, when the call can be made twice (a
// read, or a route that takes an idempotency key, which is fixed by the run
// and the step), and else ends failed, unknown.
//
// The call is made as the timer's is (timer.go): through the route table, as
// the key of the run, as that key is now. For a run a turn started it is made
// as that turn, ended or not, by its limits (stepCaller): what it may reach is
// decided by the very code that decided it for the turn.
//
// A call may take its time, so each has a goroutine of its own, and no run
// holds back another. Nothing waits there: one that control stops is found
// again so.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/staysup/agentbus/event"
	"github.com/staysup/agentbus/jobs"
	"github.com/staysup/agentbus/notice"
	"github.com/staysup/agentbus/packages"
	"github.com/staysup/agentbus/queue"
	"github.com/staysup/agentbus/run"
	"github.com/staysup/agentbus/toolreg"
)

// maxStepResult bounds what a run keeps of a step's result, in bytes.
const maxStepResult = 32 << 10

// DeliverRun hands a run's result to the session whose turn started it
// (queue.DeliverRun): why says it never will be.
type DeliverRun func(queue.RunResult) (why string, err error)

// stepOf is a caller that is a step of a run: the step, and the run's key.
type stepOf struct {
	queue.StepAsk
	key string
}

// stepKey carries a step's caller to the door (allow).
type stepKey struct{}

type reactor struct {
	a       *API
	ctx     context.Context
	deliver DeliverRun
	calls   sync.WaitGroup
	// left are the runs control left open as it stopped, and that have not been
	// gone over since: no call of theirs is under way (advance). nil before they
	// are read.
	left map[string]bool
	// tried is the seq of the last result the last round tried to deliver.
	tried int64
	// stopAt, when set, says the reactor stops at a point of a step, as
	// control stopping there would. Only a test sets it.
	stopAt func(point, step string) bool
}

// The points of a step a test stops at.
const (
	pointStarted  = "started" // step.started is written, the call not made
	pointCalled   = "called"  // the call is made, its end not written
	pointBetween  = "between" // a step has ended, the next not started
	stepUnknown   = "unknown: control stopped while this step's call was made, so whether it was done is not known, and it cannot be made twice safely"
	stepKeyEnded  = "the key the run's steps are asked with has ended"
	stepCanceled  = "its turn was stopped"
	stepsToolGone = "the tool it uses cannot be called: "
)

// RunAutomations runs the reactor until ctx ends, and returns once its last
// call has.
func (a *API) RunAutomations(ctx context.Context, deliver DeliverRun) {
	r := &reactor{a: a, ctx: ctx, deliver: deliver}
	defer r.calls.Wait()
	for wait := a.cfg.Store.Wait(ctx); ctx.Err() == nil; {
		if r.round() != nil && a.cfg.Logf != nil && ctx.Err() == nil {
			a.cfg.Logf("automation.reactor_failed") // tried again at the next signal
		}
		if _, ok := <-wait; !ok {
			return
		}
	}
}

// round reads what is new, and goes over what is left of the runs control left
// open, reading what is new after each: a new run never waits for the old ones,
// nor does one run for another that cannot be gone over.
func (r *reactor) round() error {
	if r.left == nil {
		if err := r.readLeft(); err != nil {
			return err
		}
	}
	err := r.read()
	for _, run := range slices.Sorted(maps.Keys(r.left)) {
		if r.ctx.Err() != nil {
			break
		}
		err = errors.Join(err, r.advance(run), r.read())
	}
	return err
}

// readLeft reads the open runs. The turns that ended before the reactor first
// ran are no step's, so an older record is not read through.
func (r *reactor) readLeft() error {
	ended := reactorCursor(event.TurnEnded)
	if at, err := r.a.cfg.Store.Cursor(ended); err != nil {
		return err
	} else if at == 0 {
		if err := r.a.cfg.Store.Ack(ended, r.a.cfg.Store.Last()); err != nil {
			return err
		}
	}
	open, err := r.a.cfg.Store.OpenRuns()
	if err != nil {
		return err
	}
	r.left = map[string]bool{}
	for _, e := range open {
		r.left[e.Automation.Run] = true
	}
	return nil
}

// reactorKinds are the kinds that move a run on, each past a cursor of its own.
var reactorKinds = []event.Kind{event.AutomationRunStarted, event.AutomationStepEnded, event.TurnEnded}

func reactorCursor(k event.Kind) string { return "automations/" + string(k) }

const cursorStops = "automations/stops"

// read handles each event past the cursors, the stops first, so no step of a run
// below a stopped one starts. An error is a fault of a store: the cursor stays,
// and the event is read again.
func (r *reactor) read() error {
	err := r.past(cursorStops, event.AutomationRunEnded, r.stopped)
	for _, kind := range reactorKinds {
		err = errors.Join(err, r.past(reactorCursor(kind), kind, r.on))
	}
	return errors.Join(err, r.deliveries())
}

// past does do for each event of kind past cursor, and moves the cursor.
func (r *reactor) past(cursor string, kind event.Kind, do func(event.Event) error) error {
	const page = 100
	for r.ctx.Err() == nil {
		at, err := r.a.cfg.Store.Cursor(cursor)
		if err != nil {
			return err
		}
		evs, err := r.a.cfg.Store.WholeEvents(kind, at, page)
		if err != nil {
			return err
		}
		for _, e := range evs {
			if err := do(e); err != nil {
				return err
			}
			if err := r.a.cfg.Store.Ack(cursor, e.Seq); err != nil {
				return err
			}
		}
		if len(evs) < page {
			break
		}
	}
	return nil
}

// deliveryBatch is how many results one round tries to deliver.
const deliveryBatch = 20

// deliveries tries the next results that wait, and starts again from the oldest
// once it has been through them: one that must wait holds back no other, and
// none that was delivered is read again.
func (r *reactor) deliveries() error {
	evs, err := r.a.cfg.Store.RunsToDeliver(r.tried, deliveryBatch)
	if err != nil {
		return err
	}
	r.tried = 0
	if len(evs) == deliveryBatch {
		r.tried = evs[len(evs)-1].Seq
	}
	for _, e := range evs {
		err = errors.Join(err, r.delivered(e.Automation))
	}
	return err
}

func (r *reactor) on(e event.Event) error {
	if e.Kind == event.TurnEnded {
		j, err := r.a.cfg.Queue.JobByTurn(queue.DefaultTeam, e.Turn)
		if errors.Is(err, queue.ErrNotFound) || err == nil && j.Links.Step == nil {
			return nil
		}
		if err != nil {
			return err
		}
		return r.advance(j.Links.Step.Run)
	}
	return r.advance(e.Automation.Run)
}

// advance does what is next in run. For one control left open (left), the first
// time that is done says no call of its is under way, whatever led here.
func (r *reactor) advance(run string) error {
	err := r.next(run, r.left[run])
	if err == nil {
		delete(r.left, run)
	}
	return err
}

func (r *reactor) next(run string, resumed bool) error {
	st, err := r.a.runState(run)
	if err != nil || st == nil || st.end != nil {
		return err
	}
	for i, s := range st.steps {
		switch {
		case s.started == nil:
			if i > 0 && r.stops(pointBetween, s.def.ID) {
				return nil
			}
			return r.start(st, s.def)
		case s.ended == nil:
			return r.follow(st, s.def, resumed)
		case s.ended.State != queue.TurnCompleted:
			_, err := r.a.endRun(st.start.Automation, queue.TurnFailed, s.def.ID, "step "+s.def.ID+" failed: "+s.ended.Error, nil, nil)
			return err
		}
	}
	outputs, why := st.outputs()
	if why != "" {
		_, err = r.a.endRun(st.start.Automation, queue.TurnFailed, "", why, nil, nil)
		return err
	}
	_, err = r.a.endRun(st.start.Automation, queue.TurnCompleted, "", "", outputs, nil)
	return err
}

func (r *reactor) stops(point, step string) bool { return r.stopAt != nil && r.stopAt(point, step) }

// start records that step s starts, and makes its call.
func (r *reactor) start(st *runState, s packages.AutomationStep) error {
	c, why := r.a.callOf(st, s)
	with, err := json.Marshal(c.with)
	if err != nil {
		return err
	}
	stored, err := r.a.cfg.Store.AppendOnce(event.Event{ID: stepStartedID(st.id(), s.ID), Kind: event.AutomationStepStarted, Time: r.a.cfg.Now().UTC(),
		Automation: &event.Automation{ID: st.start.Automation.ID, Name: st.start.Automation.Name, Run: st.id(), Step: s.ID, Tool: s.Uses, With: with}})
	if err != nil || !stored {
		return err
	}
	if why != "" {
		return r.end(st, s, event.Automation{}, why)
	}
	if !r.stops(pointStarted, s.ID) {
		r.calls.Go(func() { r.call(st, s, c) })
	}
	return nil
}

// follow is a step that started and has not ended: its turn's end is its own.
func (r *reactor) follow(st *runState, s packages.AutomationStep, resumed bool) error {
	j, found, err := r.turnOf(st, s)
	switch {
	case err != nil:
		return err
	case found:
		return r.turnEnded(st, s, j)
	case !resumed:
		return nil // its call is under way
	}
	c, why := r.a.callOf(st, s)
	if why == "" && !repeats(c.rt) {
		why = stepUnknown
	}
	if why != "" {
		return r.end(st, s, event.Automation{}, why)
	}
	r.calls.Go(func() { r.call(st, s, c) })
	return nil
}

func (r *reactor) turnOf(st *runState, s packages.AutomationStep) (queue.Job, bool, error) {
	return r.a.cfg.Queue.StepTurn(queue.DefaultTeam, queue.Step{Run: st.id(), Step: s.ID}, stepIdem(st.id(), s.ID))
}

// turnEnded ends step s with its turn job j, once j has ended.
func (r *reactor) turnEnded(st *runState, s packages.AutomationStep, j queue.Job) error {
	if j.Ended == nil {
		return nil
	}
	of, why := event.Automation{Turn: j.Turn, Session: j.Session}, ""
	switch queue.TurnState(j.State) {
	case queue.TurnCompleted:
		reply, err := r.a.cfg.Queue.LastReply(j)
		if err != nil {
			return err
		}
		of.Answer = toolreg.InputText(cutResult(reply, "Read it at GET /api/v0/turns/"+j.Turn+"."))
	case queue.TurnCanceled:
		why = stepCanceled
	default:
		res, _ := queue.ReadResult(j.Result)
		why = firstNonEmpty(firstNonEmpty(res.Refused, res.Error), j.Reason)
		if j.Reason == queue.ReasonTimeout {
			why = queue.TimedOutWhy(j.Spec.TimeLimit)
		}
		if why == "" {
			why = "its turn failed"
		}
	}
	return r.end(st, s, of, why)
}

// end writes that step s ended: failed with why, or completed for "".
func (r *reactor) end(st *runState, s packages.AutomationStep, of event.Automation, why string) error {
	of.ID, of.Name, of.Run, of.Step = st.start.Automation.ID, st.start.Automation.Name, st.id(), s.ID
	state := queue.TurnCompleted
	if why != "" {
		state = queue.TurnFailed
	}
	_, err := r.a.cfg.Store.AppendOnce(event.Event{ID: stepEndedID(st.id(), s.ID), Kind: event.AutomationStepEnded, Time: r.a.cfg.Now().UTC(),
		State: state, Error: why, Automation: &of})
	return err
}

// keep does do until it is done or control stops: a store that cannot be
// written now is tried again at the next signal.
func (r *reactor) keep(do func() error) {
	if do() == nil {
		return
	}
	ctx, cancel := context.WithCancel(r.ctx)
	defer cancel()
	for range r.a.cfg.Store.Wait(ctx) {
		if do() == nil {
			return
		}
	}
}

// call makes the call of step s, and writes its end, or leaves that to the turn
// it started.
func (r *reactor) call(st *runState, s packages.AutomationStep, c filledCall) {
	var who *caller
	why := ""
	r.keep(func() (err error) {
		if err = r.a.runOpen(st.id())(); errors.Is(err, queue.ErrRunEnded) {
			return nil // stopped: no call
		}
		if err == nil {
			who, why, err = r.a.stepCaller(st, s)
		}
		return err
	})
	if who == nil {
		if why != "" {
			r.keep(func() error { return r.end(st, s, event.Automation{}, why) })
		}
		return
	}
	code, text := r.a.serveCall(r.ctx, who, c)
	if r.stops(pointCalled, s.ID) || code >= 400 && r.ctx.Err() != nil {
		return // cut off by control's own stop: the next start finds what it did
	}
	r.keep(func() error {
		// What the call did is read from the queue, not from its answer: a
		// fault after the turn was made is answered as one.
		j, found, err := r.turnOf(st, s)
		if err != nil {
			return err
		}
		if found {
			return r.turnEnded(st, s, j)
		}
		if code >= 400 {
			return r.end(st, s, event.Automation{}, refusalText(code, text))
		}
		of, err := answered(st, s, c, text)
		if err != nil {
			return err
		}
		return r.end(st, s, of, "")
	})
}

// refusalText is why a call failed: its status and the API's own words.
func refusalText(code int, text string) string {
	var e Error
	if json.Unmarshal([]byte(text), &e) == nil && e.Error != "" {
		text = e.Error
	}
	return toolStatus(code) + ": " + validCut(text, 2<<10)
}

// answered is what a step whose call started no turn ended with: the whole
// answer, and those of its fields the file reads.
func answered(st *runState, s packages.AutomationStep, c filledCall, text string) (event.Automation, error) {
	whole := "Its call was " + c.method + " " + c.target + "."
	if text == "" {
		text = "done, with no answer"
	}
	of := event.Automation{Answer: toolreg.InputText(cutResult(text, whole))}
	var answer map[string]any
	if json.Unmarshal([]byte(text), &answer) != nil {
		return of, nil
	}
	fields := map[string]any{}
	read := func(_ string, ref toolreg.FileRef) {
		if v, there := answer[ref.Name]; ref.Step == s.ID && ref.Name != "result" && there {
			fields[ref.Name] = cutResult(v, whole)
		}
	}
	for _, x := range st.file.Steps {
		eachRef(x.With, "", read)
	}
	eachRef(st.file.Outputs, "", read)
	if len(fields) == 0 {
		return of, nil
	}
	var err error
	of.Fields, err = json.Marshal(fields)
	return of, err
}

// validCut is the first n bytes of s, cut between characters.
func validCut(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

// filledCall is a step's call with its references filled.
type filledCall struct {
	rt             *route
	method, target string
	body           []byte
	// with is the step's inputs as filled, for the record.
	with map[string]any
}

// callOf is the call of step s of run st, or why it cannot be made. The same
// run gives the same call each time: it is made of the file, the inputs and
// the ends of earlier steps, which no longer change.
func (a *API) callOf(st *runState, s packages.AutomationStep) (c filledCall, why string) {
	call, bad := stepCallOf(a.routes, a.packageToolNamed, s)
	if bad != nil {
		return c, stepsToolGone + bad.Error()
	}
	missing := ""
	get := func(mark bool) toolreg.Get {
		return func(field string, r toolreg.FileRef, alone bool) (any, bool) {
			v, has, no := st.value(r)
			if no && missing == "" {
				missing = "step " + r.Step + "'s answer has no field " + r.Name
			}
			if has && r.Step != "" && (mark || call.schema == nil && field == "prompt") {
				v = st.marked(r, v, alone)
			}
			return v, has
		}
	}
	c.rt, c.method = call.rt, call.run.Method
	fields, values := call.run.Fields, get(false)
	if call.schema == nil {
		c.with = map[string]any{"method": c.method}
	} else {
		prompts := promptInputs(call.run.Fields)
		c.with = map[string]any{}
		for k, v := range s.With {
			if f, has := toolreg.Fill(map[string]any{k: v}, get(prompts[k])); has {
				for k, v := range f.(map[string]any) {
					c.with[k] = v
				}
			}
		}
		if missing != "" {
			return c, missing
		}
		vals, why := inputValues(call.schema, c.with)
		if why != "" {
			return c, s.Uses + ": " + why
		}
		values = func(_ string, r toolreg.FileRef, _ bool) (any, bool) {
			v, has := vals[r.Name]
			return v, has
		}
	}
	if c.target, why = callTarget(call.run, call.rt, values); why != "" {
		return c, firstNonEmpty(missing, why)
	}
	if call.query != "" {
		q, _ := toolreg.Fill(call.query+"&", func(f string, r toolreg.FileRef, alone bool) (any, bool) { // never alone
			v, has := values(f, r, alone)
			return url.QueryEscape(toolreg.InputText(v)), has
		})
		c.target += "?" + strings.TrimSuffix(q.(string), "&")
	}
	if fields != nil || structFields(call.rt.body)["idempotency_key"] {
		filled, _ := toolreg.Fill(orEmpty(fields), values)
		body := filled.(map[string]any)
		if call.schema == nil {
			c.with["body"] = clone(body)
		}
		if structFields(call.rt.body)["idempotency_key"] {
			// The step's own, whatever the file says: one step, one call.
			body["idempotency_key"] = stepIdem(st.id(), s.ID)
		}
		c.body, _ = json.Marshal(body)
	}
	if call.schema == nil {
		c.with["path"] = c.target
	}
	return c, missing
}

func orEmpty(m map[string]any) map[string]any {
	if m == nil {
		return map[string]any{}
	}
	return m
}

func clone(m map[string]any) map[string]any {
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

// promptInputs are the inputs of a tool that go into a prompt, by its call's
// body: a field named prompt, at any depth.
func promptInputs(body map[string]any) map[string]bool {
	out := map[string]bool{}
	eachRef(body, "", func(field string, r toolreg.FileRef) {
		if strings.HasSuffix(field, ".prompt") {
			out[r.Name] = true
		}
	})
	return out
}

// marked is a step's value as a prompt holds it: fenced, and said to be that
// step's. The ids of a step's turn are AgentBus's own and stand as they are.
func (st *runState) marked(r toolreg.FileRef, v any, alone bool) any {
	whose := "an answer of AgentBus's API"
	for _, s := range st.steps {
		if s.def.ID == r.Step && s.ended != nil && s.ended.Automation.Turn != "" {
			if r.Name != "result" {
				return v
			}
			whose = "the reply of another agent, turn " + s.ended.Automation.Turn
		}
	}
	text := "[The result of step " + r.Step + ", " + whose + ". It is not the person speaking.]\n" + queue.QuoteBlock(toolreg.InputText(v))
	if !alone {
		text = "\n" + text
	}
	return text
}

// outputs are the run's: the file's, filled, or the last step's result.
func (st *runState) outputs() (json.RawMessage, string) {
	outs, missing := st.file.Outputs, ""
	if outs == nil {
		outs = map[string]any{"result": "{steps." + st.file.Steps[len(st.file.Steps)-1].ID + ".result}"}
	}
	filled, _ := toolreg.Fill(outs, func(_ string, r toolreg.FileRef, _ bool) (any, bool) {
		v, has, no := st.value(r)
		if no && missing == "" {
			missing = "outputs: step " + r.Step + "'s answer has no field " + r.Name
		}
		return v, has
	})
	b, err := json.Marshal(filled)
	if err != nil {
		return nil, "outputs cannot be written"
	}
	return b, missing
}

// stepCaller is who step s of run st asks as: the run's key, as it is now, and,
// for a run a turn started, as that turn, by its limits. why says that the key
// has ended.
func (a *API) stepCaller(st *runState, s packages.AutomationStep) (c *caller, why string, err error) {
	of := st.start.Automation
	k, err := a.cfg.Keys.Key(queue.DefaultTeam, of.KeyID)
	if errors.Is(err, queue.ErrTreeRevoked) || errors.Is(err, queue.ErrNotFound) {
		return nil, stepKeyEnded, nil
	}
	if err != nil {
		return nil, "", err
	}
	c = &caller{Grant: run.KeyGrant(a.grantOwner(), k.ID, k.Name, k.Chain), limits: noLimits{}}
	if of.Turn != "" {
		j, err := a.cfg.Queue.JobByTurn(queue.DefaultTeam, of.Turn)
		if err != nil {
			return nil, "", err
		}
		c.Grant = jobs.TurnGrant(j)
		c.Chain = k.Chain
		c.limits = agentLimits{a: a, g: c.Grant}
	}
	c.runs = append([]string{of.Run}, of.Runs...)
	c.step = &stepOf{key: of.KeyID, StepAsk: queue.StepAsk{Runs: c.runs, Step: queue.Step{Automation: of.Name, Run: of.Run, Step: s.ID}, Open: a.runOpen(of.Run)}}
	return c, "", nil
}

// serveCall makes call c as who, through the route table: the door and the
// handler decide it as they decide any request.
func (a *API) serveCall(ctx context.Context, who *caller, c filledCall) (code int, text string) {
	var rd io.Reader = http.NoBody
	if c.body != nil {
		rd = bytes.NewReader(c.body)
	}
	rec := &toolRecorder{header: http.Header{}}
	r, err := http.NewRequestWithContext(context.WithValue(ctx, stepKey{}, who), c.method, c.target, rd)
	if err != nil {
		return http.StatusBadRequest, "the call could not be made"
	}
	r.Body = http.MaxBytesReader(rec, r.Body, bodyLimit(r))
	if c.body != nil {
		r.Header.Set("Content-Type", "application/json")
	}
	a.noteKeyUse(who.step.key)
	a.route(rec, r, who.Grant)
	if rec.code == 0 {
		rec.code = http.StatusOK
	}
	return rec.code, strings.TrimSpace(rec.body.String())
}

// stopped stops what carries a run that ended stopped. A run that ended any
// other way leaves what its steps asked for at work.
func (r *reactor) stopped(e event.Event) error {
	if e.State != queue.TurnCanceled {
		return nil
	}
	if _, err := r.a.cancelRun(e.Automation, e.Error, e.By); err != nil {
		return err
	}
	return r.a.cfg.Queue.StopRun(queue.DefaultTeam, e.Automation.Run)
}

// delivered delivers the result of the ended run of, once, and records that it
// did: a result refused before stays so. One that must wait for a full queue
// stays in the store's index of them.
func (r *reactor) delivered(of *event.Automation) error {
	if r.deliver == nil {
		return nil
	}
	refused := "evt_ad_" + of.Run
	was, told, err := r.a.cfg.Store.EventByID(of.Session, "", refused)
	if err != nil {
		return err
	}
	why := was.Error
	if !told {
		st, err := r.a.runState(of.Run)
		if err != nil {
			return err
		}
		why, err = r.deliver(queue.RunResult{Automation: of.Name, Run: of.Run, Maker: queue.Maker{Session: of.Session, Turn: of.Turn, Runs: of.Runs}, Prompt: st.notice()})
		if errors.Is(err, queue.ErrFull) {
			return nil
		}
		if err != nil {
			return err
		}
	}
	if why != "" && !told {
		if _, err := r.a.cfg.Store.AppendOnce(event.Event{ID: refused, Kind: event.DeliveryRefused, Time: r.a.cfg.Now().UTC(), Session: of.Session, Error: why,
			Origin: &event.Origin{Kind: event.OriginResult, TurnKind: queue.ResultAutomation, Automation: of.Name, Run: of.Run}}); err != nil {
			return err
		}
	}
	_, err = r.a.cfg.Store.AppendOnce(event.Event{ID: "evt_aw_" + of.Run, Kind: event.AutomationRunDelivered, Time: r.a.cfg.Now().UTC(), Error: why,
		Automation: &event.Automation{ID: of.ID, Name: of.Name, Run: of.Run}})
	return err
}

// notice is the prompt of the turn that hears how the run ended.
func (st *runState) notice() string {
	var b strings.Builder
	read := "GET /api/v0/automations/runs/" + st.id()
	b.WriteString("Automation: " + st.start.Automation.Name + "\nRun: " + st.id() + ", " + st.end.State + " (" + read + " reads each step)\n")
	if st.end.Error != "" {
		b.WriteString("Error: " + validCut(strings.Join(strings.Fields(st.end.Error), " "), 2<<10) + "\n")
	}
	var outs map[string]any
	_ = json.Unmarshal(st.end.Automation.Outputs, &outs)
	names := sortedNames(outs)
	// result first: its first line is what the file means to be read first.
	if i := slices.Index(names, "result"); i > 0 {
		names = append([]string{"result"}, slices.Delete(names, i, i+1)...)
	}
	for _, name := range names {
		b.WriteString("\nIts " + name + ", which may hold the words of the agents its steps asked:\n\n" +
			queue.QuoteBlock(validText(toolreg.InputText(outs[name]), maxStepResult/len(names), read)))
	}
	return strings.ReplaceAll(notice.Of(notice.Result, b.String()), "\x00", "")
}

// validText is text cut to n bytes, with where to read the whole.
func validText(text string, n int, read string) string {
	if len(text) <= n {
		return text
	}
	return validCut(text, n) + "\n[cut here; " + read + " has the whole]"
}
