package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/staysup/agentbus/event"
	"github.com/staysup/agentbus/policy"
	"github.com/staysup/agentbus/queue"
	"github.com/staysup/agentbus/store"
)

// notNamed are the fields that hold an id or a name and have no tag, and why.
var notNamed = map[string]string{
	"Automation.ID":         "what the event is about: its guard has asked",
	"Automation.Name":       "what the event is about: its guard has asked",
	"Automation.Run":        "what the event is about: its guard has asked",
	"Automation.On":         "the automation's own schedule or event",
	"Automation.KeyID":      "the run's own key, session, turn and report_to are shown to who may read the run",
	"Automation.Session":    "the run's own, or its step's",
	"Automation.Turn":       "the run's own, or its step's",
	"Automation.ReportTo":   "the run's own",
	"Automation.Step":       "a step of the run's own file",
	"Automation.Tool":       "a tool the run's own file names",
	"AutomationCaller.Step": "a step of the run beside it, which is asked",
	"On.ID":                 "what the event is about: its guard has asked",
	"On.Subject":            "the one turn or command of an on made before 0.6.8, asked by the session it delivers to",

	"OnView.ID":     "what the view is about",
	"OnView.Turn":   "the one turn or command of an on made before 0.6.8, asked by the session it delivers to",
	"OnView.Key":    "the on's own key: getKey is at permissions, so an agent that may read the on would lose it",
	"OnView.Starts": "the turn a timer starts, as it was sent: who may read the timer reads it",

	"RunFacts.ID":         "what the view is about: its route has asked",
	"RunFacts.Automation": "what the view is about: its route has asked",
	"RunFacts.FailedStep": "a step of the run's own file",
	"RunView.Key":         "the run's own key, session, turn and report_to are shown to who may read the run",
	"RunView.Session":     "the run's own",
	"RunView.Turn":        "the run's own",
	"RunView.ReportTo":    "the run's own",
	"RunStep.ID":          "a step of the run's own file",
	"RunStep.Uses":        "a tool the run's own file names",
	"RunStep.Turn":        "the step's own turn: its result is shown beside it",
	"RunStep.Session":     "the step's own",

	"AutomationFacts.Name": "what the view is about: its route has asked",
	"AutomationFacts.On":   "the automation's own file",
	"AutomationView.ID":    "what the view is about: its route has asked",
	"AutomationView.File":  "the automation's own file",
	"AutomationView.Key":   "the automation's own key",
}

// wordsOnly are the fields, by their JSON names, in which AgentBus puts no id and no
// name of a thing, and why. An error is not one: it is tagged text.
var wordsOnly = map[string]string{
	"kind":         "person or agent",
	"event":        "a word of a fixed list: what an on waits for",
	"report":       "done or every",
	"reason":       "a word of a fixed list: why an on ended or skipped",
	"trigger":      "a word of a fixed list: what started a run",
	"state":        "a word of a fixed list",
	"start":        "schedule or event",
	"every":        "an interval, as the person wrote it",
	"cron":         "five fields of times, as the person wrote them",
	"timezone":     "a zone of the IANA list",
	"digest":       "a hash of the file",
	"title":        "the automation's own file, which its reader reads",
	"summary":      "the automation's own file, which its reader reads",
	"package_file": "the automation's own file, which its reader reads",
	"inputs":       "content: what a caller gave",
	"with":         "content: what the file and a caller gave",
	"answer":       "content: what an agent, a service or a call said",
	"step_fields":  "content: fields of that answer",
	"outputs":      "content: made of those answers by the file",
	"result":       "content: a step's answer",
}

// Every field of these types that can hold an id or a name says what it names, or
// is excused above. A new one fails here until it does.
func TestEveryNameSaysWhatItNames(t *testing.T) {
	t.Parallel()
	excused, words, seen := map[string]bool{}, map[string]bool{}, map[reflect.Type]bool{}
	var look func(ty reflect.Type, inEvent bool)
	look = func(ty reflect.Type, inEvent bool) {
		for ty.Kind() == reflect.Pointer || ty.Kind() == reflect.Slice {
			ty = ty.Elem()
		}
		if ty.Kind() != reflect.Struct || seen[ty] || !strings.Contains(ty.PkgPath(), "agentbus") {
			return
		}
		seen[ty] = true
		for i := range ty.NumField() {
			f := ty.Field(i)
			at := ty.Name() + "." + f.Name
			kind, by, leave := named(f)
			if inEvent && (leave || kind == "text") {
				t.Errorf("%s: only a field of the event itself can be left out of it or told in words (eventReader.serves)", at)
			}
			if notNamed[at] != "" {
				excused[at] = true
				if kind != "" {
					t.Errorf("%s is tagged and excused", at)
				}
				continue
			}
			in := f.Type
			for in.Kind() == reflect.Pointer || in.Kind() == reflect.Slice && in != reflect.TypeFor[json.RawMessage]() {
				in = in.Elem()
			}
			text := in.Kind() == reflect.String || in == reflect.TypeFor[json.RawMessage]() || in.Kind() == reflect.Map || in.Kind() == reflect.Interface
			switch {
			case kind == "" && !text:
				look(f.Type, inEvent)
			case kind == "" && wordsOnly[jsonName(f)] != "":
				words[jsonName(f)] = true
			case kind == "text" && f.Type.Kind() == reflect.String && by == "" && !leave:
			case kind == "":
				t.Errorf("%s holds text and does not say what it names: give it the tag names, or a reason here", at)
			case kind != "" && (!slices.Contains(nameKinds, kind) || in.Kind() != reflect.String):
				t.Errorf("%s names a %q, of a %s", at, kind, in)
			}
			if of, there := ty.FieldByName(by); by != "" && (!there || of.Type.Kind() != reflect.String) {
				t.Errorf("%s is of %q, which is no text beside it", at, by)
			}
		}
	}
	for _, v := range []any{event.On{}, event.Automation{}, event.By{}} {
		look(reflect.TypeOf(v), true)
	}
	for _, v := range []any{OnView{}, RunView{}, AutomationFacts{}, AutomationView{}} {
		look(reflect.TypeOf(v), false)
	}
	for at := range notNamed {
		if !excused[at] {
			t.Errorf("%s is excused and is no field here", at)
		}
	}
	for name := range wordsOnly {
		if !words[name] {
			t.Errorf("%s is excused and is no field here", name)
		}
	}
	// Of an event itself, and of a turn's origin, the walker reads these alone.
	for ty, want := range map[reflect.Type]string{reflect.TypeFor[event.Event](): "Error By JobSession", reflect.TypeFor[event.Origin](): "Title"} {
		var got []string
		for i := range ty.NumField() {
			if f := ty.Field(i); f.Tag.Get("names") != "" {
				got = append(got, f.Name)
			}
		}
		if strings.Join(got, " ") != want {
			t.Errorf("%s: %v are tagged, want %s", ty, got, want)
		}
	}
}

// eventFields are the fields an event of an on or an automation may have, by their
// JSON names. id and idempotency_key are made of ids the fields beside them hold, and
// owner and for are the record's one owner.
var eventFields = strings.Fields("id seq kind time by on automation job_session state error idempotency_key request_hash owner for")

// The events really recorded hold no other field, so none can name a thing unasked.
func (x *autoEnv) holdsNoOther(t *testing.T) {
	t.Helper()
	recs, err := x.store.After(0, store.Filter{}, 100000)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range recs {
		if !strings.HasPrefix(string(r.Kind), "on.") && !strings.HasPrefix(string(r.Kind), "automation.") {
			continue
		}
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(r.Data, &fields); err != nil {
			t.Fatal(err)
		}
		for name, v := range fields {
			if string(v) != `""` && !slices.Contains(eventFields, name) {
				t.Errorf("a %s holds %s, which nothing asks for", r.Kind, name)
			}
		}
	}
}

// stream is every event so far as bearer is sent it, by the seq it is sent with.
func (x *autoEnv) stream(t *testing.T, bearer string) (evs []event.Event, seqs []string) {
	t.Helper()
	if _, _, err := x.store.Append(event.Event{ID: queue.NewID("evt_"), Kind: "x.test.end", Session: "s_end", Time: x.at}); err != nil {
		t.Fatal(err)
	}
	// Up to the newest marker, whichever others are before it.
	n := len(kindEvents(t, x.env, "x.test.end"))
	raw := streamUntilN(t, x.env, bearer, "x.test.end", n)
	for _, m := range strings.Split(raw, "\n\n") {
		id, rest, _ := strings.Cut(strings.TrimPrefix(m, "\n"), "\n")
		_, data, ok := strings.Cut(rest, "data: ")
		var e event.Event
		if !ok || json.Unmarshal([]byte(data), &e) != nil {
			continue
		}
		evs, seqs = append(evs, e), append(seqs, id)
	}
	return evs, seqs
}

func ofKind(evs []event.Event, kind event.Kind) (out []event.Event) {
	for _, e := range evs {
		if e.Kind == kind {
			out = append(out, e)
		}
	}
	return out
}

// adder is a turn whose agent's key may add an automation, as one with the Copy
// lines may not.
func (x *autoEnv) adder(t *testing.T) Started {
	t.Helper()
	saveAgent(t, x.env, "POST", "/api/v0/agents", `{"name":"Adder","harness":"claude","access":"subscription","mode":"direct"}`)
	return x.session(t, "Adder")
}

// byKinds are the kinds of events of ons and automations that say who did it.
var byKinds = []event.Kind{event.OnRegistered, event.AutomationAdded, event.AutomationRunEnded, event.AutomationRemoved}

// Who added, stopped and removed an automation, and made its on, is left out,
// whole, for a reader who may not read it, and the event is sent all the same,
// under the seq it has: a person's key to an agent with the Copy lines, and a turn
// of a session one may not read. The record keeps it.
func TestWhoDidItIsLeftOutAndTheEventStays(t *testing.T) {
	t.Parallel()
	x := newAutoEnv(t)
	w := x.adder(t)
	lines, _ := json.Marshal(policy.Spec{Forbid: policy.CopyLines()})
	copyKey := madeWith(t, x, string(lines))
	private := madeWith(t, x, `{"forbid":[{"action":"read","on":"Session::`+w.Session+`"}]}`)
	for _, c := range []struct{ name, maker, reader, hides string }{
		{"a person, to an agent with the Copy lines", token, copyKey, "key_"},
		{"a turn, to one that may not read its session", "tok_" + w.Turn, private, w.Session},
	} {
		name := "a" + strings.ToLower(queue.NewID(""))[:8]
		_, seqs := x.stream(t, token)
		from := len(seqs)
		x.added(t, c.maker, startedBy(strings.Replace(gapScan, "gap_scan", name, 1), hourly+"\n  call: {}"), nil)
		x.loop(t)
		run := x.run(t, c.maker, name, `{}`)
		for _, call := range [][2]string{{"POST", "/api/v0/automations/runs/" + run + "/stop"}, {"DELETE", "/api/v0/automations/" + name}} {
			if code, raw := with(t, x.env, c.maker, call[0], call[1], ""); code >= 300 {
				t.Fatalf("%s: %v: %d %s", c.name, call, code, raw)
			}
		}
		x.loop(t)
		all, allSeqs := x.stream(t, token)
		sent, sentSeqs := x.stream(t, c.reader)
		all, allSeqs = all[from:], allSeqs[from:]
		for _, kind := range byKinds {
			whole, got := ofKind(all, kind), ofKind(sent, kind)
			got = got[max(0, len(got)-len(whole)):]
			if len(whole) == 0 || len(got) != len(whole) {
				t.Errorf("%s: %d of %d %s are sent", c.name, len(got), len(whole), kind)
				continue
			}
			for i := range whole {
				if whole[i].By == nil {
					t.Errorf("%s: the root is not told who: %+v", c.name, whole[i])
				}
				if b, _ := json.Marshal(got[i]); got[i].By != nil || got[i].ID != whole[i].ID || kind != event.AutomationRunEnded && c.hides == w.Session && strings.Contains(string(b), c.hides) {
					t.Errorf("%s: %s is sent as %s", c.name, kind, b)
				}
			}
		}
		for i, e := range all {
			if j := slices.IndexFunc(sent, func(s event.Event) bool { return s.ID == e.ID }); j >= 0 && sentSeqs[j] != allSeqs[i] {
				t.Errorf("%s: %s is sent as %s, and is %s", c.name, e.ID, sentSeqs[j], allSeqs[i])
			}
		}
	}
	x.holdsNoOther(t)
}

// An on made by a turn of a session the reader may not read is listed, and not by
// whom; the ons of a key with listOns alone, and the maker's session there, stay.
func TestAnOnDoesNotSayWhoMadeIt(t *testing.T) {
	t.Parallel()
	x := newAutoEnv(t)
	w := x.adder(t)
	x.added(t, "tok_"+w.Turn, startedBy(gapScan, hourly), nil)
	list := func(bearer string) string {
		code, raw := with(t, x.env, bearer, "GET", "/api/v0/ons", "")
		if code != http.StatusOK || !strings.Contains(raw, `"automation":"gap_scan"`) || !strings.Contains(raw, `"key":"key_`) {
			t.Fatalf("%d %s", code, raw)
		}
		return raw
	}
	private := madeWith(t, x, `{"forbid":[{"action":"read","on":"Session::`+w.Session+`"}]}`)
	if got := list(private); strings.Contains(got, w.Session) || strings.Contains(got, w.Turn) || strings.Contains(got, `"by"`) {
		t.Errorf("it names its maker: %s", got)
	}
	for _, lines := range []string{`{}`, `{"allow":[{"action":"listOns"},{"action":"getAutomation"}]}`} {
		if got := list(madeWith(t, x, lines)); !strings.Contains(got, w.Session) || !strings.Contains(got, w.Turn) {
			t.Errorf("with %s: %s", lines, got)
		}
	}
}

// The start of a run says the runs it is below, however far up, to who may read
// each of them; and an older one is asked alike.
func TestARunBelowOneThatMayNotBeRead(t *testing.T) {
	t.Parallel()
	x := newAutoEnv(t)
	x.add(t, strings.Replace(gapScan, "gap_scan", "low", 1))
	x.add(t, runsAnother("mid", "low"))
	x.add(t, strings.Replace(runsAnother("top", "mid"), "{inputs: {repo: x/y}}", "{}", 1))
	up := x.run(t, token, "top", `{}`)
	x.loop(t)
	low := x.nRuns(t, "low", 1)[0].ID
	starts := func(bearer string) (out []string) {
		evs, _ := x.stream(t, bearer)
		for _, e := range ofKind(evs, event.AutomationRunStarted) {
			out = append(out, e.Automation.Name)
		}
		return out
	}
	if got := starts(token); !slices.Equal(got, []string{"top", "mid", "low"}) {
		t.Fatalf("%v", got)
	}
	// It may read every definition, and the runs of the other two.
	blind := madeWith(t, x, `{"forbid":[{"action":"getRun","on":"Automation::top"}]}`)
	if got := starts(blind); len(got) != 0 {
		t.Errorf("sent the starts of %v, below a run of top", got)
	}
	code, raw := with(t, x.env, blind, "GET", "/api/v0/automations/runs/"+low, "")
	if code != http.StatusOK || strings.Contains(raw, up) || !strings.Contains(raw, `"via"`) || !strings.Contains(raw, `"caller"`) {
		t.Errorf("the lowest run: %d %s", code, raw)
	}
	x.holdsNoOther(t)
}

// facts is the one automation of name as bearer's list has it.
func (x *autoEnv) facts(t *testing.T, bearer, name string) AutomationFacts {
	t.Helper()
	code, raw := with(t, x.env, bearer, "GET", "/api/v0/automations", "")
	var l AutomationList
	if code != http.StatusOK || json.Unmarshal([]byte(raw), &l) != nil {
		t.Fatalf("%d %s", code, raw)
	}
	i := slices.IndexFunc(l.Automations, func(f AutomationFacts) bool { return f.Name == name })
	if i < 0 {
		t.Fatalf("no %s in %s", name, raw)
	}
	return l.Automations[i]
}

// The list holds what a page of automations shows: the last run, the next due time
// and the last skip, each as the caller may read it; and says when it may not read
// the runs, which is not the same as none.
func TestTheListOfAutomationsHoldsAPage(t *testing.T) {
	t.Parallel()
	x := newAutoEnv(t)
	file := startedBy(gapScan, hourly+"\n  call: {}")
	x.added(t, token, file, nil)
	noRuns := madeWith(t, x, `{"forbid":[{"action":"getRun","on":"Automation::gap_scan"}]}`)
	noOns := madeWith(t, x, `{"forbid":[{"action":"listOns"}]}`)
	due := x.list(t)[0].Due
	if f := x.facts(t, token, "gap_scan"); f.LastRun != nil || f.RunsHidden || f.Skipped != nil || f.Due == nil || !f.Due.Equal(*due) {
		t.Errorf("before it ran: %+v", f)
	}
	hidden := x.facts(t, noRuns, "gap_scan")
	if hidden.LastRun != nil || !hidden.RunsHidden || hidden.Due == nil {
		t.Errorf("to one that may not read its runs, none there: %+v", hidden)
	}

	x.goes(t, time.Hour)
	first := x.nRuns(t, "gap_scan", 1)[0]
	x.goes(t, time.Hour) // skipped: the first has not ended
	f := x.facts(t, token, "gap_scan")
	if f.LastRun == nil || f.LastRun.ID != first.ID || f.LastRun.State != "working" || f.LastRun.Trigger != "schedule" || f.LastRun.Ended != nil ||
		f.Skipped == nil || f.Skipped.Reason != "overlap" || f.Due == nil || !f.Due.After(*due) {
		t.Errorf("at work: %+v, %+v", f, f.LastRun)
	}
	x.ends(t, first.ID, "scan", "", "the model said no")
	called := x.run(t, token, "gap_scan", `{}`)
	x.ends(t, called, "scan", "", "no again")
	f = x.facts(t, token, "gap_scan")
	if r := f.LastRun; r == nil || r.ID != called || r.State != "failed" || r.FailedStep != "scan" || r.Ended == nil || r.Trigger != "call" || r.Started.IsZero() {
		t.Errorf("ended: %+v", f.LastRun)
	}
	if f := x.facts(t, noRuns, "gap_scan"); f.LastRun != nil || !f.RunsHidden {
		t.Errorf("to one that may not read its runs: %+v", f)
	}
	// The answer for one says the same of what starts it.
	for bearer, hides := range map[string]bool{token: false, noOns: true} {
		_, raw := with(t, x.env, bearer, "GET", "/api/v0/automations/gap_scan", "")
		var one AutomationView
		if f := x.facts(t, bearer, "gap_scan"); json.Unmarshal([]byte(raw), &one) != nil || !reflect.DeepEqual(one.OwnStarts, f.OwnStarts) || (one.Due == nil) != hides || (one.Skipped == nil) != hides || one.Ended != nil {
			t.Errorf("one (hidden %v): %s, the list %+v", hides, raw, f)
		}
	}
	if f := x.facts(t, noOns, "gap_scan"); f.Due != nil || f.Skipped != nil || f.LastRun == nil {
		t.Errorf("to one that may not read its ons: %+v", f)
	}

	runs := func(bearer, query string) RunList {
		code, raw := with(t, x.env, bearer, "GET", "/api/v0/automations/runs"+query, "")
		var l RunList
		if code != http.StatusOK || json.Unmarshal([]byte(raw), &l) != nil {
			t.Fatalf("%d %s", code, raw)
		}
		return l
	}
	if l := runs(token, "?automation=gap_scan"); len(l.Runs) != 2 || l.Runs[0].Trigger != "call" || l.Runs[1].Trigger != "schedule" || l.RunsHidden || l.NextBefore != nil {
		t.Errorf("its runs: %+v", l)
	}
	one := runs(token, "?limit=1")
	if len(one.Runs) != 1 || one.Runs[0].ID != called || one.NextBefore == nil {
		t.Errorf("a page: %+v", one)
	}
	if l := runs(noRuns, "?automation=gap_scan"); len(l.Runs) != 0 || !l.RunsHidden {
		t.Errorf("its runs, to one that may not read them: %+v", l)
	}
	if l := runs(noRuns, ""); len(l.Runs) != 0 || l.RunsHidden {
		t.Errorf("every run, to that one: %+v", l)
	}
	// One that is not there is told alike, and one that may read says there are none.
	if l := runs(token, "?automation=nobody"); len(l.Runs) != 0 || l.RunsHidden {
		t.Errorf("no such automation: %+v", l)
	}
	other := madeWith(t, x, `{"forbid":[{"action":"getRun","on":"Automation::nobody"}]}`)
	if l := runs(other, "?automation=nobody"); !l.RunsHidden {
		t.Errorf("no such automation, to one that may not read its runs: %+v", l)
	}

	// Added again under its name, it has not run.
	if code, raw := with(t, x.env, token, "DELETE", "/api/v0/automations/gap_scan", ""); code != http.StatusNoContent {
		t.Fatal(raw)
	}
	x.added(t, token, file, nil)
	if f := x.facts(t, token, "gap_scan"); f.LastRun != nil || f.RunsHidden {
		t.Errorf("added again: %+v", f)
	}
}

// The last skip of an automation names the turn that started nothing only to who
// may read the ons of its session.
func TestTheLastSkipNamesNoUnreadTurn(t *testing.T) {
	t.Parallel()
	x := newAutoEnv(t)
	x.added(t, token, follows("look", "Scout", "{agent: Writer}"), nil)
	one, two := x.session(t, "Writer"), x.session(t, "Writer")
	for _, s := range []Started{one, two} {
		x.finish(t, turnJob(t, x.env, s.Turn), "hi", "")
		x.loop(t)
	}
	skip := x.facts(t, token, "look").Skipped
	if skip == nil || skip.Turn != two.Turn || skip.Reason != "overlap" {
		t.Fatalf("%+v", skip)
	}
	blind := madeWith(t, x, `{"forbid":[{"action":"read","on":"Session::`+two.Session+`"}]}`)
	if got := x.facts(t, blind, "look").Skipped; got == nil || got.Turn != "" || got.Reason != "overlap" {
		t.Errorf("to one that may not read it: %+v", got)
	}
}

// A turn a step asked for says its automation's title, waiting, in the list and
// alone, and so does the turn that hears a run's result; to who may read the
// automation, and of the file its run started with. The record holds none.
func TestATurnsOriginSaysTheTitle(t *testing.T) {
	t.Parallel()
	x := newAutoEnv(t)
	w := x.session(t, "Writer")
	x.finish(t, turnJob(t, x.env, w.Turn), "ready", "")
	x.loop(t)
	x.added(t, token, strings.Replace(gapScan, "steps:", "report_to: "+w.Session+"\nsteps:", 1), nil)
	x.delivers()
	run := x.run(t, token, "gap_scan", `{}`)
	step := x.theTurn(t, run, "scan")
	x.ends(t, run, "scan", "", "the model said no")
	x.loop(t)
	heard := x.results(t, run)
	if len(heard) != 1 {
		t.Fatalf("%d heard it", len(heard))
	}
	if code, raw := with(t, x.env, token, "DELETE", "/api/v0/automations/gap_scan", ""); code != http.StatusNoContent {
		t.Fatal(raw)
	}
	x.added(t, token, strings.Replace(gapScan, "title: ", "title: Another ", 1), nil)
	blind := madeWith(t, x, `{"forbid":[{"action":"getAutomation","on":"Automation::gap_scan"}]}`)
	var title string
	for _, l := range strings.Split(gapScan, "\n") {
		if s, ok := strings.CutPrefix(l, "title: "); ok {
			title = s
		}
	}
	// The session a step opened has that title too, in the list and alone.
	for bearer, want := range map[string]string{token: title, blind: ""} {
		var alone OneSession
		var all Snapshot
		_, raw := with(t, x.env, bearer, "GET", "/api/v0/sessions/"+step.Session, "")
		_, list := with(t, x.env, bearer, "GET", "/api/v0/sessions", "")
		if json.Unmarshal([]byte(raw), &alone) != nil || json.Unmarshal([]byte(list), &all) != nil {
			t.Fatalf("%s\n%s", raw, list)
		}
		i := slices.IndexFunc(all.Sessions, func(s Session) bool { return s.ID == step.Session })
		if i < 0 {
			t.Fatal("the step's session is not listed")
		}
		for _, o := range []*event.Origin{alone.Session.Origin, all.Sessions[i].Origin} {
			if o == nil || o.Title != want || o.Run != run {
				t.Errorf("the session, want %q: %+v", want, o)
			}
		}
	}
	for _, turn := range []string{step.Turn, heard[0].Turn} {
		for bearer, want := range map[string]string{token: title, blind: ""} {
			var alone OneTurn
			var all TurnList
			_, raw := with(t, x.env, bearer, "GET", "/api/v0/turns/"+turn, "")
			_, list := with(t, x.env, bearer, "GET", "/api/v0/turns", "")
			if json.Unmarshal([]byte(raw), &alone) != nil || json.Unmarshal([]byte(list), &all) != nil {
				t.Fatalf("%s\n%s", raw, list)
			}
			i := slices.IndexFunc(all.Turns, func(v Turn) bool { return v.ID == turn })
			if i < 0 {
				t.Fatalf("%s is not listed", turn)
			}
			for _, o := range []*event.Origin{alone.Turn.Origin, all.Turns[i].Origin} {
				if o == nil || o.Title != want || o.Automation != "gap_scan" || o.Run != run {
					t.Errorf("want %q: %+v", want, o)
				}
			}
		}
	}
	recs, err := x.store.After(0, store.Filter{}, 100000)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range recs {
		var e event.Event
		if json.Unmarshal(r.Data, &e) == nil && e.Origin != nil && e.Origin.Title != "" {
			t.Errorf("%s holds a title", r.Kind)
		}
	}
}

// Every id AgentBus makes begins as idKinds says, or is of a thing whose reader is
// asked in no text: then it is here, with why.
func TestEveryIDsBeginningIsKnown(t *testing.T) {
	t.Parallel()
	other := map[string]string{
		"on_": "no text names an on", "evt_": "no text names an event", "job_": "no text names a job: it is told by its turn",
		"cpa_": "a checkpoint's work, on the runner", "lc_": "a call under way on a runner", "lgn_": "a machine's request to join",
		"run_": "a runner's sign-in, which is answered nowhere", "m_": "a message, of the turn it asks for",
	}
	made := regexp.MustCompile(`(?:NewID\(|return |AgentID\()"([a-z]*_?)"`)
	found := map[string]bool{}
	for _, dir := range []string{"../queue/*.go", "../jobs/*.go", "../agents/*.go", "*.go"} {
		files, err := filepath.Glob(dir)
		if err != nil || len(files) == 0 {
			t.Fatal(dir, err)
		}
		for _, f := range files {
			if strings.HasSuffix(f, "_test.go") {
				continue
			}
			src, err := os.ReadFile(f)
			if err != nil {
				t.Fatal(err)
			}
			for _, m := range made.FindAllStringSubmatch(string(src), -1) {
				if strings.HasPrefix(m[0], "NewID") || strings.HasSuffix(m[1], "_") {
					found[m[1]] = true
				}
			}
		}
	}
	for id := range found {
		if (idKinds[id] == "") == (other[id] == "") {
			t.Errorf("ids that begin %q are of a kind of idKinds, or here with why not: one of the two", id)
		}
	}
	for id := range idKinds {
		if !found[id] {
			t.Errorf("no id begins %q", id)
		}
	}
}

// A text tells the ids a reader may read, and has words for the others; what is no
// id stays.
func TestATextTellsOnlyReadableIDs(t *testing.T) {
	t.Parallel()
	x := newAutoEnv(t)
	x.add(t, gapScan)
	run := x.run(t, token, "gap_scan", `{}`)
	turn := x.theTurn(t, run, "scan")
	key, agent := x.keyID(t), string(agentIDOf(t, x.env, "Scout"))
	var auto AutomationView
	if _, raw := with(t, x.env, token, "GET", "/api/v0/automations/gap_scan", ""); json.Unmarshal([]byte(raw), &auto) != nil {
		t.Fatal(raw)
	}
	digest, on, none := strings.Repeat("ab", 32), queue.NewID("on_"), queue.NewID("key_")
	tell := func(action, object, text string) string {
		spec := policy.Spec{Forbid: []policy.Rule{{Action: action, On: object}}}
		root := policy.Root()
		c := &caller{limits: noLimits{}}
		c.Chain = []policy.Link{{Key: "root", Spec: &root}, {Key: "k", Spec: &spec}}
		return x.api.seenBy(c).tell(text, "getTurn")
	}
	for _, c := range []struct{ action, on, id, words string }{
		{"getKey", "Key::test", key, "a key you may not read"},
		{"getTurn", "Session::" + turn.Session, turn.Turn, "a turn you may not read"},
		{"getTurn", "Session::" + turn.Session, turn.Session, "a session you may not read"},
		{"getRun", "Automation::gap_scan", run, "a run you may not read"},
		{"getAutomation", "Automation::gap_scan", auto.ID, "an automation you may not read"},
		{"getAgent", "Agent::Scout", agent, "an agent you may not read"},
		{"getWorkspace", "", "ws_0123456789abcdef", "a workspace you may not read"},
	} {
		for _, form := range []string{"%", "x: % forbids it", `"%", %.`, "GET /api/v0/x/%/y"} {
			text := strings.ReplaceAll(form, "%", c.id)
			if got, want := tell(c.action, c.on, text), strings.ReplaceAll(form, "%", c.words); got != want {
				t.Errorf("without %s: %q, want %q", c.action, got, want)
			}
			if got := tell("removeOn", "", text); got != text {
				t.Errorf("to one that may read it: %q, want %q", got, text)
			}
		}
	}
	same := "HTTP 403 at 2026-12-27: " + digest + " " + on + " Scout"
	if got := tell("read", "", same); got != same {
		t.Errorf("%q", got)
	}
	if got := tell("removeOn", "", none); got != "a key you may not read" {
		t.Errorf("a key that is not there: %q", got)
	}
}

// A refusal of a key above an automation's, kept as why a start was skipped, a step
// failed and a run ended, names that key to who may read it, and has words for it to
// who may not, wherever it is read: the list, the run, the runs, the ons, a key's
// ons and the stream. Nothing else of it changes.
func TestAKeptRefusalNamesAKeyToItsReaders(t *testing.T) {
	t.Parallel()
	x := newAutoEnv(t)
	to := x.session(t, "Writer")
	parent := makeKeyAs(t, x.env, token, "my own laptop")
	file := strings.Replace(startedBy(gapScan, hourly+"\n  call: {}"), "steps:", "report_to: "+to.Session+"\nsteps:", 1)
	x.added(t, parent.Key, file, nil)
	blind := madeWith(t, x, `{"forbid":[{"action":"getKey","on":"Key::my own laptop"}]}`)
	reader := madeWith(t, x, `{"forbid":[{"action":"removeOn"}]}`) // narrowed, and it may read the key
	narrow := func(version, agents string) {
		if code, raw := with(t, x.env, token, "PATCH", "/api/v0/keys/"+parent.ID, `{"version":`+version+`,"policy":{"forbid":[`+agents+`]}}`); code != http.StatusOK {
			t.Fatalf("narrow: %d %s", code, raw)
		}
	}
	const scout, writer = `{"action":"startTurn","on":"Agent::Scout"}`, `{"action":"startTurn","on":"Agent::Writer"}`
	get := func(bearer, path string) string {
		code, raw := with(t, x.env, bearer, "GET", path, "")
		if code != http.StatusOK {
			t.Fatalf("%s: %d %s", path, code, raw)
		}
		return raw
	}
	const words = "a key you may not read forbids it"
	// Each answer is compared whole: the reader's, with words for the id and its own by.
	asked := func(paths ...string) {
		t.Helper()
		for _, path := range paths {
			whole, told := get(token, path), get(blind, path)
			if !strings.Contains(whole, parent.ID+" forbids it") || strings.Contains(whole, "may not read") {
				t.Errorf("%s, to who may read the key: %s", path, whole)
			}
			if got := get(reader, path); got != whole {
				t.Errorf("%s, to a narrowed key that may read it: %s", path, got)
			}
			if want := strings.ReplaceAll(whole, parent.ID+" forbids it", words); told != want {
				t.Errorf("%s, to who may not:\n%s\nwant\n%s", path, told, want)
			}
			if !strings.Contains(told, words) || strings.Contains(told, parent.ID) || strings.Contains(told, "my own laptop") {
				t.Errorf("%s names the key: %s", path, told)
			}
		}
	}
	// A run started before the key was narrowed fails at its step.
	run := x.run(t, parent.Key, "gap_scan", `{}`)
	x.ends(t, run, "scan", "", "the model said no")
	narrow("1", scout)
	x.goes(t, time.Hour)
	rs := x.runsOf(t, "gap_scan")
	late := rs[len(rs)-1]
	if late.State != "failed" || late.Trigger != "schedule" || !strings.Contains(late.Error, "This run may not startTurn: "+parent.ID+" forbids it") {
		t.Fatalf("%+v", late)
	}
	asked("/api/v0/automations", "/api/v0/automations/runs/"+late.ID, "/api/v0/automations/runs", "/api/v0/automations/runs?automation=gap_scan")
	if v := x.view(t, late.ID); v.Steps[0].Error == "" || strings.Contains(v.Error+v.Steps[0].Error, "laptop") {
		t.Errorf("the step: %+v", v.Steps[0])
	}
	// One due after that starts nothing.
	narrow("2", scout+","+writer)
	x.goes(t, time.Hour)
	if s := x.list(t)[0].Skipped; s == nil || s.Reason != "refused" || !strings.Contains(s.Error, parent.ID) {
		t.Fatalf("%+v", s)
	}
	var top string
	for _, k := range func() []KeyView { l, _ := listKeysAs(t, x.env, token); return l.Keys }() {
		if k.Name == "test" {
			top = k.ID
		}
	}
	asked("/api/v0/automations", "/api/v0/ons")
	// Beside the ons are the keys below it, which their own reads show.
	var made KeyMade
	if raw := get(blind, "/api/v0/keys/"+top+"/made"); json.Unmarshal([]byte(raw), &made) != nil || len(made.Ends.Ons) != 1 || !strings.Contains(made.Ends.Ons[0].Skipped.Error, words) {
		t.Errorf("a key's ons: %s", raw)
	}

	whole, seqs := x.stream(t, token)
	told, toldSeqs := x.stream(t, blind)
	same, _ := x.stream(t, reader)
	n := map[event.Kind]int{}
	for i, e := range whole {
		if !strings.Contains(e.Error, parent.ID) {
			continue
		}
		j := slices.IndexFunc(told, func(o event.Event) bool { return o.ID == e.ID })
		if j < 0 {
			t.Errorf("%s is not sent", e.Kind)
			continue
		}
		if !slices.ContainsFunc(same, func(o event.Event) bool { return o.ID == e.ID && o.Error == e.Error }) {
			t.Errorf("%s does not name the key to a narrowed key that may read it", e.Kind)
		}
		want := e
		want.Error, want.By = strings.ReplaceAll(e.Error, parent.ID, "a key you may not read"), told[j].By
		if !reflect.DeepEqual(told[j], want) || toldSeqs[j] != seqs[i] {
			t.Errorf("sent as\n%+v, want\n%+v", told[j], want)
		}
		n[e.Kind]++
	}
	for _, k := range []event.Kind{event.OnSkipped, event.AutomationStepEnded, event.AutomationRunEnded} {
		if n[k] == 0 {
			t.Errorf("no %s names the key: %v", k, n)
		}
	}
}

// What is kept of a refusal calls a run and a due timer by what they are, and names
// no key, agent or session in words.
func TestAKeptRefusalNamesNobodyInWords(t *testing.T) {
	t.Parallel()
	x := newAutoEnv(t)
	own := makeKeyAs(t, x.env, token, "my own laptop")
	x.made(t, own.Key, `{"every":"1h","key":"my own laptop","turn":{"agent":"Scout","prompt":"hi"}}`)
	x.add(t, strings.Replace(gapScan, "    uses: ask_agent", "    keep_session: true\n    uses: ask_agent", 1))
	first := x.run(t, own.Key, "gap_scan", `{}`)
	kept := x.theTurn(t, first, "scan").Session
	x.ends(t, first, "scan", "", "the model said no")
	if code, raw := with(t, x.env, token, "PATCH", "/api/v0/keys/"+own.ID, `{"version":1,"policy":{"forbid":[{"action":"startTurn","on":"Agent::Scout"}]}}`); code != http.StatusOK {
		t.Fatal(raw)
	}
	run := x.view(t, x.run(t, own.Key, "gap_scan", `{}`))
	x.goes(t, time.Hour)
	var skip string
	for _, on := range x.list(t) {
		if on.Skipped != nil {
			skip = on.Skipped.Error
		}
	}
	if !strings.Contains(run.Error, "in the session that keep_session goes on in: ") || !strings.Contains(run.Error, "This run may not startTurn: "+own.ID) || !strings.HasPrefix(skip, "This timer may not startTurn: "+own.ID) {
		t.Errorf("%q, %q", run.Error, skip)
	}
	for _, text := range []string{run.Error, skip} {
		if strings.Contains(text, "laptop") || strings.Contains(text, kept) || strings.Contains(text, "Scout") {
			t.Errorf("%q names somebody", text)
		}
	}
	for why, want := range map[string]string{
		"the key " + own.ID + " (a (b) c) has ended, so the result was not delivered": own.ID + " has ended, so the result was not delivered",
		"the key " + own.ID + " has ended":                                            "the key " + own.ID + " has ended",
	} {
		if got := queue.KeyEndedByID(why); got != want {
			t.Errorf("%q, want %q", got, want)
		}
	}
}

// Every route that answers with a view of an on, an automation or a run writes it
// where its reader is asked (writeShown), here driven one by one: writeJSON refuses
// such an answer. A new one fails here until it is driven too.
func TestEveryViewIsAskedOfItsReader(t *testing.T) {
	t.Parallel()
	x := newAutoEnv(t)
	to := x.session(t, "Writer")
	x.added(t, token, startedBy(gapScan, hourly+"\n  call: {}"), nil)
	run := x.run(t, token, "gap_scan", `{}`)
	file, _ := json.Marshal(NewAutomation{File: strings.Replace(gapScan, "gap_scan", "another", 1)})
	calls := map[string][][3]string{
		"addAutomation":   {{"POST", "/api/v0/automations", string(file)}},
		"listAutomations": {{"GET", "/api/v0/automations", ""}},
		"getAutomation":   {{"GET", "/api/v0/automations/gap_scan", ""}},
		"listRuns":        {{"GET", "/api/v0/automations/runs", ""}},
		"getRun":          {{"GET", "/api/v0/automations/runs/" + run, ""}},
		"listOns":         {{"GET", "/api/v0/ons", ""}},
		"getKeyMade":      {{"GET", "/api/v0/keys/" + x.keyID(t) + "/made", ""}},
		"registerOn": {{"POST", "/api/v0/ons", `{"event":"turn.completed","filter":{"session":"` + to.Session + `"},"session":"` + x.session(t, "Writer").Session + `"}`},
			{"POST", "/api/v0/ons", `{"every":"1h","key":"test","turn":{"agent":"Scout","prompt":"hi"}}`}},
	}
	for _, rt := range routes {
		for _, re := range rt.replies {
			if re.body == nil || !holdsView(reflect.TypeOf(re.body)) {
				continue
			}
			if len(calls[rt.op]) == 0 {
				t.Errorf("%s %s (%s) answers with a view, and is not driven here", rt.method, rt.path, rt.op)
			}
			for _, c := range calls[rt.op] {
				if code, raw := with(t, x.env, token, c[0], c[1], c[2]); code != re.status && code != 200 && code != 201 {
					t.Errorf("%s: %d %s", rt.op, code, raw)
				}
			}
			delete(calls, rt.op)
		}
	}
	if len(calls) != 0 {
		t.Errorf("no route answers with a view: %v", calls)
	}

	// Such an answer with one more field, tagged: gone for who may not read what it
	// names, whichever view holds it.
	private := &caller{limits: noLimits{}}
	root, spec := policy.Root(), policy.Spec{Forbid: []policy.Rule{{Action: "read", On: "Session::" + to.Session}}}
	private.Chain = []policy.Link{{Key: "root", Spec: &root}, {Key: "k", Spec: &spec}}
	all := &caller{limits: noLimits{}}
	all.Chain = private.Chain[:1]
	type more struct {
		Related string `json:"related,omitempty" names:"session,leave"`
	}
	for name, v := range map[string]func() any{
		"an automation": func() any {
			return &struct {
				AutomationView
				more
			}{more: more{to.Session}}
		},
		"the automations": func() any {
			return &struct {
				AutomationList
				Of []more
			}{Of: []more{{to.Session}}}
		},
		"a run": func() any {
			return &struct {
				RunView
				more
			}{more: more{to.Session}}
		},
		"the runs": func() any {
			return &struct {
				RunList
				*more
			}{more: &more{to.Session}}
		},
		"an on": func() any {
			return &struct {
				OnView
				more
			}{more: more{to.Session}}
		},
	} {
		w := httptest.NewRecorder()
		writeJSON(w, http.StatusOK, v())
		if w.Code != http.StatusInternalServerError || strings.Contains(w.Body.String(), to.Session) {
			t.Errorf("%s is sent unasked: %d %s", name, w.Code, w.Body)
		}
		for c, sees := range map[*caller]bool{private: false, all: true} {
			w := httptest.NewRecorder()
			x.api.writeShown(w, c, http.StatusOK, v(), "getTurn")
			if w.Code != http.StatusOK || strings.Contains(w.Body.String(), to.Session) != sees {
				t.Errorf("%s (sees %v): %d %s", name, sees, w.Code, w.Body)
			}
		}
	}
}

// What starts an automation by itself and has ended says so, and why, in the list
// and in the answer for one, to whoever may read it, its ons or not; what lives, and
// an automation that only a call starts, say nothing.
func TestAnEndedStartSaysSo(t *testing.T) {
	t.Parallel()
	x := newAutoEnv(t)
	noOns := madeWith(t, x, `{"forbid":[{"action":"listOns"}]}`)
	named := func(name, when string) string { return strings.Replace(startedBy(gapScan, when), "gap_scan", name, 1) }
	const both = hourly + "\n  event: {event: turn.completed, filter: {agent: Writer}}"
	want := func(name string, ends ...string) {
		t.Helper()
		for _, bearer := range []string{token, noOns} {
			var one AutomationView
			_, raw := with(t, x.env, bearer, "GET", "/api/v0/automations/"+name, "")
			if json.Unmarshal([]byte(raw), &one) != nil {
				t.Fatal(raw)
			}
			for _, of := range []OwnStarts{one.OwnStarts, x.facts(t, bearer, name).OwnStarts} {
				var got []string
				for _, e := range of.Ended {
					if e.Ended == nil || e.Ended.IsZero() {
						t.Errorf("%s: %+v says no time", name, e)
					}
					got = append(got, e.Start+" "+e.Reason)
				}
				if !slices.Equal(got, ends) {
					t.Errorf("%s: %v, want %v", name, got, ends)
				}
				if of.Due != nil && slices.ContainsFunc(ends, func(e string) bool { return strings.HasPrefix(e, "schedule") }) {
					t.Errorf("%s is due and ended", name)
				}
			}
		}
	}
	maker := makeKeyAs(t, x.env, token, "maker")
	x.add(t, gapScan)
	x.added(t, token, named("lives", both), nil)
	x.added(t, maker.Key, named("keyless", both), nil)
	x.added(t, token, named("withdrawn", both), nil)
	want("gap_scan")
	want("lives")
	want("keyless")
	for _, on := range x.list(t) {
		if on.Automation == "withdrawn" && on.Every == "" {
			if code, raw := with(t, x.env, token, "DELETE", "/api/v0/ons/"+on.ID, ""); code >= 300 {
				t.Fatalf("%d %s", code, raw)
			}
		}
	}
	if code, raw := with(t, x.env, token, "DELETE", "/api/v0/keys/"+maker.ID, ""); code != http.StatusNoContent {
		t.Fatalf("%d %s", code, raw)
	}
	want("keyless", "schedule key_ended", "event key_ended")
	want("withdrawn", "event withdrawn")
	want("lives")
	x.loop(t)
	x.restart(t, nil)
	want("keyless", "schedule key_ended", "event key_ended")

	// One a step's turn added goes with a stop of that run.
	saveAgent(t, x.env, "POST", "/api/v0/agents", `{"name":"Adder","harness":"claude","access":"subscription","mode":"direct"}`)
	x.add(t, strings.NewReplacer("gap_scan", "above", "Scout", "Adder").Replace(gapScan))
	run := x.run(t, token, "above", `{}`)
	x.added(t, "tok_"+x.theTurn(t, run, "scan").Turn, named("below", hourly), nil)
	want("below")
	x.stopRun(t, run)
	x.loop(t)
	want("below", "schedule run_stopped")
}
