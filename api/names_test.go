package api

import (
	"encoding/json"
	"net/http"
	"reflect"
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

// wordsOnly are the fields, by their JSON names, that hold no id and no name: words
// of a fixed list, times, text, and the values an automation works on.
var wordsOnly = strings.Fields(`kind event report reason every cron timezone trigger digest state error title summary
	package_file inputs with answer step_fields outputs result`)

// Every field of these types that can hold an id or a name says what it names, or
// is excused above. A new one fails here until it does.
func TestEveryNameSaysWhatItNames(t *testing.T) {
	t.Parallel()
	excused, seen := map[string]bool{}, map[reflect.Type]bool{}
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
			if inEvent && leave {
				t.Errorf("%s: only a field of the event itself can be left out of it (eventReader.serves)", at)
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
			case kind == "" && !slices.Contains(wordsOnly, jsonName(f)):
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
	// Of an event itself, and of a turn's origin, the walker reads these alone.
	for ty, want := range map[reflect.Type]string{reflect.TypeFor[event.Event](): "By JobSession", reflect.TypeFor[event.Origin](): "Title"} {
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
