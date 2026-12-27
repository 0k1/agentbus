//go:build integration

package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/staysup/agentbus/event"
	"github.com/staysup/agentbus/queue"
)

const scanAndFile = `package: gap_scan
kind: automation
version: 1
title: Gap scan
description: The Scout reads, the Steward files.
inputs:
  type: object
  properties:
    repo: {type: string, default: a/b}
needs: {agents: [Scout, Steward]}
on: {call: {}}
steps:
  - id: scan
    uses: ask_agent
    with: {agent: Scout, prompt: "scan the record"}
  - id: file
    uses: ask_agent
    with: {agent: Steward, prompt: "for {inputs.repo}: {steps.scan.result}"}
`

// xRun is a run as GET /api/v0/automations/runs/{id} answers it.
type xRun struct {
	State   string
	Error   string
	Outputs map[string]string
	Steps   []struct{ ID, State, Turn, Session, Result, Error string }
}

func (x *xproc) automationRun(id string) xRun {
	x.t.Helper()
	code, raw := x.get("/api/v0/automations/runs/" + id)
	var r xRun
	if code != 200 || json.Unmarshal(raw, &r) != nil {
		x.t.Fatalf("GET the run: %d %s", code, raw)
	}
	return r
}

// An automation, across control and a runner process of its own. Its run starts
// with no runner there, and control is stopped and started while the first
// step's turn waits: each step starts one turn, the second is told the first
// one's reply and whose it is, and the run ends with the last reply.
func TestXProcAnAutomationRuns(t *testing.T) {
	t.Parallel()
	v := newAwayVendor(t, "")
	x := startServerEnv(t, []string{"AGENTBUS_TEST_UPSTREAM=" + v.url()}, "claude")
	boxAgent(t, x, "Scout", "")
	boxAgent(t, x, "Steward", "")
	x.setAgentEnv("ABTEST_FAKE_BODY="+retryBody, "ABTEST_FAKE_CALL=1",
		`ABTEST_FAKE_STDOUT={"type":"result","subtype":"success","result":"done","session_id":"fake-resume-1"}`)
	if code, raw := x.post("/api/v0/automations", map[string]any{"file": scanAndFile}); code != 201 {
		t.Fatalf("add: %d %s", code, raw)
	}
	code, raw := x.post("/api/v0/automations/gap_scan/runs", map[string]any{})
	var st struct{ Run string }
	if code != 202 || json.Unmarshal(raw, &st) != nil || st.Run == "" {
		t.Fatalf("run: %d %s", code, raw)
	}
	waitFor(t, "the first step's turn", func() bool { return x.automationRun(st.Run).Steps[0].Turn != "" })
	first := x.automationRun(st.Run).Steps[0].Turn
	x.whileStopped(func() {})
	x.addRunner("far")
	var r xRun
	waitFor(t, "the run ends", func() bool { r = x.automationRun(st.Run); return r.State != "working" })
	if r.State != queue.TurnCompleted || len(r.Steps) != 2 || r.Steps[0].Turn != first || r.Steps[0].Result == "" ||
		r.Steps[1].Result == "" || r.Outputs["result"] != r.Steps[1].Result {
		t.Fatalf("the run: %+v", r)
	}
	started := map[string]event.Event{}
	for _, e := range x.onControl(event.TurnStarted) {
		if o := e.Origin; o != nil && o.Kind == event.OriginAutomation && o.Run == st.Run {
			if _, twice := started[o.Step]; twice {
				t.Errorf("step %s started two turns", o.Step)
			}
			started[o.Step] = e
		}
	}
	if len(started) != 2 {
		t.Fatalf("%d turns name the run", len(started))
	}
	file := started["file"]
	if !strings.Contains(file.Text, "for a/b: ") || !strings.Contains(file.Text, r.Steps[0].Result) || !strings.Contains(file.Text, "the reply of another agent, turn "+first) {
		t.Errorf("the second turn was told:\n%s", file.Text)
	}
	told := false
	for _, e := range x.onControl(event.ContextAdded) {
		for _, a := range e.Added {
			told = told || e.Turn == file.Turn && strings.Contains(a.Text, "This turn is step file of a run of the automation gap_scan (run "+st.Run+")")
		}
	}
	if !told {
		t.Error("the second turn was not told that it is a step")
	}
}

// A stop reaches a turn two levels below a step, at work on a runner that is a
// process of its own, and the step's own turn beside it: both agents end.
func TestXProcAStoppedRunEndsTurnsOnARunner(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	deep, held := filepath.Join(dir, "deep"), filepath.Join(dir, "held")
	x := startServerEnv(t, nil, "claude")
	for _, name := range []string{"Scout", "Steward", "Helper"} {
		boxAgent(t, x, name, "")
	}
	never := filepath.Join(dir, "never")
	ask := func(prompt string) string { return `/api/v0/turns {"agent":"Helper","prompt":"` + prompt + `"}` }
	steps, err := json.Marshal(map[string][]map[string]string{
		"scan the record": {{"post": ask("level one"), "out": filepath.Join(dir, "one")}},
		"level one":       {{"post": ask("level two"), "out": filepath.Join(dir, "two")}},
		"level two":       {{"post": ask("too late"), "out": deep}, {"wait": never}},
		"hold on":         {{"post": ask("beside"), "out": held}, {"wait": never}},
	})
	if err != nil {
		t.Fatal(err)
	}
	x.setAgentEnv("ABTEST_FAKE_STEPS="+string(steps),
		`ABTEST_FAKE_STDOUT={"type":"result","subtype":"success","result":"done","session_id":"fake-resume-1"}`)
	x.addRunner("far")
	file := strings.Replace(scanAndFile, `"for {inputs.repo}: {steps.scan.result}"`, `"hold on"`, 1)
	if code, raw := x.post("/api/v0/automations", map[string]any{"file": file}); code != 201 {
		t.Fatalf("add: %d %s", code, raw)
	}
	code, raw := x.post("/api/v0/automations/gap_scan/runs", map[string]any{})
	var st struct{ Run string }
	if code != 202 || json.Unmarshal(raw, &st) != nil || st.Run == "" {
		t.Fatalf("run: %d %s", code, raw)
	}
	there := func(p string) func() bool { return func() bool { _, err := os.Stat(p); return err == nil } }
	waitFor(t, "the turn two levels down at work", there(deep))
	waitFor(t, "the second step's turn at work", there(held))
	_, two := askedSession(t, filepath.Join(dir, "two"))
	_, late := askedSession(t, deep)
	step := x.automationRun(st.Run).Steps[1].Turn
	for _, turn := range []string{two, step} {
		if s := x.turnState(turn); s != "working" {
			t.Fatalf("turn %s is %s before the stop", turn, s)
		}
	}
	if code, raw := x.post("/api/v0/automations/runs/"+st.Run+"/stop", nil); code != 200 {
		t.Fatalf("stop: %d %s", code, raw)
	}
	for _, turn := range []string{two, step, late} {
		x.waitTurnEnd(turn, "canceled")
	}
	ran := map[string]bool{}
	for _, e := range x.onControl(event.RunEnded) {
		ran[e.Turn] = true
	}
	if !ran[two] || !ran[step] || ran[late] {
		t.Errorf("runs that ended on the runner: %v, want %s and %s, and not %s", ran, two, step, late)
	}
}
