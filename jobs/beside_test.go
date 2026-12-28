package jobs

import (
	"encoding/json"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/staysup/agentbus/event"
	"github.com/staysup/agentbus/harness"
	"github.com/staysup/agentbus/ids"
	"github.com/staysup/agentbus/queue"
	"github.com/staysup/agentbus/store"
	"github.com/staysup/agentbus/workspace"
)

// A command and a turn beside it in one copy, whose agent took the folder in
// twice while it ran. Each end tells of the copy as it was then, and of the
// updates in it. Whichever end control hears first, and with an apply between
// them, it comes to one state: the newest checkpoint is the head and where the
// next turn's diff starts, each update is recorded once, and none an apply
// resolved is in force again. After a discard the copy's order starts again.
func TestEndsBesideACommandInAnyOrder(t *testing.T) {
	const machine = "con_aaaaaaaaaaaaaaaa"
	u1 := queue.UpdateResult{From: "theirs1", To: "merged1", TheirsCheckpoint: "u1.theirs", MergedCheckpoint: "u1", CheckpointSeq: 3, Unresolved: []string{"a.txt"}}
	u2 := queue.UpdateResult{From: "theirs2", To: "merged2", TheirsCheckpoint: "u2.theirs", MergedCheckpoint: "u2", CheckpointSeq: 5}
	for name, c := range map[string]struct {
		place   int // the command's end checkpoint's; the turn's is 6
		updates []queue.UpdateResult
		head    string // who heads the copy
		turns   int    // how many appliable turns there are
	}{
		"the command ended before both updates": {2, nil, "turn", 1},
		"between them":                          {4, []queue.UpdateResult{u1}, "turn", 1},
		"after the turn":                        {7, []queue.UpdateResult{u1, u2}, "command", 2},
	} {
		for _, order := range []string{"command turn", "turn command", "turn apply command"} {
			t.Run(name+", heard "+order, func(t *testing.T) {
				q, err := openQueue(filepath.Join(t.TempDir(), "jobs.db"), nil, "own_0123456789abcdef")
				if err != nil {
					t.Fatal(err)
				}
				st, err := store.Open(filepath.Join(t.TempDir(), "events.db"))
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { q.Close(); st.Close() })
				q.ReadAppliedWith(st.Applied)
				r, err := q.RegisterRunner(queue.DefaultTeam, "r", nil, "hash",
					&queue.Capabilities{Machine: machine, Wall: &queue.WallReport{Engine: "srt", Levels: []string{queue.WallCopy}, InPlace: true}})
				if err != nil {
					t.Fatal(err)
				}
				run := func(lane queue.Lane) (queue.Job, func(queue.Result, *queue.Workspace)) {
					t.Helper()
					j, a, ok, _, err := q.Take(r.ID, time.Minute, lane)
					if err != nil || !ok {
						t.Fatalf("take: %v %v", ok, err)
					}
					if _, _, err := q.Start(r.ID, a.ID, a.Number, time.Minute); err != nil {
						t.Fatal(err)
					}
					if j.Kind == queue.KindTurn {
						if _, err := st.AppendOnce(event.Event{ID: "evt_ts_" + j.Turn, Kind: event.TurnStarted, Session: j.Session, Turn: j.Turn,
							Workspace: string(queue.CopyKey(j.Spec.Workspace, j.Session))}); err != nil {
							t.Fatal(err)
						}
					}
					return j, func(res queue.Result, ws *queue.Workspace) {
						t.Helper()
						b, _ := json.Marshal(res)
						f := queue.Finish{Status: queue.Finished, Result: b}
						if ws != nil {
							f.Session, f.Workspace = j.Session, ws
						}
						if _, _, err := q.Accept(r.ID, a.ID, a.Number, f); err != nil {
							t.Fatal(err)
						}
						if _, err := endAccepted(st, q, queue.AcceptedFinish{Runner: r.ID, Attempt: a.ID, Number: a.Number, Job: j, Finish: f}); err != nil {
							t.Fatal(err)
						}
					}
				}
				ask := func(sp queue.Spec) {
					t.Helper()
					sp.Prompt = "x"
					if _, _, err := q.Create(queue.DefaultTeam, queue.KindTurn, "", sp, queue.Links{}); err != nil {
						t.Fatal(err)
					}
				}
				ended := func(name string, place int, updates ...queue.UpdateResult) queue.Result {
					return queue.Result{Changeset: "cs_" + name, CheckpointSeq: place, Updates: updates,
						Changes: &workspace.Changes{Kind: workspace.KindSnapshot, Count: 1, From: "base", To: "cp_" + name}}
				}
				ask(queue.Spec{Harness: "claude", AgentID: "claude", AgentBox: "asker", FolderRef: "fld_0123456789abcdef", Machine: machine, Isolate: true})
				first, end := run(queue.LaneInteractive)
				end(ended("first", 1), &queue.Workspace{Kind: queue.WorkspaceCopy, Space: first.ID})
				ws := ids.WorkspaceID(first.Session)
				ask(queue.Spec{Harness: harness.Shell, Access: harness.None, Session: "s_command", Workspace: ws, Machine: machine, Isolate: true})
				command, endCommand := run(queue.LaneInteractive)
				ask(queue.Spec{Harness: "claude", AgentID: "claude", AgentBox: "asker", Session: ids.SessionID(first.Session)})
				turn, endTurn := run(queue.LaneInteractive)

				for _, what := range strings.Fields(order) {
					switch what {
					case "command":
						endCommand(ended("command", c.place, c.updates...), nil)
					case "turn":
						endTurn(ended("turn", 6, u1, u2), nil)
					case "apply":
						if _, _, err := q.ApplyWorkspace(queue.DefaultTeam, ws, "", nil); err != nil {
							t.Fatal(err)
						}
						_, end := run(queue.LaneFolders)
						end(queue.Result{Apply: &queue.ApplyResult{Files: []string{"a.txt"}}}, nil)
					}
				}
				applied := strings.Contains(order, "apply")
				rec, err := st.Applied(ws)
				if err != nil {
					t.Fatal(err)
				}
				head := map[string]string{"turn": turn.Turn, "command": command.Turn}[c.head]
				if rec.Head() != head || len(rec.Turns) != c.turns {
					t.Errorf("the head is %s of %+v, want the %s's %s, one of %d", rec.Head(), rec.Turns, c.head, head, c.turns)
				}
				if applied {
					if rec.Update != nil || rec.Markers || rec.AppliedTo != "cs_turn" || rec.Settled() != (c.head == "turn") {
						t.Errorf("after the apply: update %+v, markers %v, applied to %s, settled %v", rec.Update, rec.Markers, rec.AppliedTo, rec.Settled())
					}
				} else if rec.Update == nil || rec.Update.ID() != "u2" || !rec.Markers || rec.Mark != -1 {
					t.Errorf("the update in force is %+v, markers %v, applied up to %d; want u2, markers, none", rec.Update, rec.Markers, rec.Mark)
				}
				recs, err := st.After(0, store.Filter{}, 1000)
				if err != nil {
					t.Fatal(err)
				}
				told := map[string]int{}
				for _, r := range recs {
					var e event.Event
					if err := json.Unmarshal(r.Data, &e); err != nil {
						t.Fatal(err)
					}
					if e.Kind == event.WorkspaceUpdated {
						told[e.Updated.MergedCheckpoint]++
					}
				}
				if len(told) != 2 || told["u1"] != 1 || told["u2"] != 1 {
					t.Errorf("the record tells of the updates %v, want each once", told)
				}

				next := func(want string) func(queue.Result, *queue.Workspace) {
					t.Helper()
					ask(queue.Spec{Harness: "claude", AgentID: "claude", AgentBox: "asker", Session: ids.SessionID(first.Session)})
					j, end := run(queue.LaneInteractive)
					if j.Workspace == nil || j.Workspace.DiffFrom != want {
						t.Errorf("the next turn's diff starts from %+v, want %s", j.Workspace, want)
					}
					return end
				}
				next("cp_"+c.head)(ended("next", 8), nil)
				if _, _, err := q.Discard(queue.DefaultTeam, ws, machine, nil); err != nil {
					t.Fatal(err)
				}
				discard, end := run(queue.LaneInteractive)
				restored := map[bool]string{true: "cp_turn", false: ""}[applied]
				if discard.Kind != queue.KindDiscard || discard.Spec.Restore != restored {
					t.Fatalf("the discard: %s to %q, want %q", discard.Kind, discard.Spec.Restore, restored)
				}
				end(queue.Result{}, nil)
				next(restored)(ended("fresh", 2), nil)
				if rec, err = st.Applied(ws); err != nil || rec.Turns[len(rec.Turns)-1].Changeset != "cs_fresh" || rec.Settled() || rec.Update != nil {
					t.Errorf("after a discard and a turn: %+v, settled %v (%v)", rec.Turns, rec.Settled(), err)
				}
				next("cp_fresh")
			})
		}
	}
}

// A runner of 0.7.5 that was cut off with a checkpoint's answer not sent hears
// that its attempt is over, as any runner does: its heartbeat is read, and the
// answer dropped.
func TestAnOlderRunnersCheckpointAnswerIsDropped(t *testing.T) {
	e := newOutcomeEnv(t)
	if _, _, err := e.q.Create(queue.DefaultTeam, queue.KindTurn, "", queue.Spec{Harness: "claude", AgentID: "a_0123456789abcdef", AgentBox: "none", Prompt: "x"}, queue.Links{}); err != nil {
		t.Fatal(err)
	}
	j, base := e.take(t, queue.KindTurn)
	beat := map[string]any{"number": 1, "protocol": MinProtocol, "checkpoints": []map[string]any{{"id": "cpa_1", "checkpoint": "cp_1"}}}
	if code := send(t, e.srv, e.tok, "POST", base+"/heartbeat", beat, nil); code != http.StatusOK {
		t.Errorf("the heartbeat of a running attempt: %d, want 200", code)
	}
	if code := send(t, e.srv, e.tok, "POST", base+"/finish", FinishCall{Number: 1, Status: queue.Failed}, nil); code != 200 {
		t.Fatalf("finish: %d", code)
	}
	waitEnded(t, e.q, j.ID)
	b, _ := json.Marshal(beat)
	if code, said := raw(t, e.srv.URL, e.tok, base+"/heartbeat", string(b)); code != http.StatusConflict || !strings.Contains(said, `"stale":true`) {
		t.Errorf("the heartbeat of one that is over: %d %s, want it told so", code, said)
	}
}
