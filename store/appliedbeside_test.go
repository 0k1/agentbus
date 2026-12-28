package store

import (
	"path/filepath"
	"reflect"
	"testing"

	"github.com/staysup/agentbus/event"
)

// A command that runs beside a turn keeps its work unrecorded past that turn's
// changes, and past an apply of them, until a turn that started after its run
// ended is recorded: only the record's own events say so.
func TestACommandsWorkStaysUnrecordedWhileItRuns(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "events.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	put := func(e event.Event) {
		t.Helper()
		e.ID = string(e.Kind) + e.Turn
		if _, err := s.AppendOnce(e); err != nil {
			t.Fatal(err)
		}
	}
	start := func(turn, continuity string) {
		put(event.Event{Kind: event.TurnStarted, Session: "s_" + turn, Turn: turn, Workspace: "ws_1", Continuity: continuity})
	}
	left := func(when string, want ...string) {
		t.Helper()
		st, err := s.Applied("ws_1")
		if err != nil || len(st.Unrecorded)+len(want) > 0 && !reflect.DeepEqual(st.Unrecorded, want) {
			t.Errorf("%s: unrecorded %v (%v), want %v", when, st.Unrecorded, err, want)
		}
	}
	copied := true
	put(event.Event{Kind: event.WorkspaceCreated, Workspace: "ws_1", FolderRef: "fld_0123456789abcdef", Sandbox: &copied})
	start("t_command", "none")
	start("t_1", "")
	put(event.Event{Kind: event.TurnChanged, Session: "s_t_1", Turn: "t_1", Changeset: "cs1", Checkpoint: "cp1", CheckpointSeq: 2})
	left("beside the command", "t_command")
	put(event.Event{Kind: event.WorkspaceApplied, Workspace: "ws_1", Turn: "t_1", Applied: &event.Applied{Result: "applied", To: "cs1"}})
	left("after an apply", "t_command")
	put(event.Event{Kind: event.RunEnded, Session: "s_t_command", Turn: "t_command"})
	start("t_2", "")
	put(event.Event{Kind: event.TurnChanged, Session: "s_t_2", Turn: "t_2", Changeset: "cs2", Checkpoint: "cp2", CheckpointSeq: 3})
	left("after a turn that started once it ended")
}
