package queue

import (
	"strings"

	"github.com/staysup/agentbus/harness"
)

// Who goes ahead of whom when a command runs in a workspace. The rule is here
// and nowhere else, once as SQL for control's lane (laneTake) and once as Go
// for the runner's line of a copy (copyHolder.waitsFor). TestPassesInSQL holds
// the two to one answer.
//
// A command, for that order, is a job that runs a command line and no model: a
// turn with a command (isCommand), or an exec job of a build before 0.6.10
// (KindExec), which nothing makes any more and which may still wait in a queue.
// One in a scratch is not: there it is a turn like any other, as in 0.7.5, and
// the next turn waits for it.

// orderedAsCommand says j is a command for the order of its workspace.
func orderedAsCommand(j Job) bool {
	return j.Kind == KindExec || j.Kind == KindTurn && isCommand(j.Spec) && j.Spec.Scratch == ""
}

// Passes says j does not wait for o, a job of the same workspace that is ahead
// of it: j is a turn that runs an agent, and o is a command. So the person can
// talk to a session while the long command it handed over runs. Nothing else
// passes anything: a command waits for every turn and command ahead of it, and
// a discard, an update, a close, a put-away or a removal for a command too,
// since it changes or removes the files under it. In one session nothing passes
// either: a session runs one turn at a time (run/slots.go), and the turn after a
// person's "!" line is shown what that line wrote.
func Passes(j, o Job) bool {
	return j.Kind == KindTurn && !isCommand(j.Spec) && orderedAsCommand(o) && j.Session != o.Session
}

// commandHarnesses are the harnesses with no model, as an SQL list.
var commandHarnesses = func() string {
	var names []string
	for _, h := range harness.All() {
		if i := h.Info(); i.NoModel {
			names = append(names, "'"+i.Name+"'")
		}
	}
	return "(" + strings.Join(names, ", ") + ")"
}()

// passes is Passes in SQL, for the jobs of aliases j and o.
func passes(j, o string) string {
	command := func(a string) string {
		return `COALESCE(json_extract(` + a + `.spec, '$.agent'), '') IN ` + commandHarnesses
	}
	return `(` + j + `.kind = 'turn' AND NOT ` + command(j) + `
		AND (` + o + `.kind = '` + KindExec + `' OR ` + o + `.kind = 'turn' AND ` + command(o) + ` AND COALESCE(json_extract(` + o + `.spec, '$.scratch'), '') = '')
		AND COALESCE(` + j + `.session, '') != COALESCE(` + o + `.session, ''))`
}
