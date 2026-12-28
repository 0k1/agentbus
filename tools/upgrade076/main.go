// Command upgrade076 gives a data folder of agentbus 0.7.4 or 0.7.5 the shape
// 0.7.6 reads. It comes with the 0.7.6 release. A person runs it once, with
// agentbus stopped, on the data folder:
//
//	upgrade076 ~/.local/share/agentbus
//
// Before 0.7.6 a turn could name a harness and no agent, and AgentBus kept a row
// and a key for each such harness. From 0.7.6 a turn names an agent somebody
// saved, and a command line is no agent's: it acts with its caller's key. So that
// what named one goes on as it was, this program does, all in jobs.db and in one
// transaction:
//
//   - a harness this install used by its name (a turn, a session, a timer or a
//     key's line names it) becomes a saved agent of that name, on the same id
//     and the same key. It holds no mode and has box: asker, which is how it ran;
//   - one never used, and the shell, which is a command now, are no agent: the
//     row stays, marked removed, and its key ends;
//   - a turn that waits on such a harness names the agent now.
//
// It never lets anything do more than it could before, unless the person says so.
// The shell's key bounded every command. When that key has ended, or it or a key
// above it holds lines that would bind a caller no more, the program stops, and
// says what to put on the callers' keys instead; the flag acceptFlag is the
// person's word that they have. When a harness must take
// another name, since an agent of the person's has its own, every key's lines
// must say the same of both names, or it stops.
//
// It refuses while agentbus runs on the folder, while a turn has started and not
// ended, while a command waits, and while a turn waits in a workspace 0.7.5 made
// for a command and never opened. It refuses too while an update of a workspace
// has not finished. Other workspaces made for a command it names. It removes nothing. A stop at any point leaves jobs.db as it
// was, and a second run changes nothing. It copies jobs.db beside itself first:
// that is the way back. events.db is only read. It prints ids, names, lines and
// counts, never a key's value: control keeps none.
//
// Nothing else in AgentBus knows the older shape.
package main

import (
	"fmt"
	"io"
	"os"

	"github.com/staysup/agentbus/clock"
)

// acceptFlag is the person's word that commands may run on their callers' keys,
// where the shell's own key said otherwise.
const acceptFlag = "--commands-run-on-callers-keys"

const usage = "usage: upgrade076 [" + acceptFlag + "] DATA-FOLDER\n\n" +
	"The data folder of agentbus up or agentbus server, such as ~/.local/share/agentbus. Stop agentbus first.\n" +
	"The flag is for when the program stops and asks for it."

func main() {
	home, accept, ok := arguments(os.Args[1:])
	if !ok {
		fmt.Fprintln(os.Stderr, usage)
		os.Exit(2)
	}
	if err := run(home, accept, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "upgrade076: "+err.Error())
		os.Exit(1)
	}
}

// arguments reads the command line: the folder, and the flag before or after it.
func arguments(args []string) (home string, accept, ok bool) {
	for _, a := range args {
		switch {
		case a == acceptFlag:
			accept = true
		case home != "" || a == "" || a[0] == '-':
			return "", false, false
		default:
			home = a
		}
	}
	return home, accept, home != ""
}

func run(home string, accept bool, out io.Writer) error {
	return (&upgrade{home: home, accept: accept, out: out, clock: clock.Now}).run()
}
