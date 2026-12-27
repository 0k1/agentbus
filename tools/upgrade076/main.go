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
//   - a turn that waits on such a harness names the agent now, and a command that
//     waits acts with the key of whoever asked for it, in their box.
//
// It refuses while agentbus runs on the folder, and while a turn has started
// and not ended. It removes nothing. A stop at any point leaves jobs.db as it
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

func main() {
	if len(os.Args) != 2 || os.Args[1] == "-h" || os.Args[1] == "--help" {
		fmt.Fprintln(os.Stderr, "usage: upgrade076 DATA-FOLDER\n\nThe data folder of agentbus up or agentbus server, such as ~/.local/share/agentbus. Stop agentbus first.")
		os.Exit(2)
	}
	if err := run(os.Args[1], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "upgrade076: "+err.Error())
		os.Exit(1)
	}
}

func run(home string, out io.Writer) error {
	return (&upgrade{home: home, out: out, clock: clock.Now}).run()
}
