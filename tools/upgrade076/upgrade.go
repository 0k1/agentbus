package main

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	_ "modernc.org/sqlite"

	"github.com/staysup/agentbus/agentrow"
	"github.com/staysup/agentbus/agents"
	"github.com/staysup/agentbus/event"
	"github.com/staysup/agentbus/ids"
	"github.com/staysup/agentbus/policy"
	"github.com/staysup/agentbus/queue"
)

// builtIn is the state 0.7.4 and 0.7.5 gave the row of a harness that a turn
// could name by itself.
const builtIn = "builtin"

// upgrade is one run on the data folder home.
type upgrade struct {
	home string
	out  io.Writer
	// stopAt, in tests, fails the run before that write, from 1.
	stopAt, writes int
	clock          func() time.Time

	now   time.Time
	owner ids.OwnerID
	// sessions are the ids sessions name as their agent.
	sessions map[string]bool
	rows     []row
	// names are the names saved agents hold, in lower case.
	names map[string]bool
	keys  []key
	// due is the last mark given to an event the record is owed, from the
	// highest one still due before (queue/due.go).
	due int
}

// row is one built-in row.
type row struct{ id, key string }

// key is one key as jobs.db keeps it.
type key struct {
	id, by, col string
	ended       bool
	spec        *policy.Spec // nil when its lines cannot be read
}

var errStopped = errors.New("stopped by a test")

func (u *upgrade) run() error {
	u.now = u.clock().UTC()
	jobs := filepath.Join(u.home, "jobs.db")
	if _, err := os.Stat(jobs); err != nil {
		return fmt.Errorf("%s holds no jobs.db: name the data folder of agentbus up or agentbus server", u.home)
	}
	// The service holds this lock while it runs. Held here, none starts
	// before this is done.
	lock, err := os.OpenFile(filepath.Join(u.home, "events.db.lock"), os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return fmt.Errorf("the data folder's lock could not be opened: %w", err)
	}
	defer lock.Close()
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return errors.New("agentbus is running on this data folder: stop it, then run this again. Nothing was changed")
	}
	switch err := queue.CheckShape(jobs); {
	case err == nil:
		fmt.Fprintln(u.out, "This data folder is upgraded already. Nothing was changed.")
		return nil
	case errors.Is(err, queue.ErrTooOld):
		return errors.New("this data folder is from before agentbus 0.7.4: install 0.7.5 and run its upgrade074 on the folder, then run this again. Nothing was changed")
	case errors.Is(err, queue.ErrOtherShape):
		return errors.New("this data folder is of a release this program does not know, such as a later one. Nothing was changed")
	case !errors.Is(err, queue.ErrNotUpgraded):
		return err
	}
	if err := u.readRecord(filepath.Join(u.home, "events.db")); err != nil {
		return fmt.Errorf("the record could not be read, so this could not say which names its sessions use, and nothing was changed: %w", err)
	}
	db, err := queue.OpenFile(jobs, false)
	if err != nil {
		return err
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if err := noneRuns(db); err != nil {
		return err
	}
	saved := jobs + ".before-0.7.6-" + u.now.Format("20060102T150405.000000000")
	if _, err := db.Exec(`VACUUM INTO ?`, saved); err != nil {
		return fmt.Errorf("jobs.db could not be copied, so nothing was changed: %w", err)
	}
	if err := os.Chmod(saved, 0o600); err != nil {
		return err
	}
	fmt.Fprintf(u.out, "Copied jobs.db to %s.\n", saved)

	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	said, err := u.write(tx)
	if err != nil {
		return fmt.Errorf("nothing was changed: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("nothing was changed: %w", err)
	}
	fmt.Fprintf(u.out, "%s\nDone. Start agentbus again.\nTo go back: stop agentbus. Move jobs.db out of the data folder, and jobs.db-wal and jobs.db-shm if they are there. Copy %s to jobs.db, and start the release you had.\n", said, saved)
	return nil
}

// readRecord reads, from the record at path, its owner and every id a session
// names as its agent.
func (u *upgrade) readRecord(path string) error {
	if _, err := os.Stat(path); err != nil {
		return err
	}
	db, err := queue.OpenFile(path, true)
	if err != nil {
		return err
	}
	defer db.Close()
	if err := db.QueryRow(`SELECT id FROM owner`).Scan(&u.owner); err != nil {
		return err
	}
	u.sessions = map[string]bool{}
	return each(db, func(scan func(...any) error) error {
		var id string
		err := scan(&id)
		u.sessions[id] = true
		return err
	}, `SELECT DISTINCT COALESCE(json_extract(data, '$.agent_id'), '') FROM events WHERE kind = ?`, string(event.SessionAgent))
}

// each reads every row query gives.
func each(db interface {
	Query(string, ...any) (*sql.Rows, error)
}, read func(scan func(...any) error) error, query string, args ...any) error {
	rows, err := db.Query(query, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		if err := read(rows.Scan); err != nil {
			return err
		}
	}
	return rows.Err()
}

// noneRuns refuses while a turn, or a command a turn handed over, has been
// taken by a runner and has not ended: the older release started it, and it
// would end under other rules. One no runner has taken yet runs after the
// upgrade.
func noneRuns(db *sql.DB) error {
	var which []string
	err := each(db, func(scan func(...any) error) error {
		var id, state, session string
		if err := scan(&id, &state, &session); err != nil {
			return err
		}
		what := "turn " + id
		if session != "" {
			what += " of session " + session
		}
		if state == queue.Taken {
			what += " is being set up"
		} else {
			what += " runs"
		}
		which = append(which, what)
		return nil
	}, `SELECT COALESCE(turn, id), state, COALESCE(session, '') FROM jobs WHERE kind IN (?, ?) AND state IN (?, ?) ORDER BY created, id`,
		queue.KindTurn, queue.KindExec, queue.Taken, queue.Running)
	if err != nil || len(which) == 0 {
		return err
	}
	return errors.New("work has not ended: " + strings.Join(which, "; ") + ". Start the release you had again, let it end or stop it, stop agentbus, then run this again. Nothing was changed")
}

// exec is one write.
func (u *upgrade) exec(tx *sql.Tx, query string, args ...any) error {
	if u.writes++; u.writes == u.stopAt {
		return errStopped
	}
	_, err := tx.Exec(query, args...)
	return err
}

// owe is the mark of the next event the record is owed.
func (u *upgrade) owe() int {
	u.due++
	return u.due
}

// write does the whole upgrade in tx, and answers what it did.
func (u *upgrade) write(tx *sql.Tx) (string, error) {
	var err error
	if u.due, err = queue.HighestDue(tx); err != nil {
		return "", err
	}
	if err := u.read(tx); err != nil {
		return "", err
	}
	var said strings.Builder
	// The commands that wait first, while every key is as it was.
	if err := u.commands(tx, &said); err != nil {
		return "", err
	}
	for _, r := range u.rows {
		why := ""
		if !agents.IsCommand(r.id) {
			if why, err = u.usedBy(tx, r); err != nil {
				return "", err
			}
		}
		if why == "" {
			err = u.end(tx, r, &said)
		} else {
			err = u.save(tx, r, why, &said)
		}
		if err != nil {
			return "", err
		}
	}
	// The last write: the folder has the new shape.
	return said.String(), u.exec(tx, `UPDATE meta SET value = ? WHERE key = ?`, queue.Shape, queue.ShapeKey)
}

func (u *upgrade) read(tx *sql.Tx) error {
	u.names = map[string]bool{}
	err := each(tx, func(scan func(...any) error) error {
		var id, state, key string
		var data sql.NullString
		if err := scan(&id, &data, &state, &key); err != nil {
			return err
		}
		switch state {
		case builtIn:
			u.rows = append(u.rows, row{id, key})
		case agentrow.Saved:
			var f struct{ Name string }
			if json.Unmarshal([]byte(data.String), &f) != nil {
				return fmt.Errorf("the stored agent %q cannot be read", id)
			}
			u.names[strings.ToLower(f.Name)] = true
		}
		return nil
	}, `SELECT id, data, state, key FROM agents ORDER BY ord, id`)
	if err != nil {
		return err
	}
	return each(tx, func(scan func(...any) error) error {
		var k key
		if err := scan(&k.id, &k.by, &k.ended, &k.col); err != nil {
			return err
		}
		if spec, err := queue.ColumnSpec(k.col); err == nil {
			k.spec = &spec
		}
		u.keys = append(u.keys, k)
		return nil
	}, `SELECT id, COALESCE(made_by, ''), revoked IS NOT NULL, policy FROM api_keys ORDER BY created, rowid`)
}

// key is the key with this id.
func (u *upgrade) key(id string) key {
	for _, k := range u.keys {
		if k.id == id {
			return k
		}
	}
	return key{id: id, ended: true}
}

// lineOn is the first live key's line that names the agent called name, or "".
func (u *upgrade) lineOn(name string) string {
	for _, k := range u.keys {
		if k.ended || k.spec == nil {
			continue
		}
		if lines := k.spec.Naming(policy.Agent, name); len(lines) > 0 {
			return "key " + k.id + " " + lines[0]
		}
	}
	return ""
}

// usedBy is what of this install names row r's harness as an agent, or "".
func (u *upgrade) usedBy(tx *sql.Tx, r row) (string, error) {
	var turn string
	err := tx.QueryRow(`SELECT turn FROM jobs WHERE kind = ? AND COALESCE(json_extract(spec, '$.agent_id'), '') = '' AND json_extract(spec, '$.agent') = ? LIMIT 1`,
		queue.KindTurn, r.id).Scan(&turn)
	switch {
	case err == nil:
		return "turns name it, such as " + turn, nil
	case !errors.Is(err, sql.ErrNoRows):
		return "", err
	case u.sessions[r.id]:
		return "a session's agent is it", nil
	}
	if line := u.lineOn(r.id); line != "" {
		return line + " names it", nil
	}
	for _, k := range u.keys {
		if k.by == r.key && !k.ended {
			return "it made key " + k.id, nil
		}
	}
	// Only a build after 0.7.5 keeps timers.
	var timers bool
	if err := tx.QueryRow(`SELECT EXISTS (SELECT 1 FROM pragma_table_info('ons') WHERE name = 'timer')`).Scan(&timers); err != nil || !timers {
		return "", err
	}
	var on string
	err = tx.QueryRow(`SELECT id FROM ons WHERE off IS NULL AND timer IS NOT NULL AND lower(json_extract(timer, '$.turn.agent')) = ? LIMIT 1`, r.id).Scan(&on)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return "timer " + on + " names it", err
}

// save makes row r a saved agent, on its id and its key: how a turn that named
// the harness by itself ran, as an agent's fields. The record is owed a
// settings.changed of it, as of any new agent.
func (u *upgrade) save(tx *sql.Tx, r row, why string, said *strings.Builder) error {
	name := r.id
	if u.names[name] {
		// The person's agent of that name is left as it is. This one keeps its
		// id, which a turn that names it reaches first, as before.
		if line := u.lineOn(name); line != "" {
			return fmt.Errorf("you have an agent called %s, %s, and so does the tool itself: %s would hold for only one of them. Start the release you had again, rename your agent or change that line, stop agentbus, then run this again", name, why, line)
		}
		for name = r.id + " (general)"; u.names[name]; name += "+" {
		}
		fmt.Fprintf(said, "You have an agent called %s, which is left as it is.\n", r.id)
	}
	u.names[name] = true
	data, err := json.Marshal(agents.Agent{ID: ids.AgentID(r.id), Name: name, Owner: event.Owner{Kind: event.OwnerPerson, ID: u.owner},
		Harness: r.id, Access: agents.Subscription, Box: policy.BoxAsker, Home: agents.HomePerson, Created: u.now, Updated: u.now})
	if err != nil {
		return err
	}
	if err := u.exec(tx, `UPDATE agents SET data = ?, state = ?, updated = ? WHERE id = ?`, string(data), agentrow.Saved, u.now.UnixNano(), r.id); err != nil {
		return err
	}
	keys, _ := json.Marshal([]string{r.id})
	if err := u.exec(tx, `INSERT INTO agent_changes (id, time, keys, due) VALUES (?, ?, ?, ?)`, queue.NewID("evt_"), u.now.UnixNano(), string(keys), u.owe()); err != nil {
		return err
	}
	if err := u.exec(tx, `UPDATE jobs SET spec = json_set(spec, '$.agent_id', ?, '$.agent_name', ?)
		WHERE kind = ? AND ended IS NULL AND COALESCE(json_extract(spec, '$.agent_id'), '') = '' AND json_extract(spec, '$.agent') = ?`,
		r.id, name, queue.KindTurn, r.id); err != nil {
		return err
	}
	fmt.Fprintf(said, "%s is a saved agent now, called %s, with the key it had (%s): %s. It runs as before.\n", r.id, name, r.key, why)
	if u.key(r.key).ended {
		fmt.Fprintf(said, "  Its key had ended, so it takes no turn, as before. To use it again, remove the agent and add the package %s.\n", r.id)
	}
	return nil
}

// end marks row r removed and ends its key: it is no agent now.
func (u *upgrade) end(tx *sql.Tx, r row, said *strings.Builder) error {
	if err := u.exec(tx, `UPDATE agents SET state = ?, updated = ? WHERE id = ?`, agentrow.Removed, u.now.UnixNano(), r.id); err != nil {
		return err
	}
	k := u.key(r.key)
	if !k.ended {
		if err := u.exec(tx, `UPDATE api_keys SET revoked = ?, revoked_due = ? WHERE id = ?`, u.now.UnixNano(), u.owe(), r.key); err != nil {
			return err
		}
	}
	if !agents.IsCommand(r.id) {
		fmt.Fprintf(said, "%s was never used here by its name, so it is no agent. To have one, add the package %s.\n", r.id, r.id)
		return nil
	}
	fmt.Fprintf(said, "%s runs commands, and is no agent. A command acts with the key of whoever asks for it now, and runs as before. Its own key (%s) has ended.\n", r.id, r.key)
	switch {
	case k.ended:
		fmt.Fprintf(said, "  That key had ended before, which stopped every command. Commands run again. To stop them, forbid runCommand and runShell on the keys that may not.\n")
	case k.spec == nil || k.spec.Allow != nil || len(k.spec.Forbid) > 0:
		fmt.Fprintf(said, "  That key held lines of its own, which bind no command now: %s. Put what you still want on the keys of those who ask.\n", k.col)
	}
	if line := u.lineOn(r.id); line != "" {
		fmt.Fprintf(said, "  Lines that name Agent::%s, such as %s, match no agent now. runCommand and runShell are what decide a command.\n", r.id, line)
	}
	return nil
}

// commands gives each command that waits its caller's key and box, as one asked
// for now gets them (queue.CommandOf). One whose caller cannot be told keeps the
// key it had, which ends here, so it is cancelled when a runner would take it.
func (u *upgrade) commands(tx *sql.Tx, said *strings.Builder) error {
	type waits struct {
		id, team string
		spec     queue.Spec
		links    queue.Links
	}
	var all []waits
	err := each(tx, func(scan func(...any) error) error {
		var w waits
		var spec string
		var links sql.NullString
		if err := scan(&w.id, &w.team, &spec, &links); err != nil {
			return err
		}
		if json.Unmarshal([]byte(spec), &w.spec) != nil || links.String != "" && json.Unmarshal([]byte(links.String), &w.links) != nil {
			return fmt.Errorf("the job %s cannot be read", w.id)
		}
		if agents.IsCommand(w.spec.Harness) {
			all = append(all, w)
		}
		return nil
	}, `SELECT id, team, spec, links FROM jobs WHERE kind = ? AND ended IS NULL ORDER BY created, id`, queue.KindTurn)
	if err != nil {
		return err
	}
	n := 0
	for _, w := range all {
		as, err := queue.CommandOf(tx, w.team, w.spec, w.links)
		if errors.Is(err, queue.ErrNoAgentKey) || errors.Is(err, sql.ErrNoRows) {
			fmt.Fprintf(said, "The command that waits in job %s has no caller whose key it could act with, so it will not run.\n", w.id)
			continue
		}
		if err != nil {
			return err
		}
		if err := u.exec(tx, `UPDATE jobs SET spec = json_set(spec, '$.agent_key', ?, '$.agent_box', ?, '$.wall', ?) WHERE id = ?`, as.AgentKey, as.AgentBox, as.Wall, w.id); err != nil {
			return err
		}
		n++
	}
	if n > 0 {
		fmt.Fprintf(said, "%d commands that wait run with their caller's key.\n", n)
	}
	return nil
}
