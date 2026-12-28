package queue

// What work belongs to: the runs of automations it is below, and the keys those
// runs belong to. A job and an on carry them from the moment they are made, taken
// from what caused them, and nothing changes them after: as a process is born into
// its parent's cgroup, and a Temporal child workflow keeps its parent and its root.
// So to stop a run, or all that belongs to a key, is to stop what carries it, found
// by an index (stopTx), and work asked for after that is refused by what it would
// carry itself. Nothing walks from one job to the next.
//
// A run belongs to the key it acts with and to the one its automation belongs to,
// and all below it to the same. The write that ends a key stops what carries it, or
// a key below it (revokeTx): from there a job goes by its cancel mark, as any that
// was stopped. Work that is below no run carries no key, and a turn of it finishes
// when its agent's key ends (live.go).
//
// One function says what new work carries (runsFor), and one writes it with the
// work (makeWork). Every INSERT of a job or an on goes through makeWork, and
// one function in api makes the start of a run, with what RunsFor answers. Who asks
// for work says what caused it once: a Maker and a By are made of a Cause (MakerOf, PersonBy,
// AgentBy), which nothing outside this package can take off them or put on
// later, and a Cause is made in api/authority.go alone, its runs with their keys
// (TestAllWorkCarriesItsRuns).
//
// Work of different runs never mixes in one turn. A message is a note only for a
// turn that carries the same (addSteer, noteLive), and a waiting continue is
// gone on with only by a later turn that does (retry.go). It holds for the
// person's message to a turn of a run too: it would end with the run, unheard,
// and the step's result would be the person's as well as the file's.
//
// Work carries via too: the names of the automations on the way to it. An
// automation starts neither by an event nor as a step for work that has it in via
// (ErrCircle), so no two follow each other round. via goes further than the rest:
// work that follows a turn without being below it, such as a turn that hears its
// result and a run its end starts, has the turn's via and nothing else of it
// (Cause.After). So a stop never reaches what only follows, and the circle is
// still seen.
//
// Control's own work on its machines (a put-away, an archive's removal) is
// caused by no turn and carries none, so a stop never keeps a copy from being
// put away.

import (
	"cmp"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// What work id carries: a job, by its id and not its turn's, or an on. A run's
// own are in the event of its start (event.Automation).
const carriesSchema = `
CREATE TABLE IF NOT EXISTS carries (
	id   TEXT NOT NULL,
	kind TEXT NOT NULL, -- key, run or via
	name TEXT NOT NULL,
	PRIMARY KEY (id, kind, name)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS carries_name ON carries(kind, name);
`

// Cause is what caused new work: turns, ons, and the runs a step of one is asked
// in, with their via and Owners, the keys they belong to. After are turns it only follows:
// it takes their via alone. A turn that is none ("", or an API key's id) adds
// nothing.
type Cause struct{ Turns, Ons, Runs, Via, Owners, After []string }

func (m Maker) cause() Cause { return m.from.and(Cause{Turns: []string{m.Turn}}) }

// and is c and d.
func (c Cause) and(d Cause) Cause {
	return Cause{Turns: slices.Concat(c.Turns, d.Turns), Ons: slices.Concat(c.Ons, d.Ons), Runs: slices.Concat(c.Runs, d.Runs),
		Via: slices.Concat(c.Via, d.Via), Owners: slices.Concat(c.Owners, d.Owners), After: slices.Concat(c.After, d.After)}
}

// cause is all that caused work with links l. The turn whose result it hears
// (ResultOf) it only follows: a session that watches a run's is not below it.
func (l Links) cause() Cause {
	c := Cause{Turns: []string{l.AskedBy(), l.MadeBy}}.and(l.From)
	if l.ResultOf != nil {
		c.After = append(c.After, l.ResultOf.Turn)
	}
	if l.Step != nil {
		c.Runs = append(c.Runs, l.Step.Run)
	}
	if l.Retry != nil {
		c.Turns = append(c.Turns, l.Retry.Of)
	}
	if l.Fired != nil {
		c.Ons = append(c.Ons, l.Fired.On)
	}
	if l.Because != nil {
		c.Ons = append(c.Ons, l.Because.On)
	}
	if by := l.ApplyBy; by != nil {
		c = c.and(by.from).and(Cause{Turns: []string{by.Turn}})
	}
	return c
}

// carry is one thing work carries: a key, a run, or the name of an automation on
// the way to it.
type carry struct{ kind, name string }

const (
	carryKey = "key"
	carryRun = "run"
	carryVia = "via"
)

// carried is what new work carries, as only runsFor gives it.
type carried struct {
	all  []carry // in order, each once
	read bool
}

func (c carried) of(kind string) (names []string) {
	for _, x := range c.all {
		if x.kind == kind {
			names = append(names, x.name)
		}
	}
	return names
}

// runsKey is the runs as one word, as runsOf reads them.
func (c carried) runsKey() string { return strings.Join(c.of(carryRun), " ") }

// key is all of it as one word, as carriesOf reads it.
func (c carried) key() string {
	words := make([]string, len(c.all))
	for i, x := range c.all {
		words[i] = x.kind + ":" + x.name
	}
	return strings.Join(words, " ")
}

// carriesOf is all the work whose id is the SQL id carries, as one word: two
// jobs that differ in it never mix in one turn.
func carriesOf(id string) string {
	return `COALESCE((SELECT group_concat(kind || ':' || name, ' ' ORDER BY kind, name) FROM carries WHERE id = ` + id + `), '')`
}

// runsOf is the runs of the work whose id is the SQL id, as one word.
func runsOf(id string) string {
	return `COALESCE((SELECT group_concat(name, ' ' ORDER BY name) FROM carries WHERE id = ` + id + ` AND kind = 'run'), '')`
}

// runsFor is what work caused by c carries, or ErrRunEnded when one of its runs
// was stopped, or a KeyEnded when one of its keys has ended. It is asked in the
// write that makes the work, and a run is stopped and a key ended under the same
// lock, so of the two one is always first: the work is refused, or stopTx finds it.
func (q *Queue) runsFor(db reader, team string, c Cause) (carried, error) {
	out := carried{read: true}
	for kind, names := range map[string][]string{carryRun: c.Runs, carryVia: c.Via, carryKey: c.Owners} {
		for _, name := range names {
			out.all = append(out.all, carry{kind, name})
		}
	}
	for _, by := range []struct {
		query string
		refs  []string
		after bool
	}{{turnCarriesSQL, c.Turns, false}, {onCarriesSQL, c.Ons, false}, {turnCarriesSQL, c.After, true}} {
		for _, ref := range by.refs {
			if ref == "" {
				continue
			}
			rows, err := db.Query(by.query, ref, team)
			if err != nil {
				return carried{}, fmt.Errorf("queue: read work: %w", err)
			}
			for rows.Next() {
				var x carry
				if err := rows.Scan(&x.kind, &x.name); err != nil {
					rows.Close()
					return carried{}, fmt.Errorf("queue: read work: %w", err)
				}
				if !by.after || x.kind == carryVia {
					out.all = append(out.all, x)
				}
			}
			if err := closeRows(rows); err != nil {
				return carried{}, fmt.Errorf("queue: read work: %w", err)
			}
		}
	}
	slices.SortFunc(out.all, func(a, b carry) int {
		return cmp.Or(strings.Compare(a.kind, b.kind), strings.Compare(a.name, b.name))
	})
	out.all = slices.Compact(out.all)
	for _, run := range out.of(carryRun) {
		if q.runStopped == nil {
			break
		}
		if stopped, err := q.runStopped(run); err != nil {
			return carried{}, err
		} else if stopped {
			return carried{}, ErrRunEnded
		}
	}
	if err := live(db, team, out.of(carryKey)); err != nil {
		return carried{}, err
	}
	return out, nil
}

// What a turn's job and an on carry.
const (
	turnCarriesSQL = `SELECT c.kind, c.name FROM jobs j CROSS JOIN carries c ON c.id = j.id WHERE j.turn = ? AND j.team = ?`
	onCarriesSQL   = `SELECT c.kind, c.name FROM ons o CROSS JOIN carries c ON c.id = o.id WHERE o.id = ? AND o.team = ?`
)

// ErrCircle: the automation is on the way to the work it would start for.
var ErrCircle = errors.New("queue: the automation is on the way to this work")

// RunsFor is runsFor for a run about to start, which control's record keeps: c has
// the run's own keys too. It may be asked inside WithLive.
func (q *Queue) RunsFor(team string, c Cause) (runs, via []string, err error) {
	below, err := q.runsFor(q.rd, team, c)
	return below.of(carryRun), below.of(carryVia), err
}

// errNoCause: work is made and nobody read what it is below. A fault of the code.
var errNoCause = errors.New("queue: work made without its runs")

// makeWork runs insert, the write of new job or on id, and writes the runs it
// carries. One that wrote no row (its key had made another) carries nothing.
func makeWork(tx *sql.Tx, id string, below carried, insert string, args ...any) (sql.Result, error) {
	if !below.read {
		return nil, errNoCause
	}
	res, err := tx.Exec(insert, args...)
	if err != nil {
		return nil, err
	}
	if n, err := res.RowsAffected(); err != nil || n == 0 {
		return res, err
	}
	for _, x := range below.all {
		if _, err := tx.Exec(`INSERT INTO carries(id, kind, name) VALUES(?, ?, ?)`, id, x.kind, x.name); err != nil {
			return nil, err
		}
	}
	return res, nil
}

// Stop is a stop of runs as one write, asked by ref. In one hold of the queue's lock
// the ons of automation go off, for a removal of one, record writes the stop and the
// ends of the runs it reaches in control's record, all at once, and what carries the
// runs it answers is stopped (stopTx); the queue commits last. So nothing starts, ends
// or is stopped by another in between, and work asked for after it is refused
// (runsFor). Should control stop between the two commits, the record holds the stop,
// and the reactor does it again from there: it is safe to repeat.
func (q *Queue) Stop(team, ref, automation string, record func() (runs []string, err error)) error {
	q.watchMu.Lock()
	defer q.watchMu.Unlock()
	defer q.tell()
	return q.tx(func(tx *sql.Tx) error {
		if err := live(tx, team, []string{ref}); err != nil {
			return err
		}
		if automation != "" {
			if _, err := tx.Exec(`UPDATE ons SET off = ?, off_why = ? WHERE team = ? AND off IS NULL AND action IS NOT NULL AND json_extract(action, '$.automation') = ?`,
				nanos(q.now()), OnWithdrawn, team, automation); err != nil {
				return fmt.Errorf("queue: end an automation's ons: %w", err)
			}
		}
		runs, err := record()
		if err != nil {
			return err
		}
		return stopTx(tx, team, carryRun, runs, OnRunStopped, q.now())
	})
}

// stopTx stops what carries one of names, of kind, in the write that ends them: its
// ons fire no more, for why; its jobs that wait end, one a runner has taken and not
// started never starts its work (Start says so), and its turns and commands at work
// are told to stop. Whether the run it is below still goes on is not asked.
//
// Other work a runner has started, such as an apply, finishes: cut off in the
// middle it could leave the person's folder half written.
func stopTx(tx *sql.Tx, team, kind string, names []string, why string, at time.Time) error {
	now, list := nanos(at), jsonList(names)
	if _, err := tx.Exec(stopOnsSQL, now, why, kind, list, team); err != nil {
		return fmt.Errorf("queue: end the ons of work: %w", err)
	}
	ids, err := column(tx, openWorkSQL, kind, list, team)
	if err != nil {
		return err
	}
	for _, id := range ids {
		err := cancelTx(tx, team, id, now)
		if errors.Is(err, ErrClaimed) {
			// A turn beside it is reading it. Should that turn let it go, it ends
			// there (settleClaims).
			_, err = tx.Exec(`UPDATE jobs SET cancel = 1, updated = ? WHERE id = ?`, now, id)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

const (
	stopOnsSQL = `UPDATE ons SET off = ?, off_why = ? WHERE id IN (SELECT id FROM carries WHERE kind = ? AND name IN (SELECT value FROM json_each(?))) AND +team = ? AND off IS NULL`
	// openWorkSQL is the open jobs stopTx reaches, oldest first.
	openWorkSQL = `SELECT j.id FROM jobs j WHERE j.id IN (SELECT id FROM carries WHERE kind = ? AND name IN (SELECT value FROM json_each(?))) AND +j.team = ?
		AND (j.state IN ('queued', 'taken') OR j.state = 'running' AND j.kind IN ('turn', 'exec')) ORDER BY j.rowid`
)

func jsonList(names []string) string {
	b, _ := json.Marshal(names) // strings
	return string(b)
}

// KeyWork are the ids of the jobs the end of key id would stop now (revokeTx).
func (q *Queue) KeyWork(team, id string) ([]string, error) {
	keys, err := column(q.rd, keysBelowSQL, id, team)
	if err != nil {
		return nil, err
	}
	return column(q.rd, openWorkSQL, carryKey, jsonList(keys), team)
}

// column is the one text column query reads.
func column(db reader, query string, args ...any) (out []string, err error) {
	rows, err := db.Query(query, args...)
	if err != nil {
		return nil, fmt.Errorf("queue: read work: %w", err)
	}
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			rows.Close()
			return nil, fmt.Errorf("queue: read work: %w", err)
		}
		out = append(out, s)
	}
	if err := closeRows(rows); err != nil {
		return nil, fmt.Errorf("queue: read work: %w", err)
	}
	return out, nil
}
