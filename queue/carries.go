package queue

// The runs of automations work is below. A job, an on and a run carry them from
// the moment they are made, taken from what caused them, and nothing changes
// them after: as a process is born into its parent's cgroup, and a Temporal
// child workflow keeps its parent and its root. So to stop a run is to stop what
// carries it, found by an index, and work asked for after the stop is refused by
// what it would carry itself. Nothing walks from one job to the next.
//
// One function says what new work carries (runsFor), and one writes it with the
// work (makeWork). Every INSERT of a job or an on goes through makeWork, and
// one function in api makes the start of a run, with what RunsFor answers. Who asks
// for work says what caused it once: a Maker and a By are made of a Cause (MakerOf, PersonBy,
// AgentBy), which nothing outside this package can take off them or put on
// later, and a Cause is made in api/authority.go alone (TestAllWorkCarriesItsRuns).
//
// Work of different runs never mixes in one turn. A message is a note only for a
// turn that carries the same runs (addSteer, noteLive), and a waiting continue is
// gone on with only by a later turn that does (retry.go). It holds for the
// person's message to a turn of a run too: it would end with the run, unheard,
// and the step's result would be the person's as well as the file's.
//
// Beside its runs, work carries via: the names of the automations on the way to
// it, by the same function, in the same write. An automation starts neither by an
// event nor as a step for work that has it in via (ErrCircle), so no two follow
// each other round. via goes further than the runs do: work that follows a turn
// without being below it, such as a turn that hears its result and a run its end
// starts, has the turn's via and none of its runs (Cause.After). So a stop of a
// run never reaches what only follows it, and the circle is still seen.
//
// Control's own work on its machines (a put-away, an archive's removal) is
// caused by no turn and carries none, so a stop never keeps a copy from being
// put away.

import (
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
)

// The runs of work id: a job, by its id and not its turn's, or an on. A run's
// own are in the event of its start (event.Automation.Runs).
const carriesSchema = `
CREATE TABLE IF NOT EXISTS carries (
	id  TEXT NOT NULL,
	run TEXT NOT NULL,
	PRIMARY KEY (id, run)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS carries_run ON carries(run);
CREATE TABLE IF NOT EXISTS carries_via (
	id         TEXT NOT NULL,
	automation TEXT NOT NULL,
	PRIMARY KEY (id, automation)
) WITHOUT ROWID;
`

// Cause is what caused new work: turns, ons, and the runs a step of one is asked
// in, with their via. After are turns it only follows: it takes their via and
// none of their runs. A turn that is none ("", or an API key's id) adds nothing.
type Cause struct{ Turns, Ons, Runs, Via, After []string }

func (m Maker) cause() Cause { return m.from.and(Cause{Turns: []string{m.Turn}}) }

// and is c and d.
func (c Cause) and(d Cause) Cause {
	return Cause{Turns: slices.Concat(c.Turns, d.Turns), Ons: slices.Concat(c.Ons, d.Ons), Runs: slices.Concat(c.Runs, d.Runs),
		Via: slices.Concat(c.Via, d.Via), After: slices.Concat(c.After, d.After)}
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

// carried is what new work carries, as only runsFor gives it: the runs it is
// below, and its via.
type carried struct {
	runs, via []string // in order, each once
	read      bool
}

// runsKey is the runs as one word, as runsOf reads them.
func (c carried) runsKey() string { return strings.Join(c.runs, " ") }

// key is the runs and the via as one word, as carriesOf reads them.
func (c carried) key() string { return c.runsKey() + "|" + strings.Join(c.via, " ") }

// carriesOf is all the work whose id is the SQL id carries, as one word: two
// jobs that differ in it never mix in one turn.
func carriesOf(id string) string {
	return `(` + runsOf(id) + ` || '|' || COALESCE((SELECT group_concat(automation, ' ' ORDER BY automation) FROM carries_via WHERE id = ` + id + `), ''))`
}

// runsOf is the runs of the work whose id is the SQL id, as one word.
func runsOf(id string) string {
	return `COALESCE((SELECT group_concat(run, ' ' ORDER BY run) FROM carries WHERE id = ` + id + `), '')`
}

// runsFor is what work caused by c carries, or ErrRunEnded when one of those
// runs was stopped, or a KeyEnded when a key one belongs to has ended. It is asked in the write that makes the work, and a run is
// stopped under the same lock, so of the two one is always first: the work is
// refused, or StopRun finds it.
func (q *Queue) runsFor(db reader, team string, c Cause) (carried, error) {
	runs, via := slices.Clone(c.Runs), slices.Clone(c.Via)
	for _, by := range []struct {
		query string
		refs  []string
		after bool
	}{{turnRunsSQL, c.Turns, false}, {onRunsSQL, c.Ons, false}, {turnRunsSQL, c.After, true}} {
		for _, ref := range by.refs {
			if ref == "" {
				continue
			}
			moreRuns, moreVia, err := carriedOf(db, by.query, ref, team)
			if err != nil {
				return carried{}, err
			}
			if via = append(via, moreVia...); !by.after {
				runs = append(runs, moreRuns...)
			}
		}
	}
	slices.Sort(runs)
	slices.Sort(via)
	runs, via = slices.Compact(runs), slices.Compact(via)
	for _, run := range runs {
		if q.runStopped == nil {
			break
		}
		if stopped, err := q.runStopped(run); err != nil {
			return carried{}, err
		} else if stopped {
			return carried{}, ErrRunEnded
		}
	}
	if err := q.runsLive(db, team, runs); err != nil {
		return carried{}, err
	}
	return carried{runs: runs, via: via, read: true}, nil
}

// What a turn's job and an on carry: each run (0) and each automation (1).
const (
	turnRunsSQL = `SELECT 0, c.run FROM jobs j CROSS JOIN carries c ON c.id = j.id WHERE j.turn = ?1 AND j.team = ?2
		UNION ALL SELECT 1, v.automation FROM jobs j CROSS JOIN carries_via v ON v.id = j.id WHERE j.turn = ?1 AND j.team = ?2`
	onRunsSQL = `SELECT 0, c.run FROM ons o CROSS JOIN carries c ON c.id = o.id WHERE o.id = ?1 AND o.team = ?2
		UNION ALL SELECT 1, v.automation FROM ons o CROSS JOIN carries_via v ON v.id = o.id WHERE o.id = ?1 AND o.team = ?2`
)

// carriedOf reads one of them.
func carriedOf(db reader, query string, args ...any) (runs, via []string, err error) {
	rows, err := db.Query(query, args...)
	if err != nil {
		return nil, nil, fmt.Errorf("queue: read work: %w", err)
	}
	for rows.Next() {
		var automation bool
		var s string
		if err := rows.Scan(&automation, &s); err != nil {
			rows.Close()
			return nil, nil, fmt.Errorf("queue: read work: %w", err)
		}
		if automation {
			via = append(via, s)
		} else {
			runs = append(runs, s)
		}
	}
	if err := closeRows(rows); err != nil {
		return nil, nil, fmt.Errorf("queue: read work: %w", err)
	}
	return runs, via, nil
}

// ErrCircle: the automation is on the way to the work it would start for.
var ErrCircle = errors.New("queue: the automation is on the way to this work")

// RunsFor is runsFor for a run about to start, which control's record keeps, and
// for a caller a due timer asks as. keys are those the new run belongs to, which
// must be live too. It may be asked inside WithLive.
func (q *Queue) RunsFor(team string, c Cause, keys ...string) (runs, via []string, err error) {
	if err := live(q.rd, team, keys); err != nil {
		return nil, nil, err
	}
	below, err := q.runsFor(q.rd, team, c)
	return below.runs, below.via, err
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
	for _, run := range below.runs {
		if _, err := tx.Exec(`INSERT INTO carries(id, run) VALUES(?, ?)`, id, run); err != nil {
			return nil, err
		}
	}
	for _, automation := range below.via {
		if _, err := tx.Exec(`INSERT INTO carries_via(id, automation) VALUES(?, ?)`, id, automation); err != nil {
			return nil, err
		}
	}
	return res, nil
}

// StopRun stops what carries run: its ons fire no more, its jobs that wait end,
// one a runner has taken and not started never starts its work (Start says so),
// and its turns and commands at work are told to stop. The run is stopped in the
// record first, so nothing that carries it is made after this (runsFor). It is
// safe to repeat.
//
// Other work a runner has started, such as an apply, finishes: cut off in the
// middle it could leave the person's folder half written.
func (q *Queue) StopRun(team, run string) error {
	q.watchMu.Lock()
	defer q.watchMu.Unlock()
	defer q.tell()
	return q.tx(func(tx *sql.Tx) error {
		now := nanos(q.now())
		if _, err := tx.Exec(stopOnsSQL, now, OnRunStopped, run, team); err != nil {
			return fmt.Errorf("queue: end a run's ons: %w", err)
		}
		ids, err := column(tx, openWorkSQL, run, team)
		if err != nil {
			return err
		}
		for _, id := range ids {
			err := cancelTx(tx, team, id, now)
			if errors.Is(err, ErrClaimed) {
				// A turn of the run is reading it. Should that turn let it go,
				// it ends there (settleClaims).
				_, err = tx.Exec(`UPDATE jobs SET cancel = 1, updated = ? WHERE id = ?`, now, id)
			}
			if err != nil {
				return err
			}
		}
		return nil
	})
}

const (
	stopOnsSQL = `UPDATE ons SET off = ?1, off_why = ?2 WHERE id IN (SELECT id FROM carries WHERE run = ?3) AND team = ?4 AND off IS NULL`
	// openWorkSQL is the open jobs of a run that a stop reaches, oldest first.
	openWorkSQL = `SELECT j.id FROM carries c CROSS JOIN jobs j ON j.id = c.id WHERE c.run = ? AND j.team = ?
		AND (j.state IN ('queued', 'taken') OR j.state = 'running' AND j.kind IN ('turn', 'exec')) ORDER BY j.rowid`
)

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
