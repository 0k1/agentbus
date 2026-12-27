package queue

// The turns of an automation's run (api/reactor.go). A step's turn is made as
// any asked turn is (Asked), under a key fixed by the run and the step, so one
// step never starts two; its job names the step (Links.Step), which is how the
// turn is found again from the step, and the step from the turn. The run
// itself is control's record's, and nothing of it is kept here.

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
)

// Step is a step of a run of an automation, as a job names it.
type Step struct {
	Automation string `json:"automation"`
	Run        string `json:"run"`
	Step       string `json:"step"`
}

// StepAsk is the step a turn is asked for by. Open is asked in the job's own
// write, and its error makes no job: ErrRunEnded once the run has ended. A run
// is stopped under the same lock (WithLive), so of a stop and a step's turn
// one is always first, and a stopped run is never left with a turn nobody
// stops.
type StepAsk struct {
	Step
	Open func() error
}

// ErrRunEnded: the run has ended, so its step starts no turn; or it was stopped,
// and no turn below its steps starts one.
var ErrRunEnded = errors.New("queue: the automation's run has ended")

// StepScope is the scope of the idempotency keys of run's steps (Asked.Scope).
// No caller's scope is one.
func StepScope(run string) string { return "run/" + run }

// RunStopped says whether a run of an automation was stopped, from control's
// record.
type RunStopped func(run string) (bool, error)

// ReadRunStoppedWith sets how the queue reads that a run was stopped. Without
// it no turn is refused for one.
func (q *Queue) ReadRunStoppedWith(r RunStopped) { q.runStopped = r }

// StopRun stops every turn below the steps of run that has not ended, at any
// depth: the steps' own, those they asked for, those that heard a result for
// one of them, and so on (stepsAbove). The run is stopped in the record first,
// so none is made after this (refuseStopped). It is safe to repeat, and says
// ErrClaimed when a message of one is being given to a working turn just now:
// ask again, and it has gone with that turn or is stopped as its own. The rest
// are stopped all the same.
//
// It stops turns, and commands, which are as good as turns. A fresh preview
// (GET .../changes?fresh=true) one of them asked for may finish: it is a
// bounded read, and it changes nothing.
func (q *Queue) StopRun(team, run string) error {
	held := false
	err := q.tx(func(tx *sql.Tx) error {
		held = false
		var from sql.NullInt64
		if err := tx.QueryRow(firstOfRunSQL, team, StepScope(run)).Scan(&from); err != nil {
			return fmt.Errorf("queue: read a run's turns: %w", err)
		}
		if !from.Valid {
			return nil // it started none
		}
		rows, err := tx.Query(openTurnsSQL, team, from.Int64)
		if err != nil {
			return fmt.Errorf("queue: read open turns: %w", err)
		}
		type open struct{ id, links string }
		var all []open
		for rows.Next() {
			var o open
			if err := rows.Scan(&o.id, &o.links); err != nil {
				rows.Close()
				return fmt.Errorf("queue: read open turns: %w", err)
			}
			all = append(all, o)
		}
		if err := closeRows(rows); err != nil {
			return fmt.Errorf("queue: read open turns: %w", err)
		}
		for _, o := range all {
			var l Links
			if err := json.Unmarshal([]byte(o.links), &l); err != nil {
				return fmt.Errorf("queue: read job links: %w", err)
			}
			runs, err := stepsAbove(tx, team, l, from.Int64)
			if err != nil {
				return err
			}
			if !slices.Contains(runs, run) {
				continue
			}
			if err := cancelTx(tx, team, o.id, nanos(q.now())); errors.Is(err, ErrClaimed) {
				held = true
			} else if err != nil {
				return err
			}
		}
		return nil
	})
	if err == nil && held {
		return ErrClaimed
	}
	return err
}

// refuseStopped is ErrRunEnded for a turn with links l below a step of a run
// that was stopped. It is asked in the write that makes the turn, and a run is
// stopped under the same lock, so of a stop and a turn one is always first: the
// turn is refused, or StopRun finds it.
func (q *Queue) refuseStopped(tx *sql.Tx, team string, l Links) error {
	if q.runStopped == nil {
		return nil
	}
	var from sql.NullInt64
	if err := tx.QueryRow(firstStepSQL, team).Scan(&from); err != nil {
		return fmt.Errorf("queue: read the steps' turns: %w", err)
	}
	if !from.Valid {
		return nil // no automation ever started a turn here
	}
	runs, err := stepsAbove(tx, team, l, from.Int64)
	if err != nil {
		return err
	}
	for _, run := range runs {
		if stopped, err := q.runStopped(run); err != nil {
			return err
		} else if stopped {
			return ErrRunEnded
		}
	}
	return nil
}

// firstOfRunSQL and firstStepSQL are the oldest turn a step of one run, or of
// any, started: no turn older than it is below one, so no walk goes past it.
const (
	firstOfRunSQL = `SELECT MIN(rowid) FROM jobs INDEXED BY jobs_scoped_key WHERE team = ? AND idem_scope = ? AND idem_key IS NOT NULL`
	firstStepSQL  = `SELECT MIN(rowid) FROM jobs INDEXED BY jobs_steps WHERE team = ? AND json_extract(links, '$.step') IS NOT NULL`
	openTurnsSQL  = `SELECT id, links FROM jobs INDEXED BY jobs_queue
		WHERE team = ? AND state IN ('queued', 'taken', 'running') AND kind IN ('turn', 'exec') AND rowid >= ?`
)

// stepsAbove are the runs whose steps a turn with links l is below, its own
// step's among them. It goes up the links each job records of who caused it:
// the turn that asked (Chain.By), the maker of the on that delivered it a
// result (MadeBy) or of the timer that started it (Fired), and the turn it goes
// on with (Retry). The turn whose result it hears (ResultOf) is none of them: a
// session that only watches a step's is not below it. Jobs older than rowid
// from are not read. Each link is one indexed point read, as keyOf's are.
func stepsAbove(db rowReader, team string, l Links, from int64) (runs []string, err error) {
	seen := map[string]bool{}
	todo := []Links{l}
	for len(todo) > 0 {
		at := todo[0]
		todo = todo[1:]
		if s := at.Step; s != nil && !slices.Contains(runs, s.Run) {
			runs = append(runs, s.Run)
		}
		up := []string{at.AskedBy(), at.MadeBy}
		if at.Retry != nil {
			up = append(up, at.Retry.Of)
		}
		if at.Fired != nil {
			var maker sql.NullString
			err := db.QueryRow(`SELECT json_extract(maker, '$.turn') FROM ons WHERE id = ? AND team = ?`, at.Fired.On, team).Scan(&maker)
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return nil, fmt.Errorf("queue: read a timer's maker: %w", err)
			}
			up = append(up, maker.String)
		}
		for _, turn := range up {
			if turn == "" || seen[turn] {
				continue
			}
			seen[turn] = true
			var raw string
			err := db.QueryRow(`SELECT links FROM jobs WHERE turn = ? AND team = ? AND rowid >= ?`, turn, team, from).Scan(&raw)
			if errors.Is(err, sql.ErrNoRows) {
				continue // an API key (MadeBy), or older than every step's turn
			}
			if err != nil {
				return nil, fmt.Errorf("queue: read job: %w", err)
			}
			var links Links
			if err := json.Unmarshal([]byte(raw), &links); err != nil {
				return nil, fmt.Errorf("queue: read job links: %w", err)
			}
			todo = append(todo, links)
		}
	}
	return runs, nil
}

// StepTurn is the turn job step s started, found by the key its call carried
// (idem, in StepScope): the turn that goes on with it when its vendor could
// not be reached (retry.go). found is false when it started none.
func (q *Queue) StepTurn(team string, s Step, idem string) (j Job, found bool, err error) {
	var id string
	err = q.rd.QueryRow(`SELECT COALESCE((SELECT c.id FROM jobs c INDEXED BY jobs_session
			WHERE c.session = f.session AND c.team = f.team AND c.kind = f.kind AND json_extract(c.links, '$.retry.first') = f.turn
			ORDER BY c.rowid DESC LIMIT 1), f.id)
		FROM jobs f WHERE f.team = ? AND f.idem_scope = ? AND f.idem_key = ?`, team, StepScope(s.Run), idem).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return Job{}, false, nil
	}
	if err != nil {
		return Job{}, false, fmt.Errorf("queue: read a step's turn: %w", err)
	}
	j, err = q.Get(team, id)
	return j, err == nil, err
}

// LastReply is the last reply of turn job j, as the record holds it.
func (q *Queue) LastReply(j Job) (string, error) { return q.replyOf(j) }

// RunResult is a run's result on its way to the session whose turn started it.
type RunResult struct {
	Automation, Run string
	// Maker is the turn that started the run, and its session.
	Maker Maker
	// Prompt is the notice.
	Prompt string
}

// DeliverRun queues the turn that carries r to its session, on the agent of
// the session, once: a second call finds the first's turn. why says that it
// never will be delivered. A full queue is ErrFull, to try again later. to and
// agent are FireOns'.
func (q *Queue) DeliverRun(team string, r RunResult, to func(session string) (DeliverTo, bool, error), agent AgentOf) (why string, err error) {
	key := ResultKey("automation", r.Run, r.Maker.Session)
	// Made before, by a call whose end was not recorded: whatever has changed
	// since, such as the session's agent, it is that delivery.
	if made, err := q.HasAskedKey(team, Asked{Key: key}); err != nil || made {
		return "", err
	}
	d := delivery{key: key, prompt: r.Prompt,
		of: ResultOf{Kind: ResultAutomation, Automation: r.Automation, Run: r.Run}}
	_, why, err = q.deliver(team, r.Maker.Session, r.Maker, d, to, agent, nil)
	return why, err
}

// ResultAutomation is ResultOf.Kind of a run's result.
const ResultAutomation = "automation"
