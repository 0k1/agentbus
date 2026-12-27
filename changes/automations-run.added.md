- **Automations.** An automation is a file of steps, each one call of one tool,
  run in the order written: `POST /api/v0/automations` adds one, with `dry_run`
  to see its plan first, and `POST /api/v0/automations/{name}/runs` runs it. A
  step reads what an earlier one ended with. Each step's call is made with the
  key of whoever started the run, a run goes on where it was after a restart,
  and its result comes back once to the session whose turn started it. Stopping
  a run stops everything made below its steps, at any depth: turns, waiting jobs,
  timers and other ons, and runs. A schedule and an event
  come later.
