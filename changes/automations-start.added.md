- **Automations start on a schedule or an event.** `on.schedule` takes `every`,
  or `cron` with `timezone`; `on.event` starts a run when a turn ends, filtered
  by agent, session or the automation that asked. `with` gives the inputs as you
  add it. Such a run asks with a key of its own, made below yours with only the
  lines its steps need; the dry run shows them, and one you do not hold is
  refused. It ends with your key. A start while the last run works is skipped,
  and an automation never starts for work it is on the way to: `on.skipped` says
  why.
- **Automations: a step may run another automation, and keep its session.** The
  step ends when that run does, with its outputs, and a stop reaches it.
  `keep_session: true` has every run go on in the session the first one opened.
- **Agents find and run automations.** `GET /api/v0/automations?q=` lists those
  your key may run, and the tool package `run_automation` runs one.
- **A step that failed by itself says so in a run stopped after it**, with its
  reason.
