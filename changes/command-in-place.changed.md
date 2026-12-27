- **`run_command` runs on your session's own files**, once the turn that called
  it has ended, and makes no copy of them. What it writes is there for later
  turns. The session's next turns still run beside it, and may edit the files
  under it: run a gate in a copy of them, or leave them alone until it ends. A
  second command on the same files waits for the first. Its answer names the
  turn in `turn`; `command` is gone.
- **One call runs a command:** `POST /api/v0/turns` with `command` in place of
  `agent` and `prompt`. `run_command` is a tool package over that call.
