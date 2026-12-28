- **`run_command` runs on your session's own files**, once the turn that called
  it has ended, and makes no copy of them. What it writes is there for later
  turns. The session's next turns still run beside it, and may edit the files
  under it: run a gate in a copy of them, or leave them alone until it ends. A
  second command on the same files waits for the first. Its answer names the
  turn in `turn`; `command` is gone.
- **A command keeps no list of changed files of its own.** What it wrote in a copy
  is in the changes of the next turn, and an apply takes it from then on. Until
  then the copy is not put away. A person's `!` line lists its changes as before.
- **An update never drops work no turn recorded**, such as a command's or that of a
  turn whose runner was lost: it saves the copy as it stands first.
- **An update that stops part way loses nothing.** The next update or turn finishes
  it, and records its conflicts too. A path it cannot write, such as a nested
  repository in the way, is left as it is and named, and an apply refuses it.
  Until it is recorded, nothing of the workspace is applied (409).
- **A file your folder stops ignoring is not applied by itself.** When the copy
  holds one, such as a log, the update names it, and an apply refuses it until a
  turn changes it. An update that would name more than 200 is refused.
- **An apply with nothing to apply says when a command's work is still unrecorded**
  (409), and so does a preview. The next turn records it.
- **One call runs a command:** `POST /api/v0/turns` with `command` in place of
  `agent` and `prompt`. `run_command` is a tool package over that call.
