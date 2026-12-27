- **A command acts with its caller's key.** `run_command` and a turn on `shell`
  have no key of their own now, so a command can do nothing its caller could not.
  It stays in its caller's box. Lines on `Agent::shell` match nothing: use
  `runCommand` and `runShell`.
