- **A tool can be a package:** a name, a description, its inputs and one call on
  the API, in one small file. `agentbus packages check` checks it, and
  `POST /api/v0/tools` with `from` adds it. It makes its call with the caller's
  own key.
- `ask_agent` is now such a package. It takes the agent's name as well as its
  id, and its answer always names the workspace. `report` sent with `session`
  is now refused: a session you continue reports as it was opened to.
- `POST /api/v0/turns` answers with the turn's `workspace`.
