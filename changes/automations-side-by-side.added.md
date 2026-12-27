- **Automations: steps side by side, and integration tools.**
  A step's `needs` names the steps that must have ended before it starts; with
  `needs: []` it starts at once, beside the others. When a step fails, those at
  work finish, and nothing more starts. A step may use an integration's tool,
  such as `github/list_pull_requests`: the call is made with the run's key,
  recorded as any integration call, and never sent twice.
