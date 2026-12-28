- **The first two automations come as packages.** `gap_scan` finds what your
  agents had to work around and files issues for it. `daily_prs_issues` goes
  over a repository's open pull requests and new issues each day. Each is added
  with `from`, once its agents and the GitHub integration are there.
- **Two agent packages for them:** `gap_scout`, whose key only reads turns and
  workspaces, and `steward`, whose key only reads GitHub and publishes issues
  and comments there. The Steward cannot merge, close, push or start an agent.
  With `forbid send` on its key it only reports.
