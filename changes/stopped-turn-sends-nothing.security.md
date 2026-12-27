- **A stopped turn sends nothing more out through AgentBus**, from the moment of
  the stop and not only once its agent has ended: no call of an integration, no
  git, and no model call that control relays.
- **Update your runners too.** The runner protocol is 22. On an older runner, a call
  of a server on that machine is refused and says to update. All else works.
