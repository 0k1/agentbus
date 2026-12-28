- **A word such as `credentials:` in one entry of an integration's answer no
  longer hides the entries after it.** In an answer that is JSON, such as a list
  of pull requests, AgentBus hides to the end of the string the word stands in,
  or the value of a field with such a name (#827). When the string ends with the
  word, all that follows is still hidden.
