---
"go-workflow": minor
---

Remove `BaseURL` from `worlds.World`: each World passes its base URL to its runtime with `worldkit.WithBaseURL`, and the AWS and remote Worlds require one.
