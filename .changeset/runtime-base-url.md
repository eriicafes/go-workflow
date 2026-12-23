---
"go-workflow": minor
---

Remove `BaseURL` from `worlds.World`: each World passes its base URL to its runtime with `core.WithBaseURL`. The Postgres World's base URL defaults to `http://localhost:$PORT`, and the AWS and remote Worlds require one.
