---
"go-workflow": minor
---

Add the `workflow` command, which runs `go build`, `run`, `test` and the other build commands with the registration of the functions marked `//workflow:workflow`, `//workflow:step` or `//workflow:rollback`.
