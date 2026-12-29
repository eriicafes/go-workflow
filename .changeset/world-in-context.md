---
"go-workflow": minor
---

Remove `Client`: `workflow.NewContext` and `workflow.Middleware` take a World, and `ErrNoWorld` replaces `ErrNoClient`.
