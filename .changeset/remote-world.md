---
"go-workflow": minor
---

Add `worlds/remote`, a World another process serves with `worlds.HTTPHandler`, which `worlds.NewHTTPClient` calls as a `*worlds.HTTPClient`, with `remote.Queue` serving the app's flow route through `worlds.NewQueueHandler`.
