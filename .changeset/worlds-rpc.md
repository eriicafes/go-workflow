---
"go-workflow": minor
---

Move the HTTP side of `worlds` to `worlds/rpc`: `HTTPHandler`, `RPCHandler`, `WebhookHandler`, the stream handlers, `HTTPClient`, `NewQueueHandler` and `RemoteExecutor`. Add `worlds.SpecOf` and `worlds.NewDirectStreamWriteSession`, and export `worlds.ErrStreamWriterDone`.
