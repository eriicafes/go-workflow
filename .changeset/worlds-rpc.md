---
"go-workflow": minor
---

Move the World RPC to `worlds/rpc`: `rpc.Handler` serves a World's RPC and stream routes and `rpc.Client` calls it, replacing `worlds.HTTPHandler`, `RPCHandler`, the stream handlers and `HTTPClient`. Add `worlds.SpecOf` and `worlds.NewDirectStreamWriteSession`, and export `worlds.ErrStreamWriterDone`.
