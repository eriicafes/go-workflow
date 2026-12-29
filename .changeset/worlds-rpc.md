---
"go-workflow": minor
---

Move the World RPC to `worlds/rpc`, where `rpc.NewServer` and `rpc.NewClient` replace `worlds.HTTPHandler`, `RPCHandler` and `NewHTTPClient`, and add `worlds.SpecOf`, `worlds.NewDirectStreamWriteSession` and `worlds.ErrStreamWriterDone`.
