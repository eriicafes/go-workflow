---
"go-workflow": minor
---

Move the World RPC to `worlds/rpc`, where `rpc.NewServer` and `rpc.NewClient` replace `worlds.HTTPHandler`, `RPCHandler` and `NewHTTPClient`, and `rpc.Version` replaces `worlds.RPCVersion`; they speak the World Remote protocol, which earlier servers and clients don't.
