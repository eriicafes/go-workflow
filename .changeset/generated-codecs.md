---
"go-workflow": patch
---

Worlds store and return event data as the CBOR the native core writes, with no JSON in between; `worlds.EventDataJSON` and `worlds.EventDataFromJSON` convert it at the Vercel and RPC edges.
