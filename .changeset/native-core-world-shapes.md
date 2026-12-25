---
"go-workflow": patch
---

The runtime answers the native core's World calls in one batch per round, passes `worlds.Capabilities` (now the core's `protocol.Capabilities`) as declared, and names a World's features by its methods. Event data stores times as CBOR tag 1 times, as the core writes them.
