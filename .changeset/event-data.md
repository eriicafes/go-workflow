---
"go-workflow": minor
---

Worlds store and return event data as CBOR, which `protocol.Marshal` and `protocol.Unmarshal` convert to and from the native core's types, such as `protocol.StepResultData`, in place of the `worlds.Data*` types.
