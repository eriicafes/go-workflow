---
"go-workflow": patch
---

`worlds.UserStreamName` returns an error when the process has no native core instead of panicking; `worlds.MustUserStreamName` panics.
