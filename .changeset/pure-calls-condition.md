---
"go-workflow": patch
---

Calls of the native core's pure functions wait for an instance on a condition, so a call in a `synctest` bubble no longer crashes on a channel made outside it.
