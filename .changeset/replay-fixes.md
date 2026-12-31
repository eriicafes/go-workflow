---
"go-workflow": patch
---

Runs in progress may replay differently: `WithDeadline` and `WithTimeout` keep to the replay clock, a cancelled timer stays cancelled, and a lock's slot counts as held until its release even when its result was never read.
