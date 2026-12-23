---
"go-workflow": patch
---

The Postgres World decides its event writes with the native core's World rules, reading and committing each decision in one transaction under locks on the records it read.
