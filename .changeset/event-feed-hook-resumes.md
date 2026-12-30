---
"go-workflow": patch
---

Event feeds of the Postgres, Local and AWS Worlds end at a hook resume and never skip an event still committing, and the Postgres World keeps half of its workers free of them.
