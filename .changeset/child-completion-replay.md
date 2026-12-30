---
"go-workflow": patch
---

A run no longer fails with a replay divergence when a child it awaits ends while it reads its children's statuses.
