---
"go-workflow": patch
---

The Local World's waiting reads check the database's data version between this process's commits, and read again only when another process wrote.
