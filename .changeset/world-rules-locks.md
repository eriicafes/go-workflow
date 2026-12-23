---
"go-workflow": patch
---

The local, Postgres and AWS Worlds run lock ticks through the World rules and release what an ended run holds past `Config.MaxRunEndRecords` in transactions of their own; the AWS World bounds lock waiters, lock concurrency and a run end's records by default.
