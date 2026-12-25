---
"go-workflow": patch
---

The local, Postgres and AWS Worlds are `worlds.Store`s: the native core decides their writes in sessions that read their records and return the commit inside one `Store.Transact`, a delivery's in its own session and a client's in a call session. Lock tick IDs and times, skipped events, `run_already_started` answers and run reclaims now come from the core alike on every World; an out-of-band write reports no `Allocated`, and a writer whose `EventCount` is under one is sent no skipped events, as the Workflow SDK's Worlds answer.
