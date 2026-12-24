---
"go-workflow": patch
---

Native core instances start at 448 KiB instead of 1.2 MiB. A delivery makes a lone World call inline, and no longer reads the run again after its run_started creates it.
