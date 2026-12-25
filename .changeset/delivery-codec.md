---
"go-workflow": patch
---

Hand the core the payload codec the environment chooses (`WORKFLOW_COMPRESSION_CODEC`, `WORKFLOW_DISABLE_COMPRESSION`), and no resume context for a hook stored without one, so the core reads its run as the Workflow SDK does.
