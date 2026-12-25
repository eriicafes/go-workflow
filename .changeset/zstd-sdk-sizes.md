---
"go-workflow": patch
---

Compress payloads with the native core's host zstd, and entropy code the literals of blocks without matches, so payloads are stored at the Workflow SDK's size.
