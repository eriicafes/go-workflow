---
"go-workflow": minor
---

The Vercel World settles a stream write whose connection dropped before the backend's answer as the Workflow SDK does: it sends the write again under the same writer and position when the backend deduplicates, and fails with the new `*StreamWriteOutcomeUnknownError` when it can't.
