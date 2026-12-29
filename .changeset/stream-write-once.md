---
"go-workflow": minor
---

A stream write whose answer is lost is sent again only when the World stores it once, and otherwise fails with the new `*StreamWriteOutcomeUnknownError`.
