---
"go-workflow": minor
---

`StreamWriteSession.Write` takes the writer's `chunkSeq`, and a remote stream write whose answer is lost is sent again and stored once on the AWS World, through the new `worlds.StreamWriteDeduper`, and fails with `*StreamWriteOutcomeUnknownError` on others.
