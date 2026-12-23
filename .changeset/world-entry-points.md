---
"go-workflow": minor
---

Each World serves its RPC with `RPC(world, options...)` in place of `HTTP` and `RPC`, its webhook route with `Webhook`, and its deliveries with `Flow`, which replaces `vercelworld.Queue`, `awsworld.Queue` and `remoteworld.Queue`.
