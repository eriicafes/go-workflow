---
"go-workflow": minor
---

Each World serves its webhook route with `Webhook` and its deliveries with `Flow`, which replaces `vercelworld.Queue` and `awsworld.Queue`, and no longer has `HTTP`, `RPC` or `Config.HTTPPrefix`.
