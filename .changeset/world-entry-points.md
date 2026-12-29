---
"go-workflow": minor
---

Worlds serve webhooks at the Workflow SDK's route with `Webhook`, deliveries with `Flow`, which replaces `vercelworld.Queue` and `awsworld.Queue`, and both with the local, Postgres and remote Worlds' `Handler`, and no longer have `HTTP`, `HTTPPrefix` or `RPC`.
