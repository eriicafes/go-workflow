---
"go-workflow": minor
---

`worlds.HTTPHandler` serves the world-remote protocol, which `@workflow/world-remote` speaks, and the `world-http` npm package is removed. RPC keys are lowerCamel, `client.spec` is replaced by the `world.spec` handshake, `events.listByCorrelationID` is renamed `events.listByCorrelationId`, and the handler adds `analytics.usage.getRun` (`worlds.RunUsage`), `client.manifest` (`worlds.WithManifest`, `worlds.RunnerManifest`) and a streaming read route (`worlds.StreamReadHandler`). `workflowdev.Web` sets `WORKFLOW_TARGET_WORLD=@workflow/world-remote` and `WORKFLOW_REMOTE_URL`.
