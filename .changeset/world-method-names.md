---
"go-workflow": minor
---

Rename `LatestDeploymentID` to `ResolveLatestDeploymentID`, `RegionRunID` to `CreateRunID`, which takes a context and returns an error, and `StreamWriteSession.CloseStream` to `Close`, as the SDK names them.
