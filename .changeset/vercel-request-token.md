---
"go-workflow": minor
---

Add `workflow.NewRequestContext`. It, `workflow.Middleware` and the Vercel World's handlers take the OIDC token Vercel sends with a request, and the World also reads `VERCEL_OIDC_TOKEN_FILE`.
