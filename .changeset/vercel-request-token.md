---
"go-workflow": minor
---

The Vercel World takes the OIDC token Vercel sends with a request, through its handlers, `workflow.Middleware` or the new `workflow.NewRequestContext`, or reads `VERCEL_OIDC_TOKEN_FILE`, in place of `Config.OIDCToken`, `OIDCTokenFromEnv` and `DefaultOIDCTokenEnv`.
