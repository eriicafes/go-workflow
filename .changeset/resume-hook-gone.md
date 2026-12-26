---
"go-workflow": patch
---

`ResumeHook` fails with a `*HookNotFoundError` for the hook's token and queues nothing when the World refuses the payload because the hook is gone or its run ended, as the Workflow SDK's `resumeHook` does.
