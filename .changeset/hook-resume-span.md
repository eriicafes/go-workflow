---
"go-workflow": minor
---

`ResumeHook` and webhook requests run in a `hook.resume` span linked to the trace the hook's run was started in, and `HookResumeContext` carries the run's `TraceCarrier`.
