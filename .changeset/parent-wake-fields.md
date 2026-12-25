---
"go-workflow": patch
---

Hand the core a hook's Node.js version and trace context, so the wake of a parent's child-run completion hook carries the trace context, the committed event and the resume's timing as the Workflow SDK sends them.
