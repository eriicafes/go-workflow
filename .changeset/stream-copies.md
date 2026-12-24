---
"go-workflow": patch
---

Copy a run's stream into the run one of its readers is passed to, as the Workflow SDK pipes a `ReadableStream` into the run it crosses into: a `Start`'s arguments, from a client, a step or workflow code, a step's return value, a hook's payload sent with `ResumeHook`, and a run's value read with `Run.Value` in workflow code. A step returning a reader made with `ReaderFrom` pipes it into its run, and `ResumeHook` into the hook's run.
