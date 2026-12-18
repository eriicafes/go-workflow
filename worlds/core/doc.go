// Package core executes deliveries against a World through the Workflow SDK's
// native core (github.com/eriicafes/workflow-sdk-native/go/core). The native
// core decides how a delivery executes: it reads the run, makes the World
// calls, and records events. This package is its Go host and SDK: Runtime
// makes the World calls the native core asks for, runs the registered steps,
// and replays the registered workflows on an Execution, which turns the
// workflow's durable operations into the native core's commands and hands
// the runner the jobs of each activation in log order.
//
// World packages build one Runtime and hand each delivery their queue
// receives to their worlds.Executor with it. A worlds.RunnerSet executor
// calls Runtime.Execute with its runners.
package core
