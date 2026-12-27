import { createHash } from "node:crypto";
import { AnalyticsEventSchema, AnalyticsHookSchema, AnalyticsRunSchema, EventSchema, type EventResult, HookSchema, StepSchema, WorkflowRunSchema } from "@workflow/world";
import { createWorld, type RemoteWorld } from "@eriicafes/workflow-world-remote";
import { afterAll, beforeAll, describe, expect, test } from "vitest";
import { eventually, startServer, text, ulid } from "./helpers.js";

// These tests drive a real Go RPC server, backed by a Local World that
// executes its deliveries, through the adapter with the calls the Workflow
// SDK's start, resumeHook, cancelRun and wakeUpRun make.
describe("against a Go RPC server", () => {
	let stop: (() => void) | undefined;
	let world: RemoteWorld;
	let names: { review: string; nap: string };

	beforeAll(async () => {
		// Payloads are stored uncompressed, so the tests read them as text.
		const server = await startServer<{ url: string; review: string; nap: string }>({ WORKFLOW_DISABLE_COMPRESSION: "1" });
		stop = server.stop;
		world = await createWorld({ url: server.started.url });
		names = { review: server.started.review, nap: server.started.nap };
	}, 300_000);

	afterAll(() => {
		stop?.();
	});

	// createEvent writes an event the way the SDK's runtime passes one.
	const createEvent = (runId: string, event: unknown, params?: unknown) =>
		(world.events.create as (runId: string, event: unknown, params?: unknown) => Promise<EventResult>)(runId, event, params);

	// traceCarrier is the trace context runs are started in.
	const traceCarrier = { traceparent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01" };

	// start creates a run and queues its first message at the same time, as
	// the SDK's start() does. A start hook's message is queued first.
	async function start(workflowName: string, input: string, options: { startHook?: { token: string }; create?: boolean } = {}) {
		const runId = `wrun_${ulid()}`;
		const deploymentId = await world.getDeploymentId();
		const creation = {
			deploymentId,
			workflowName,
			input: text(input),
			executionContext: { workflowCoreVersion: "5.7.1", features: { encryption: false }, traceCarrier },
			...(options.startHook ? { startHook: options.startHook } : {}),
		};
		const enqueue = () =>
			world.queue(`__wkf_workflow_${workflowName}` as never, { runId, traceCarrier: {}, runInput: { ...creation, specVersion: world.specVersion } } as never, { deploymentId, specVersion: world.specVersion });
		const create = () => createEvent(runId, { eventType: "run_created", specVersion: world.specVersion, eventData: creation }, { inBand: false });
		if (options.create === false) {
			await enqueue();
			return { runId };
		}
		if (options.startHook) {
			await enqueue();
			return { runId, created: await create() };
		}
		// Like the SDK's start, a run the queued message created first is
		// started, and its run_created event is read back.
		const [created] = await Promise.all([
			create().catch(async (error: unknown) => {
				if ((error as { name?: string }).name !== "EntityConflictError") throw error;
				const events = await world.events.list({ runId, pagination: { sortOrder: "asc" } } as never);
				const event = events.data.find((event) => event.eventType === "run_created");
				return { event, run: await world.runs.get(runId) } as EventResult;
			}),
			enqueue(),
		]);
		return { runId, created };
	}

	test("starts a run, resumes its hook once, and reads everything back through the SDK's schemas", async () => {
		expect(world.specVersion).toBe(11);
		expect(world.capabilities).toMatchObject({ inBandFence: true, hookResumeDedup: true, atomicStartHook: { active: true } });

		const token = `review-${ulid()}`;
		const { runId, created } = await start(names.review, `devl[[1],{"token":2},"${token}"]`);
		expect(created?.run?.runId).toBe(runId);
		expect(WorkflowRunSchema.safeParse(created?.run).error).toBeUndefined();
		expect(created?.run?.specVersion).toBe(11);
		expect(created?.run?.workflowName).toBe(names.review);
		expect(EventSchema.safeParse(created?.event).error).toBeUndefined();

		// The workflow opens its hook once its first delivery reaches it.
		const hook = await eventually(() => world.hooks.getByToken(token));
		expect(HookSchema.safeParse(hook).error).toBeUndefined();
		expect(hook).toMatchObject({ runId, token, ownerId: "", projectId: "", environment: "", resumeContext: { workflowName: names.review, runSpecVersion: 11, traceCarrier } });
		expect((await world.hooks.get(hook.hookId)).hookId).toBe(hook.hookId);
		const hooks = await world.hooks.list({ runId });
		expect(hooks.data.map((item) => HookSchema.safeParse(item).error)).toEqual([undefined]);

		// resumeHook writes the payload with its resume's ID and digest, then
		// wakes the run. A repeat of the resume records nothing more.
		const payload = text('devl[{"approved":1},true]');
		const resume = () =>
			createEvent(
				hook.runId,
				{ eventType: "hook_received", specVersion: 9, correlationId: hook.hookId, eventData: { token: hook.token, workflowName: hook.resumeContext?.workflowName, payload } } as never,
				{ inBand: false, resumeId: "resume_01", resumePayloadDigest: createHash("sha256").update(payload).digest("hex") } as never,
			);
		const received = await resume();
		expect(EventSchema.safeParse(received.event).error).toBeUndefined();
		expect((await resume()).event?.eventId).toBe(received.event?.eventId);
		await world.queue(`__wkf_workflow_${names.review}` as never, { runId, runSpecVersion: 11, wakeEventId: received.event?.eventId } as never, { deploymentId: hook.resumeContext?.deploymentId, specVersion: 11 });

		const run = await world.runs.waitForTerminalStatus!(runId, { timeoutMs: 20_000 });
		expect(WorkflowRunSchema.safeParse(run).error).toBeUndefined();
		expect(run.status).toBe("completed");
		expect(new TextDecoder().decode(run.output as Uint8Array)).toBe('devl[{"approved":1},true]');
		expect((await world.runs.list({ workflowName: names.review } as never)).data.some((item) => item.runId === runId)).toBe(true);

		const events = await world.events.list({ runId, pagination: { sortOrder: "asc" }, resolveData: "all", specVersion: 11 } as never);
		for (const event of events.data) {
			expect(EventSchema.safeParse(event).error, event.eventType).toBeUndefined();
			// The run's creation and start carry its spec version, and the core's other writes its own.
			expect(event.specVersion, event.eventType).toBe(event.eventType === "run_created" || event.eventType === "run_started" ? 11 : 9);
		}
		const types = events.data.map((event) => event.eventType);
		expect(types.slice(0, 2)).toEqual(["run_created", "run_started"]);
		expect(types.filter((type) => type === "hook_received")).toHaveLength(1);
		expect(types.at(-1)).toBe("run_completed");
		expect(events.snapshot?.seq).toBeGreaterThanOrEqual(events.data.length);
		// The resume names its workflow in the stored log.
		const stored = events.data.find((event) => event.eventType === "hook_received") as { eventData: Record<string, unknown>; resumeId?: string };
		expect(stored.eventData).toMatchObject({ token, workflowName: names.review, payload });
		expect(stored.resumeId).toBe("resume_01");
		expect((await world.events.get(runId, received.event!.eventId)).eventId).toBe(received.event?.eventId);
		expect((await world.events.listByCorrelationId({ runId, correlationId: hook.hookId })).data.length).toBeGreaterThan(0);
		expect((await world.steps.list({ runId })).data.map((step) => StepSchema.safeParse(step).error)).toEqual([]);

		expect(AnalyticsRunSchema.safeParse(await world.analytics!.runs.get(runId)).error).toBeUndefined();
		const analyticsEvents = await world.analytics!.events.list({ runId } as never);
		expect(analyticsEvents.data.length).toBeGreaterThan(0);
		for (const event of analyticsEvents.data) {
			expect(AnalyticsEventSchema.safeParse(event).error).toBeUndefined();
		}
		for (const item of (await world.analytics!.hooks.list({ runId } as never)).data) {
			expect(AnalyticsHookSchema.safeParse(item).error).toBeUndefined();
		}
	}, 60_000);

	test("creates the run from its first message when run_created never lands, and cancels it", async () => {
		const token = `review-${ulid()}`;
		const { runId } = await start(names.review, `devl[[1],{"token":2},"${token}"]`, { create: false });
		const hook = await eventually(() => world.hooks.getByToken(token));
		expect(hook.runId).toBe(runId);
		const run = await world.runs.get(runId, { resolveData: "none" });
		expect(run).toMatchObject({ status: "running", specVersion: 11, workflowName: names.review });

		// cancelRun writes run_cancelled out of band, then wakes the run.
		await createEvent(runId, { eventType: "run_cancelled", specVersion: 11 }, { inBand: false });
		await world.queue(`__wkf_workflow_${run.workflowName}` as never, { runId, requestedAt: new Date(), runSpecVersion: run.specVersion } as never, { deploymentId: run.deploymentId, specVersion: run.specVersion });
		const cancelled = await world.runs.waitForTerminalStatus!(runId, { timeoutMs: 20_000 });
		expect(cancelled.status).toBe("cancelled");
		expect(WorkflowRunSchema.safeParse(cancelled).error).toBeUndefined();
		// The hook of a finished run is gone, which the SDK reads by name.
		await expect(world.hooks.getByToken(token)).rejects.toMatchObject({ name: "HookNotFoundError" });
	}, 60_000);

	test("wakes a sleeping run through the waits its message names", async () => {
		const { runId } = await start(names.nap, "devl[[1],{}]");
		const wait = await eventually(async () => {
			const events = await world.events.list({ runId, pagination: { sortOrder: "asc" }, resolveData: "none" } as never);
			const created = events.data.find((event) => event.eventType === "wait_created");
			if (!created) throw new Error("no wait yet");
			return created as { correlationId: string; eventData: { resumeAt: Date } };
		});
		expect(wait.eventData.resumeAt).toBeInstanceOf(Date);
		const run = await world.runs.get(runId, { resolveData: "none" });
		await world.queue(`__wkf_workflow_${run.workflowName}` as never, { runId, runSpecVersion: run.specVersion, completeWaits: [wait.correlationId] } as never, { deploymentId: run.deploymentId, specVersion: run.specVersion });
		const woken = await world.runs.waitForTerminalStatus!(runId, { timeoutMs: 20_000 });
		expect(woken.status).toBe("completed");
		expect(new TextDecoder().decode(woken.output as Uint8Array)).toBe('devl["rested"]');
	}, 60_000);

	test("refuses a second start that names a held start hook token", async () => {
		const token = `review-${ulid()}`;
		const input = `devl[[1],{"token":2},"${token}"]`;
		const first = await start(names.review, input, { startHook: { token } });
		expect((first.created?.run as { startHook?: { token: string } }).startHook?.token).toBe(token);
		await expect(start(names.review, input, { startHook: { token } })).rejects.toMatchObject({ name: "HookConflictError", token, conflictingRunId: first.runId });
		// The run's start hook is the hook its workflow waits on.
		expect((await world.hooks.getByToken(token)).runId).toBe(first.runId);
	}, 60_000);

	test("serves the manifest of its workflows", async () => {
		const manifest = await world.getManifest!();
		const workflows = Object.values(manifest.workflows).flatMap((byName) => Object.values(byName).map((workflow) => workflow.workflowId));
		expect(workflows.sort()).toEqual([names.nap, names.review].sort());
	});

	test("reads a run's usage and its streams as chunks arrive", async () => {
		const { runId } = await start(names.nap, "devl[[1],{}]");
		await world.streams.write(runId, "out", text("a"));
		const reader = (await world.streams.get(runId, "out")).getReader();
		expect(new TextDecoder().decode((await reader.read()).value)).toBe("a");
		// A chunk written after the read starts reaches it without a new read.
		await world.streams.write(runId, "out", text("b"));
		expect(new TextDecoder().decode((await reader.read()).value)).toBe("b");
		await world.streams.close(runId, "out");
		expect((await reader.read()).done).toBe(true);

		const usage = await world.analytics!.usage!.getRun(runId);
		expect(usage).toMatchObject({ runId, workflowName: names.nap, inProgress: true });
		expect(usage.events).toBeGreaterThan(0);
		await expect(world.analytics!.usage!.getRun(`wrun_${ulid()}`)).rejects.toMatchObject({ name: "WorkflowRunNotFoundError" });
	}, 60_000);

	test("reports missing entities as the SDK's errors and queues a batch", async () => {
		await expect(world.runs.get(`wrun_${ulid()}`)).rejects.toMatchObject({ name: "WorkflowRunNotFoundError", status: 404 });
		await expect(world.hooks.getByToken("missing")).rejects.toMatchObject({ name: "HookNotFoundError" });
		const { runId } = await start(names.nap, "devl[[1],{}]");
		const results = await world.queueBatch(`__wkf_workflow_${names.nap}` as never, [
			{ message: { runId, runSpecVersion: 9 } as never },
			{ message: { runId, runSpecVersion: 9 } as never },
		]);
		expect(results).toHaveLength(2);
		expect(results.every((result) => typeof result.messageId === "string" && result.error === undefined)).toBe(true);
	}, 60_000);
});
