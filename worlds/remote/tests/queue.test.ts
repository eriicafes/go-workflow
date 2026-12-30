import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { type Attributes, metrics } from "@opentelemetry/api";
import { createWorld, type RemoteWorld } from "@eriicafes/workflow-world-remote";
import { afterAll, beforeAll, describe, expect, onTestFinished, test } from "vitest";
import { eventually, startServer, ulid } from "./helpers.js";

// These tests drive a Go World that delivers its messages to an app with
// remoteworld.Executor, and the app's flow route served by the World's queue
// handler.
describe("against a Go World that delivers with remoteworld.Executor", () => {
	const token = "delivery-token";
	let stop: (() => void) | undefined;
	let app: Server | undefined;
	let world: RemoteWorld;
	let route: (request: Request) => Promise<Response> = async () => new Response(null, { status: 503 });
	const deliveries: { message: Record<string, unknown>; meta: Record<string, unknown> }[] = [];
	// answer returns the queue handler's result for a delivery of message.
	let answer: (message: Record<string, unknown>) => unknown = () => undefined;

	beforeAll(async () => {
		// The app serves the SDK's flow route with the World's queue handler.
		app = createServer(async (incoming, outgoing) => {
			const chunks: Buffer[] = [];
			for await (const chunk of incoming) chunks.push(chunk as Buffer);
			const headers = new Headers();
			for (const [name, value] of Object.entries(incoming.headers)) {
				if (typeof value === "string") headers.set(name, value);
			}
			const response = await route(new Request(`http://app${incoming.url}`, { method: incoming.method, headers, body: Buffer.concat(chunks) }));
			const responseHeaders: Record<string, string> = {};
			response.headers.forEach((value, name) => {
				responseHeaders[name] = value;
			});
			outgoing.writeHead(response.status, responseHeaders);
			outgoing.end(Buffer.from(await response.arrayBuffer()));
		});
		await new Promise<void>((resolve) => app!.listen(0, "127.0.0.1", resolve));
		const flowURL = `http://127.0.0.1:${(app.address() as AddressInfo).port}/.well-known/workflow/v1/flow`;

		const server = await startServer<{ url: string }>({ SERVER_REMOTE_URL: flowURL, WORKFLOW_REMOTE_TOKEN: token });
		stop = server.stop;
		world = await createWorld({ url: server.started.url, token });
		route = world.createQueueHandler("__wkf_workflow_", async (message, meta) => {
			deliveries.push({ message: message as Record<string, unknown>, meta: meta as Record<string, unknown> });
			return answer(message as Record<string, unknown>);
		});
	}, 300_000);

	afterAll(async () => {
		stop?.();
		await new Promise((resolve) => app?.close(resolve));
	});

	const deliveriesOf = (runId: string) => deliveries.filter((delivery) => delivery.message.runId === runId);

	test("declares that its queue handler authenticates deliveries", () => {
		expect(world.queueAuthMode).toBe("skip");
	});

	test("delivers the SDK message unchanged, and hands it off again for timeoutSeconds 0", async () => {
		const runId = `wrun_${ulid()}`;
		const message = { runId, traceCarrier: { traceparent: "00-abc" }, stepId: "step_1", stepInput: { input: new Uint8Array([1, 2, 3]) }, waitContinuation: { correlationId: "wait_1", attempt: 1 } };
		let handedOff = false;
		answer = (delivered) => {
			if (delivered.runId !== runId || handedOff) return undefined;
			handedOff = true;
			return { timeoutSeconds: 0 };
		};
		const { messageId } = await world.queue("__wkf_workflow_workflow//./workflows/a//a" as never, message as never);
		await eventually(async () => {
			if (deliveriesOf(runId).length < 2) throw new Error("waiting for the redelivery");
		});
		const [first, second] = deliveriesOf(runId);
		expect(first?.message).toEqual(message);
		expect(second?.message).toEqual(message);
		expect(first?.meta).toMatchObject({ queueName: "__wkf_workflow_workflow//./workflows/a//a", messageId, attempt: 1, deliveryCount: 1 });
		expect(first?.meta.createdAt).toBeInstanceOf(Date);
		// A handoff is not an attempt.
		expect(second?.meta).toMatchObject({ messageId, attempt: 1, deliveryCount: 2 });
		await new Promise((resolve) => setTimeout(resolve, 200));
		expect(deliveriesOf(runId)).toHaveLength(2);
	});

	// The Local World retries a failed delivery after 5s, as Vercel Queues does.
	test("retries a delivery whose handler throws", { timeout: 15_000 }, async () => {
		const runId = `wrun_${ulid()}`;
		let failed = false;
		answer = (delivered) => {
			if (delivered.runId !== runId || failed) return undefined;
			failed = true;
			throw new Error("not yet");
		};
		await world.queue("__wkf_workflow_workflow//./workflows/a//a" as never, { runId } as never);
		await eventually(async () => {
			if (deliveriesOf(runId).length < 2) throw new Error("waiting for the retry");
		}, 200);
		expect(deliveriesOf(runId)[1]?.meta).toMatchObject({ attempt: 2, deliveryCount: 2 });
	});

	test("delivers health checks to the app", async () => {
		answer = () => undefined;
		const correlationId = `probe_${ulid()}`;
		await world.queue("__wkf_workflow_health" as never, { __healthCheck: true, correlationId } as never);
		await eventually(async () => {
			if (!deliveries.some((delivery) => delivery.message.correlationId === correlationId)) throw new Error("waiting for the probe");
		});
		const probe = deliveries.find((delivery) => delivery.message.correlationId === correlationId);
		expect(probe?.message).toEqual({ __healthCheck: true, correlationId });
		expect(probe?.meta.queueName).toBe("__wkf_workflow_health");
	});

	test("refuses a delivery without the World's token or for another prefix", async () => {
		const refused: Attributes[] = [];
		metrics.setGlobalMeterProvider({
			getMeter: () => ({ createCounter: (name: string) => ({ add: (_: number, attributes: Attributes) => name === "workflow.queue.delivery.refused" && refused.push(attributes) }) }) as never,
		});
		onTestFinished(() => metrics.disable());
		const delivery = (headers: Record<string, string>) =>
			new Request("http://app/.well-known/workflow/v1/flow", {
				method: "POST",
				headers: { "Content-Type": "application/json", "x-vqs-queue-name": "__wkf_workflow_x", "x-vqs-message-id": "msg_x", "x-vqs-message-attempt": "1", ...headers },
				body: JSON.stringify({ runId: "wrun_x" }),
			});
		expect((await route(delivery({}))).status).toBe(401);
		expect((await route(delivery({ Authorization: "Bearer wrong-token-xx" }))).status).toBe(401);
		await eventually(async () => {
			if (refused.length < 2) throw new Error("waiting for the refusals to be counted");
		});
		expect(refused).toEqual([
			expect.objectContaining({ "http.route": "/.well-known/workflow/v1/flow", "workflow.queue.refusal_reason": "no-key" }),
			expect.objectContaining({ "http.route": "/.well-known/workflow/v1/flow", "workflow.queue.refusal_reason": "wrong-key" }),
		]);
		const other = await world.createQueueHandler("__other_", async () => undefined)(delivery({ Authorization: `Bearer ${token}` }));
		expect(other.status).toBe(400);
	});
});
