// Shared helpers of the tests that drive a Go World through world-remote.
import { execFileSync, spawn } from "node:child_process";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";

// startServer builds and starts the Go RPC server in testdata/server with
// env, and returns the line of JSON it prints once it listens and a function
// that stops it.
export async function startServer<T>(env: Record<string, string>): Promise<{ started: T; stop: () => void }> {
	const root = fileURLToPath(new URL("../../..", import.meta.url));
	const directory = mkdtempSync(join(tmpdir(), "world-remote-"));
	const binary = join(directory, "server");
	execFileSync("go", ["build", "-o", binary, "./worlds/remote/testdata/server"], { cwd: root, stdio: "inherit" });
	const server = spawn(binary, { env: { ...process.env, ...env }, stdio: ["ignore", "pipe", "inherit"] });
	const line = await new Promise<string>((resolve, reject) => {
		createInterface({ input: server.stdout! }).once("line", resolve);
		server.once("exit", (code) => reject(new Error(`server exited with ${code}`)));
		server.once("error", reject);
	});
	return {
		started: JSON.parse(line) as T,
		stop: () => {
			server.kill();
			rmSync(directory, { recursive: true, force: true });
		},
	};
}

export function text(value: string): Uint8Array {
	return new TextEncoder().encode(value);
}

// ulid returns a new ULID, as the SDK mints a run ID from.
export function ulid(): string {
	const alphabet = "0123456789ABCDEFGHJKMNPQRSTVWXYZ";
	let time = Date.now();
	let value = "";
	for (let index = 0; index < 10; index++) {
		value = alphabet[time % 32] + value;
		time = Math.floor(time / 32);
	}
	for (let index = 0; index < 16; index++) {
		value += alphabet[Math.floor(Math.random() * 32)];
	}
	return value;
}

// eventually returns read's result once it stops failing, reading it every
// 50ms up to attempts more times.
export async function eventually<T>(read: () => Promise<T>, attempts = 100): Promise<T> {
	for (let attempt = 0; ; attempt++) {
		try {
			return await read();
		} catch (error) {
			if (attempt >= attempts) throw error;
			await new Promise((resolve) => setTimeout(resolve, 50));
		}
	}
}
