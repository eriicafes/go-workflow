import { defineConfig } from "vitest/config";

export default defineConfig({
	test: {
		include: ["worlds/remote/tests/*.test.ts"],
		exclude: ["**/node_modules/**"],
	},
});
