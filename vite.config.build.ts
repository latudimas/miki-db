import { defineConfig } from "vitest/config";

export default defineConfig({
  build: {
    outDir: "dist",
    emptyOutDir: false,
    target: "es2024",
    lib: {
      entry: {
        index: "src/index.ts",
        worker: "src/storage/worker-entry.ts",
      },
      formats: ["es"],
    },
    rolldownOptions: {
      external: (id: string) => id === "effect" || id.startsWith("effect/"),
    },
  },
});
