import { playwright } from "@vitest/browser-playwright";
import { defineConfig } from "vitest/config";

const isCi = Boolean(
  (globalThis as { process?: { env?: Record<string, string | undefined> } }).process?.env?.CI,
);

const chromiumProvider = playwright(
  isCi
    ? {}
    : {
        launchOptions: {
          channel: "chrome",
        },
      },
);

const webkitProvider = playwright({
  persistentContext: true,
});

export default defineConfig({
  test: {
    passWithNoTests: true,
    projects: [
      {
        test: {
          name: "unit",
          environment: "node",
          include: ["test/unit/**/*.test.ts"],
        },
      },
      {
        test: {
          name: "bench",
          environment: "node",
          include: ["test/bench/**/*.bench.test.ts"],
        },
      },
      {
        test: {
          name: "browser",
          include: ["test/browser/**/*.test.ts"],
          browser: {
            enabled: true,
            headless: true,
            provider: chromiumProvider,
            instances: [{ browser: "chromium" }],
          },
        },
      },
      {
        test: {
          name: "browser-webkit",
          fileParallelism: false,
          include: ["test/browser/**/*.test.ts"],
          browser: {
            enabled: true,
            headless: true,
            provider: webkitProvider,
            instances: [{ browser: "webkit" }],
          },
        },
      },
    ],
  },
});
