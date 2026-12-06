import { defineConfig } from "vitest/config";

// Vitest runs the Effect tests (`@effect/vitest`); `node --test` runs the rest (`test/*.test.ts`).
export default defineConfig({
  test: {
    include: ["test/effect/**/*.test.ts"],
  },
});
