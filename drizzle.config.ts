import { defineConfig } from "drizzle-kit";

// Actor-local SQLite only. D1's separately deployed migrations remain in migrations/.
export default defineConfig({
  schema: "./src/server/processor-state/schema.ts",
  out: "./src/server/processor-state/migrations",
  dialect: "sqlite",
  driver: "durable-sqlite",
});
