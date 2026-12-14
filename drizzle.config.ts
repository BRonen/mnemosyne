import { defineConfig } from "drizzle-kit";

// Actor-local SQLite only. Postgres migrations are in postgres/.
export default defineConfig({
  schema: "./src/server/processor-state/schema.ts",
  out: "./src/server/processor-state/migrations",
  dialect: "sqlite",
  driver: "durable-sqlite",
});
