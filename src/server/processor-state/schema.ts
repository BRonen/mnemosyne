import { integer, sqliteTable, text } from "drizzle-orm/sqlite-core";
import type { Action } from "../../shared/processor";
import type { Machine } from "./machine";

export const processorMachine = sqliteTable("processor_machine", {
  id: integer("id").primaryKey(),
  value: text("value", { mode: "json" }).$type<Machine>().notNull(),
});
export const processorActions = sqliteTable("processor_actions", {
  id: text("id").primaryKey(),
  value: text("value", { mode: "json" }).$type<Action>().notNull(),
});
