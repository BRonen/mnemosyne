import { describe, it, expect } from "vitest";
import fc from "fast-check";
import { Schema } from "effect";
import {
  acquireAdmission,
  releaseAdmission,
  AdmissionState,
  LEASE_MS,
  type Resource,
} from "../src/server/query-engine/admission";
import { MemoryStorage, simulationOptions } from "./simulation";

const resources = ["database", "embedding"] as const;
const limits = { database: 3, embedding: 2, embeddingPerMinute: 5 };
const id = (n: number) => `00000000-0000-4000-8000-${n.toString(16).padStart(12, "0")}`;
const action = fc.record({
  kind: fc.constantFrom("acquire", "release", "restart", "advance"),
  resource: fc.constantFrom(...resources),
  id: fc.integer({ min: 0, max: 5 }),
  elapsed: fc.constantFrom(0, 1, 999, 60_000, 60_001),
  fault: fc.constantFrom("none", "before", "after"),
  stale: fc.boolean(),
});

describe("deterministic admission simulation", () => {
  it("preserves caps, rolling budgets and release fencing across generated transactions", async () => {
    await fc.assert(
      fc.asyncProperty(
        fc.array(action, { minLength: 1, maxLength: 150, size: "+2" }),
        async (actions) => {
          let now = 100_000;
          let serial = 1000;
          const freshToken = () => id(serial++);
          let fault = "none";
          const storage = new MemoryStorage(async (_label, commit) => {
            const fail = fault;
            fault = "none";
            if (fail === "before") throw new Error("not committed");
            const value = await commit();
            if (fail === "after") throw new Error("lost acknowledgement");
            return value;
          });
          // Independent ledger: outstanding grants and grant timestamps. Historical
          // tokens stay around to generate delayed releases after reuse and restart.
          const history: Array<{
            resource: Resource;
            id: string;
            expiresAt: number;
            instance: number;
            token: string;
          }> = [];
          const grants: Record<Resource, Map<string, { expiresAt: number; instance: number }>> = {
            database: new Map(),
            embedding: new Map(),
          };
          const starts: number[] = [];
          for (const command of actions) {
            for (const resource of resources)
              for (const [key, expiresAt] of grants[resource])
                if (expiresAt.expiresAt <= now) grants[resource].delete(key);
            const request = { resource: command.resource, id: id(command.id) };
            if (command.kind === "advance") now += command.elapsed;
            else if (command.kind === "restart") storage.restart();
            else if (command.kind === "acquire") {
              const existing = grants[request.resource].get(request.id);
              const permitted =
                existing !== undefined ||
                (grants[request.resource].size < limits[request.resource] &&
                  (request.resource !== "embedding" ||
                    starts.filter((t) => t > now - 60_000).length < limits.embeddingPerMinute));
              fault = command.fault;
              const result = await acquireAdmission(
                storage,
                request,
                limits,
                () => now,
                freshToken,
              ).catch(() => null);
              if (command.fault !== "none") expect(result).toBeNull();
              if (command.fault !== "before" && permitted) {
                const expiresAt = existing?.expiresAt ?? now + LEASE_MS;
                const instance = existing?.instance ?? history.length;
                grants[request.resource].set(request.id, { expiresAt, instance });
                if (existing === undefined && request.resource === "embedding") starts.push(now);
                const token = Schema.decodeUnknownSync(AdmissionState)(
                  await storage.get(request.resource),
                ).leases.find((lease) => lease.id === request.id)!.token!;
                if (existing === undefined)
                  expect(history.every((old) => old.token !== token)).toBe(true);
                history.push({ ...request, expiresAt, instance, token });
                if (result) expect(result).toEqual({ status: "granted", expiresAt, token });
              } else if (result) expect(result.status).toBe("waiting");
            } else {
              const candidates = history.filter(
                (t) => t.resource === request.resource && t.id === request.id,
              );
              const token = command.stale ? candidates[0] : candidates.at(-1);
              if (token) {
                fault = command.fault;
                await releaseAdmission(storage, token, () => now).catch(() => undefined);
                if (
                  command.fault !== "before" &&
                  grants[request.resource].get(request.id)?.instance === token.instance
                )
                  grants[request.resource].delete(request.id);
              }
            }
            for (const resource of resources) {
              const actual = Schema.decodeUnknownSync(AdmissionState)(
                (await storage.get(resource)) ?? { leases: [], starts: [] },
              );
              const live = actual.leases.filter((lease) => lease.expiresAt > now);
              const expected = [...grants[resource]]
                .filter(([, grant]) => grant.expiresAt > now)
                .map(([key, grant]) => [key, grant.expiresAt] as const);
              expect(live.length).toBeLessThanOrEqual(limits[resource]);
              expect(new Map(live.map((lease) => [lease.id, lease.expiresAt]))).toEqual(
                new Map(expected),
              );
              if (resource === "embedding")
                expect(actual.starts.filter((t) => t > now - 60_000)).toEqual(
                  starts.filter((t) => t > now - 60_000),
                );
            }
          }
          now += LEASE_MS + 1;
          const recovered = await acquireAdmission(
            storage,
            { resource: "embedding", id: id(99) },
            limits,
            () => now,
            freshToken,
          );
          expect(recovered.status).toBe("granted");
        },
      ),
      simulationOptions(0xadd17, 300),
    );
  });

  it("a delayed release cannot free a new acquisition of the same ID", async () => {
    await fc.assert(
      fc.asyncProperty(
        fc.constantFrom(...resources),
        fc.integer({ min: 0, max: 2 }),
        async (resource, elapsed) => {
          const storage = new MemoryStorage();
          let serial = 0;
          const freshToken = () => id(1000 + serial++);
          let now = 100_000;
          const request = { resource, id: id(0) };
          const first = await acquireAdmission(storage, request, limits, () => now, freshToken);
          expect(first.status).toBe("granted");
          if (first.status !== "granted") throw new Error("Expected permit");
          await releaseAdmission(storage, { ...request, ...first }, () => now);
          now += elapsed;
          const second = await acquireAdmission(storage, request, limits, () => now, freshToken);
          expect(second.status).toBe("granted");
          await releaseAdmission(storage, { ...request, ...first }, () => now);
          expect(
            Schema.decodeUnknownSync(AdmissionState)(await storage.get(resource)).leases,
          ).toHaveLength(1);
        },
      ),
      {
        ...simulationOptions(0xfe11ce, 50),
        examples: [
          ["database", 0],
          ["embedding", 0],
        ],
      },
    );
  });

  it("reads and releases legacy leases without allowing an old release to free a new token", async () => {
    const storage = new MemoryStorage();
    const request = { resource: "database", id: id(0) };
    const now = () => 100_000;
    const legacy = { ...request, expiresAt: 160_000 };
    await storage.put("database", {
      leases: [{ id: request.id, expiresAt: legacy.expiresAt }],
      starts: [],
    });
    expect(await acquireAdmission(storage, request, limits, now, () => "unused")).toEqual({
      status: "granted",
      expiresAt: legacy.expiresAt,
    });
    await releaseAdmission(storage, legacy, now);
    const fresh = await acquireAdmission(storage, request, limits, now, () => "fresh-token");
    await releaseAdmission(storage, legacy, now);
    expect(
      Schema.decodeUnknownSync(AdmissionState)(await storage.get("database")).leases,
    ).toHaveLength(1);
    await releaseAdmission(storage, { ...request, ...fresh }, now);
    expect(
      Schema.decodeUnknownSync(AdmissionState)(await storage.get("database")).leases,
    ).toHaveLength(0);
  });

  it("serializes concurrent grants despite reordered and lost acknowledgements", async () => {
    await fc.assert(
      fc.asyncProperty(
        fc.scheduler(),
        fc.array(fc.boolean(), { minLength: 16, maxLength: 32 }),
        async (scheduler, losses) => {
          let serial = 0;
          const freshToken = () => id(1000 + serial++);
          const storage = new MemoryStorage(async (label, commit) => {
            await scheduler.schedule(Promise.resolve(), `${label}:start`);
            const value = await commit();
            return scheduler.schedule(Promise.resolve(value), `${label}:reply`);
          });
          const requests = losses.map((lost, index) =>
            (async () => {
              const result = await acquireAdmission(
                storage,
                { resource: "database", id: id(index % 8) },
                limits,
                () => 100_000,
                freshToken,
              );
              if (lost) throw new Error("lost response");
              return result;
            })(),
          );
          await scheduler.waitFor(Promise.allSettled(requests));
          const state = Schema.decodeUnknownSync(AdmissionState)(await storage.get("database"));
          expect(state.leases).toHaveLength(3);
          expect(new Set(state.leases.map((lease) => lease.id)).size).toBe(3);
        },
      ),
      simulationOptions(0xc0111de, 100),
    );
  });
});
