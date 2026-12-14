import { describe, expect, it, vi } from "vitest";
import fc from "fast-check";
import { Effect, Layer, Schema } from "effect";
import { fixture, embedding } from "./fixture";
import { MemoryStorage, deterministicRuntime, simulationOptions } from "./simulation";
import {
  localOutbox,
  localDeletionState,
  Outbox,
  DeletionReader,
  DeletionWriter,
  PassageOwners,
  Batch,
  initialDeletion,
  StoredDeletion,
  type Deletion,
  type LeasedBatch,
} from "../src/server/query-engine/state";
import { Job, ServiceError } from "../src/server/query-engine/model";
import {
  ObjectStore,
  Documents,
  Vectors,
  Embeddings,
  KeywordIndex,
} from "../src/server/query-engine/services";
import { runTranscriptStep, applyIntent } from "../src/server/query-engine/processor";
import { deferredAt } from "../src/server/query-engine/admission";
import { search } from "../src/server/query-engine/search";
import {
  begin,
  enqueue,
  settle,
  fail,
  defer,
  Machine,
} from "../src/server/processor-state/machine";
import { jobKey } from "../src/server/query-engine/transcripts";
import { progressLayer } from "../src/server/query-engine/coordination";

type Fault = {
  at: number;
  label?: string;
  mode: "before" | "after" | "crashBefore" | "crashAfter" | "crashDelayed" | "capacity" | "delete";
};
const command = fc.record({
  kind: fc.constantFrom(
    "tick",
    "tick",
    "tick",
    "delete",
    "watch",
    "restart",
    "retry",
    "advance",
    "stale",
    "deliver",
  ),
  actor: fc.integer({ min: 0, max: 1 }),
  fault: fc.option(
    fc.record({
      at: fc.integer({ min: 0, max: 35 }),
      mode: fc.constantFrom<Fault["mode"]>(
        "before",
        "after",
        "crashBefore",
        "crashAfter",
        "crashDelayed",
        "capacity",
        "delete",
      ),
    }),
    { nil: undefined },
  ),
  elapsed: fc.constantFrom(0, 1, 60_000, 300_001, 3_600_001),
});

const world = async () => {
  const runtime = deterministicRuntime();
  const f = fixture();
  const texts = [0, 1].map(
    (i) =>
      `User: lifecycle${i}\n` +
      Array.from(
        { length: 90 },
        (_, n) =>
          `Developer ${i}: incident ${n} requires durable checkpoints and careful recovery.\n`,
      ).join(""),
  );
  const uploads = await Promise.all(texts.map((text) => f.upload(text)));
  const fenced = new Set<string>();
  const trace: string[] = [];
  const pending: Array<() => Promise<unknown>> = [];
  const deliver = async () => {
    while (pending.length) await pending.shift()!();
  };
  let inferenceCalls = 0;
  const storages = new Map<string, MemoryStorage>();
  const actors = uploads.map((upload) => {
    let alive = true;
    let controller = new AbortController();
    let fault: Fault | undefined;
    let writes = 0;
    let deleted = false;
    let highWater = 0;
    let crashes = 0;
    const oldBatches: LeasedBatch[] = [];
    const oldDeletions: Deletion[] = [];
    const payloads = new Map<string, string>();
    const boundary = async <T>(label: string, commit: () => Promise<T>): Promise<T> => {
      if (!alive) throw new Error("dead process");
      const hit =
        fault && (fault.label ? label === fault.label : writes++ === fault.at)
          ? fault.mode
          : undefined;
      if (hit) {
        fault = undefined;
        trace.push(`${upload.id.slice(0, 6)}:${label}:${hit}`);
      }
      if (hit === "delete") await event("delete");
      if (hit === "capacity")
        throw Object.assign(new Error("capacity"), { retryAt: Date.now() + 1000 });
      if (hit === "crashBefore" || hit === "crashAfter" || hit === "crashDelayed") {
        // A remote write can outlive the crashed caller. Local transactions
        // cannot: their atomic commit is covered by crashBefore/crashAfter.
        if (hit === "crashDelayed" && !label.startsWith("DO.")) pending.push(commit);
        if (hit === "crashAfter") await commit();
        alive = false;
        crashes++;
        controller.abort();
        throw new Error("process stopped");
      }
      if (hit === "before") throw new Error("before commit");
      const value = await commit();
      if (hit === "after") throw new Error("committed, acknowledgement lost");
      return value;
    };
    const storage = new MemoryStorage(boundary);
    storages.set(upload.id, storage);
    const machine = () => Schema.decodeUnknownSync(Machine)(storage.values.get("machine"));
    const event = async (kind: "watch" | "delete" | "retry") => {
      if (kind === "delete") {
        deleted = true;
        if (!storage.values.has("deletion"))
          storage.values.set(
            "deletion",
            Schema.encodeSync(StoredDeletion)(initialDeletion(upload.id)),
          );
      }
      const latest = await outbox().forJob(upload.id).pipe(Effect.runPromise);
      if (kind === "retry" && !latest) return;
      const input =
        kind === "retry"
          ? { kind, transcriptId: upload.id, batchId: latest!.id }
          : { kind, transcriptId: upload.id };
      storage.values.set(
        "machine",
        enqueue(storage.values.has("machine") ? machine() : null, input, Date.now()),
      );
      // A successful DELETE commits the SQL fence after the durable event.
      // The alarm independently replays it after a crash.
      if (kind === "delete") fenced.add(upload.id);
    };
    const outbox = () =>
      localOutbox(storage, {
        put: (key, value) =>
          boundary("R2.routing", async () => f.putRaw(key, new TextEncoder().encode(value))),
      });
    const io = <A>(label: string, commit: () => A) =>
      Effect.tryPromise({
        try: () => boundary(label, async () => commit()),
        catch: (cause) =>
          ServiceError({
            operation: label,
            cause,
            retryAt:
              cause && typeof cause === "object" && "retryAt" in cause
                ? Number(cause.retryAt)
                : undefined,
          }),
      });
    const layers = () => {
      const lifecycle = localDeletionState(storage, (id) =>
        boundary("PG.fence", async () => {
          fenced.add(id);
        }),
      );
      const get = (id: string) =>
        Effect.sync(() => {
          const raw = storages.get(id)?.values.get("deletion");
          return raw === undefined ? null : Schema.decodeUnknownSync(StoredDeletion)(raw);
        });
      return Layer.mergeAll(
        f.layer,
        progressLayer(),
        Layer.succeed(Outbox, outbox()),
        Layer.succeed(ObjectStore, {
          ...f.store,
          write: (key, value, condition) =>
            Effect.tryPromise({
              try: () =>
                boundary(key.startsWith("jobs/") ? "R2.checkpoint" : "R2.cache", () =>
                  Effect.runPromise(f.store.write(key, value, condition)),
                ),
              catch: (cause) => ServiceError({ operation: "R2.write", cause }),
            }),
          remove: (key) =>
            Effect.tryPromise({
              try: () => boundary("R2.remove", () => Effect.runPromise(f.store.remove(key))),
              catch: (cause) => ServiceError({ operation: "R2.remove", cause }),
            }),
        }),
        Layer.succeed(Embeddings, {
          embed: (text) =>
            io("AI.infer", () => {
              inferenceCalls++;
              return embedding(text.length);
            }),
          embedMany: (texts) =>
            io("AI.infer", () => {
              inferenceCalls++;
              return texts.map((text) => embedding(text.length));
            }),
        }),
        Layer.succeed(Documents, {
          put: (document) =>
            io("PG.stage", () => {
              f.stored.set(document.id, document);
            }),
          get: (id) => Effect.succeed(f.indexed.has(id) ? (f.stored.get(id) ?? null) : null),
          getMany: (ids, limit) =>
            Effect.succeed(
              ids
                .flatMap((id) => (f.indexed.has(id) && f.stored.has(id) ? [f.stored.get(id)!] : []))
                .filter((doc) => !doc.reference || !fenced.has(doc.reference.transcriptId))
                .slice(0, limit),
            ),
          stageMany: (passages) =>
            io("PG.stage", () => {
              for (const p of passages) {
                const id = p.document.reference!.transcriptId;
                f.owners.set(p.document.id, { transcriptId: id, embeddingKey: p.embeddingKey });
                if (!fenced.has(id)) f.stored.set(p.document.id, p.document);
              }
            }),
        }),
        Layer.succeed(Vectors, {
          query: (_values, limit) =>
            Effect.succeed([...f.indexed.keys()].slice(0, limit).map((id) => ({ id, score: 1 }))),
          upsert: (vectors) =>
            io("PG.publish", () => {
              for (const vector of vectors)
                if (!fenced.has(f.owners.get(vector.id)!.transcriptId)) {
                  expect(f.stored.has(vector.id)).toBe(true);
                  f.indexed.set(vector.id, [...vector.values]);
                }
              return "committed";
            }),
          remove: (ids) =>
            io("PG.delete", () => {
              for (const id of ids) {
                f.indexed.delete(id);
                f.stored.delete(id);
              }
              return "deleted";
            }),
          existing: (ids) => Effect.succeed(ids.filter((id) => f.indexed.has(id))),
        }),
        Layer.succeed(KeywordIndex, {
          upsert: () => Effect.void,
          query: (_query, limit) =>
            Effect.succeed([...f.indexed.keys()].slice(0, limit).map((id) => ({ id, score: -1 }))),
        }),
        Layer.succeed(PassageOwners, {
          register: (id, transcriptId, embeddingKey) =>
            io("PG.owner", () => {
              f.owners.set(id, { transcriptId, embeddingKey });
            }),
        }),
        Layer.succeed(DeletionReader, {
          get,
          embeddingBlocked: (key) =>
            Effect.succeed(
              [...f.owners.values()].some(
                (o) => o.embeddingKey === key && fenced.has(o.transcriptId),
              ),
            ),
          embeddingsBlocked: (keys) =>
            Effect.succeed(
              keys.filter((key) =>
                [...f.owners.values()].some(
                  (o) => o.embeddingKey === key && fenced.has(o.transcriptId),
                ),
              ),
            ),
        }),
        Layer.succeed(DeletionWriter, {
          ...lifecycle,
          page: (id, cursor) =>
            Effect.succeed(
              [...f.owners]
                .filter(([key, value]) => value.transcriptId === id && key > (cursor ?? ""))
                .sort(([a], [b]) => a.localeCompare(b))
                .slice(0, 20)
                .map(([id, value]) => ({ id, embeddingKey: value.embeddingKey })),
            ),
          removeKeywords: () => Effect.void,
        }),
      );
    };
    const tick = async (plan?: Fault) => {
      if (!alive) {
        alive = true;
        storage.restart();
      }
      const current = machine();
      if (current.status === "idle") return;
      const due = current.status === "running" ? current.watchdogAt : current.nextAttemptAt;
      if (due > Date.now()) return;
      controller = new AbortController();
      fault = plan;
      writes = 0;
      const prepared = await Effect.runPromise(outbox().forJob(upload.id));
      const beforeInference = inferenceCalls;
      const snapshot = begin(current, Date.now());
      storage.values.set("machine", snapshot);
      let next: Machine;
      try {
        const layer = layers();
        const at =
          snapshot.event.kind === "watch"
            ? await Effect.runPromise(runTranscriptStep(upload.id).pipe(Effect.provide(layer)), {
                signal: controller.signal,
              })
            : (await Effect.runPromise(applyIntent(snapshot.event).pipe(Effect.provide(layer)), {
                signal: controller.signal,
              }),
              Date.now());
        next = settle(snapshot, at, snapshot.event.kind !== "watch");
      } catch (error) {
        if (!alive) return;
        const retryAt = deferredAt(error);
        next =
          retryAt === undefined
            ? fail(snapshot, Date.now(), "simulation.io")
            : defer(snapshot, retryAt);
      } finally {
        fault = undefined;
        if (prepared?.payload !== null && prepared?.payload !== undefined)
          expect(inferenceCalls).toBe(beforeInference);
      }
      if (machine().revision === snapshot.revision) storage.values.set("machine", next);
    };
    const deletion = () => {
      const raw = storage.values.get("deletion");
      return raw === undefined ? undefined : Schema.decodeUnknownSync(StoredDeletion)(raw);
    };
    const assertState = async () => {
      const job = Schema.decodeUnknownSync(Job)(f.json(jobKey(upload.id)));
      expect(job.nextByte).toBeGreaterThanOrEqual(highWater);
      highWater = job.nextByte;
      expect(job.nextByte).toBeLessThanOrEqual(upload.bytes.length);
      expect(f.objects.get(upload.key)!.bytes).toEqual(upload.bytes);
      if (deleted) expect(deletion()).toBeDefined();
      const docs = [...f.stored.values()].filter((d) => d.reference?.transcriptId === upload.id);
      for (const doc of docs)
        expect(
          new TextDecoder().decode(
            upload.bytes.slice(doc.reference!.startByte, doc.reference!.endByte),
          ),
        ).toBe(doc.text);
      if (!deleted) {
        const committed = docs.filter((doc) => doc.chunkIndex! < job.chunkIndex);
        expect(committed).toHaveLength(job.chunkIndex);
        expect(committed.every((doc) => f.indexed.has(doc.id))).toBe(true);
      }
      for (const [key, value] of storage.values)
        if (key.startsWith("batch/")) {
          const batch = Schema.decodeUnknownSync(Batch)(value);
          if (batch.payload !== null) {
            if (payloads.has(batch.id)) expect(batch.payload).toBe(payloads.get(batch.id));
            payloads.set(batch.id, batch.payload);
          } else if (payloads.has(batch.id)) expect(batch.state).toBe("complete");
          if (batch.state === "leased") oldBatches.push(batch);
        }
      if (deletion()) oldDeletions.push(structuredClone(deletion()!));
      // Run the real retrieval filtering against the simulated external services.
      const result = await Effect.runPromise(
        search({ query: "lifecycle", mode: "keyword" }).pipe(Effect.provide(layers())),
      );
      expect(
        result.results.every(
          (r) => !storages.get(r.reference?.transcriptId ?? "")?.values.has("deletion"),
        ),
      ).toBe(true);
      if (deletion()?.phase === "complete") {
        expect(
          [...f.indexed.keys()].filter((id) => f.owners.get(id)?.transcriptId === upload.id),
        ).toEqual([]);
        expect([...storage.values.keys()].filter((key) => key.startsWith("batch/"))).toEqual([]);
      }
    };
    const stale = async () => {
      alive = true;
      const before = structuredClone(storage.values);
      for (const old of oldBatches) {
        const current = await Effect.runPromise(outbox().get(old.id));
        if (current?.state !== "leased" || current.lease_token !== old.lease_token)
          await expect(Effect.runPromise(outbox().receipt(old, "stale-receipt"))).rejects.toThrow();
      }
      const lifecycle = localDeletionState(storage, async () => undefined);
      for (const old of oldDeletions)
        if (old.revision !== deletion()?.revision)
          await expect(
            Effect.runPromise(
              lifecycle.save(old, {
                ...old,
                phase: "complete",
                items: [],
                mutation_id: null,
                last_error: null,
                next_attempt_at: 0,
              }),
            ),
          ).rejects.toThrow();
      expect(storage.values).toEqual(before);
    };
    return {
      stale,
      upload,
      job: () => f.json(jobKey(upload.id)),
      storage,
      tick,
      event,
      assertState,
      deletion,
      outbox,
      machine,
      restart: () => {
        alive = true;
        controller = new AbortController();
        storage.restart();
      },
      crashes: () => crashes,
    };
  });
  for (const actor of actors) await actor.event("watch");
  return {
    actors,
    deliver,
    runtime,
    trace,
    inferenceCalls: () => inferenceCalls,
    close: () => runtime.restore(),
  };
};

describe("deterministic lifecycle simulation", () => {
  it.each(["PG.publish", "R2.checkpoint"])(
    "delayed %s completion after deletion cannot restore queryable data",
    async (label) => {
      const log = vi.spyOn(console, "log").mockImplementation(() => undefined);
      const sim = await world();
      try {
        const actor = sim.actors[0]!;
        sim.runtime.advance(300_001);
        await actor.tick({ at: 0, label, mode: "crashDelayed" });
        expect(actor.crashes()).toBe(1);
        actor.restart();
        await actor.event("delete");
        for (let i = 0; i < 40 && actor.deletion()?.phase !== "complete"; i++) {
          sim.runtime.advance(3_600_001);
          await actor.tick();
        }
        expect(actor.deletion()?.phase).toBe("complete");
        await sim.deliver();
        await actor.assertState();
        expect(actor.deletion()?.phase).toBe("complete");
      } finally {
        sim.close();
        log.mockRestore();
      }
    },
  );

  it("keeps durable progress safe across seeded faults, crashes, deletion and replay", async () => {
    const log = vi.spyOn(console, "log").mockImplementation(() => undefined);
    try {
      await fc.assert(
        fc.asyncProperty(
          fc.array(command, { minLength: 1, maxLength: 30, size: "+1" }),
          async (commands) => {
            const sim = await world();
            try {
              for (const command of commands) {
                const actor = sim.actors[command.actor]!;
                if (command.kind === "advance") sim.runtime.advance(command.elapsed);
                else if (command.kind === "restart") actor.restart();
                else if (command.kind === "stale") await actor.stale();
                else if (command.kind === "deliver") await sim.deliver();
                else if (command.kind === "tick") {
                  // Skip real waiting while retaining persisted lease/backoff values.
                  sim.runtime.advance(300_001);
                  await actor.tick(command.fault);
                } else await actor.event(command.kind);
                for (const actor of sim.actors) await actor.assertState();
              }
              // Liveness has explicit assumptions: faults stop, alarms are delivered
              // fairly, and exhausted batches receive an explicit operator retry.
              for (let round = 0; round < 100; round++) {
                sim.runtime.advance(3_600_001);
                await sim.deliver();
                for (const actor of sim.actors) {
                  actor.restart();
                  const batch = await Effect.runPromise(actor.outbox().forJob(actor.upload.id));
                  if (batch?.state === "failed" && !actor.deletion()) await actor.event("retry");
                  await actor.tick();
                  await actor.assertState();
                }
                if (sim.actors.every((actor) => actor.machine().status === "idle")) break;
              }
              for (const actor of sim.actors) {
                expect(actor.machine().status).toBe("idle");
                if (actor.deletion()) expect(actor.deletion()!.phase).toBe("complete");
                else
                  expect(Schema.decodeUnknownSync(Job)(actor.job())).toMatchObject({
                    status: "submitted",
                    nextByte: actor.upload.bytes.length,
                  });
              }
            } catch (error) {
              throw new Error(`Simulation trace: ${sim.trace.join(" -> ")}`, { cause: error });
            } finally {
              sim.close();
            }
          },
        ),
        simulationOptions(0x11fec, 150),
      );
    } finally {
      log.mockRestore();
    }
  }, 60_000);
});
