import { admissionGate, deferredAt } from "./admission";
import { Context, Effect, Layer, Schema } from "effect";
import { ServiceError } from "./model";
import { WatchEvent, ProcessorStatus, type Progress } from "../../shared/processor";
import {
  Batch,
  BatchReader,
  batchOwnerKey,
  StoredDeletion,
  Outbox,
  localOutbox,
  localDeletionState,
} from "./state";
import { embeddingLayer, objectStoreLayer } from "./services";
import {
  postgresConnection,
  postgresLayer,
  postgresFence,
  postgresDeletionReaderLayer,
  postgresDeletionWriterLayer,
} from "./postgres";

export const ProcessorStatusReader = Context.Service<{
  get: (id: string) => Effect.Effect<typeof ProcessorStatus.Type, ServiceError>;
}>("conversation-search/ProcessorStatusReader");
export const processorStatusLayer = (env: Env) =>
  Layer.succeed(ProcessorStatusReader, {
    get: (id) =>
      Effect.tryPromise({
        try: async () =>
          Schema.decodeUnknownSync(ProcessorStatus)(
            await env.TRANSCRIPT_JOBS.getByName(id).status(id),
          ),
        catch: (cause) => ServiceError({ operation: "DO.status", cause }),
      }),
  });
export const TranscriptScheduler = Context.Service<{
  watch: (event: WatchEvent) => Effect.Effect<void, ServiceError>;
}>("conversation-search/TranscriptScheduler");

const schedulerLayer = (namespace: Env["TRANSCRIPT_JOBS"], fence: (id: string) => Promise<void>) =>
  Layer.succeed(TranscriptScheduler, {
    watch: (event) =>
      call("TranscriptProcessor.watch", () =>
        namespace.getByName(event.transcriptId).watch(event),
      ).pipe(
        // The alarm is durable first. Even a lost SQL acknowledgement will be
        // replayed by the actor. A successful DELETE must already hide the data.
        Effect.flatMap(() =>
          event.kind === "delete"
            ? call("Postgres.deletionFence", () => fence(event.transcriptId))
            : Effect.void,
        ),
      ),
  });

export const ActionProgress = Context.Service<{
  report: (progress: Progress) => Effect.Effect<void, ServiceError>;
}>("conversation-search/ActionProgress");
export const reportProgress = (progress: Progress) =>
  ActionProgress.use((observer) => observer.report(progress));
export const progressLayer = (report?: (progress: Progress) => void) =>
  Layer.succeed(ActionProgress, {
    report: (progress) =>
      report
        ? Effect.try({
            try: () => report(progress),
            catch: (cause) => ServiceError({ operation: "DO.actionProgress", cause }),
          })
        : Effect.void,
  });

const Owner = Schema.Struct({ transcriptId: Schema.String });
const call = <A>(operation: string, run: () => Promise<A>) =>
  Effect.tryPromise({
    try: run,
    catch: (cause) => ServiceError({ operation, cause, retryAt: deferredAt(cause) }),
  });
const readBatch = Schema.decodeUnknownSync(Schema.NullOr(Batch));
export const remoteBatchLayer = (env: Env) =>
  Layer.succeed(BatchReader, {
    get: (id) =>
      call("DO.batchRead", async () => {
        const object = await env.DOCUMENTS.get(batchOwnerKey(id));
        const owner = object
          ? Schema.decodeUnknownSync(Owner)(await object.json()).transcriptId
          : undefined;
        return owner ? readBatch(await env.TRANSCRIPT_JOBS.getByName(owner).batch(id)) : null;
      }),
    forJob: (id) =>
      call("DO.batchRead", async () =>
        readBatch(await env.TRANSCRIPT_JOBS.getByName(id).latestBatch(id)),
      ),
    failed: (cursor) =>
      call("DO.batchRead", async () => {
        const page = await env.DOCUMENTS.list({ prefix: "jobs/", cursor, limit: 20 });
        const rows = [];
        for (const object of page.objects) {
          const id = /^jobs\/([a-f0-9-]{36}|[a-f0-9]{64})\.json$/.exec(object.key)?.[1];
          if (!id) continue;
          const row = readBatch(await env.TRANSCRIPT_JOBS.getByName(id).latestBatch(id));
          if (row?.state === "failed") rows.push(row);
        }
        return { batches: rows, cursor: page.truncated ? page.cursor : null };
      }),
  });
const remoteDeletionRead = (env: Env) => (id: string) =>
  call("DO.deletionRead", async () =>
    Schema.decodeUnknownSync(Schema.NullOr(StoredDeletion))(
      await env.TRANSCRIPT_JOBS.getByName(id).deletion(id),
    ),
  );

const sharedEngineLayer = (env: Env, db: ReturnType<typeof postgresConnection>) =>
  Layer.mergeAll(
    objectStoreLayer(env.DOCUMENTS),
    embeddingLayer(env, admissionGate(env.ADMISSION)),
    postgresLayer(db, env.API_TOKEN),
  );

export const requestEngineLayer = (env: Env, workload: "search" | "lifecycle") => {
  const db = postgresConnection(env, workload);
  return Layer.mergeAll(
    sharedEngineLayer(env, db),
    schedulerLayer(env.TRANSCRIPT_JOBS, postgresFence(db)),
    processorStatusLayer(env),
    remoteBatchLayer(env),
    postgresDeletionReaderLayer(db, remoteDeletionRead(env)),
  );
};

export const processorEngineLayer = (
  env: Env,
  storage: DurableObjectStorage,
  report?: (progress: Progress) => void,
) => {
  const url = postgresConnection(env, "lifecycle");
  const lifecycle = localDeletionState(storage, postgresFence(url));
  return Layer.mergeAll(
    sharedEngineLayer(env, url),
    progressLayer(report),
    Layer.succeed(Outbox, localOutbox(storage, env.DOCUMENTS)),
    postgresDeletionReaderLayer(url, lifecycle.get),
    postgresDeletionWriterLayer(url, lifecycle),
  );
};
