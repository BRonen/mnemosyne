import type { APIRoute } from "astro";
import { env } from "cloudflare:workers";
import { Effect, Layer } from "effect";
import { createApi } from "./api";
import { transcriptWriterLayer } from "./query-engine/transcripts";
import { schedulerLayer, requestEngineLayer } from "./query-engine/coordination";
import { answerLayer } from "./query-engine/answers";
import { originalsLayer } from "./query-engine/services";

const api = createApi<Env>((program, env, signal) =>
  program.pipe(
    Effect.provide(
      Layer.mergeAll(
        schedulerLayer(env.TRANSCRIPT_JOBS),
        requestEngineLayer(env),
        transcriptWriterLayer(env.DOCUMENTS),
        answerLayer(env.AI),
        originalsLayer(env.DOCUMENTS),
      ),
    ),
    (effect) => Effect.runPromise(effect, { signal }),
  ),
);

// Pass the original request through so transcript uploads remain streamed.
export const ALL: APIRoute = ({ request }) => api.fetch(request, env);
