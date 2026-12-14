import { Context, Effect, Schema, Result } from "effect";
import { ServiceError, type SearchInput, DEFAULT_MIN_SCORE, HttpError } from "./model";
import {
  Candidate as CandidateSchema,
  Retrieval as RetrievalSchema,
  type Candidate,
  type Retrieval,
} from "../../shared/models";
import {
  Embeddings,
  Vectors,
  ObjectStore,
  KeywordIndex,
  Documents,
  Originals,
  cachedEmbed,
} from "./services";
import { DeletionReader } from "./state";

export const SEARCH_CACHE_TTL_MS = 15_000;
export const SEARCH_CACHE_CAPACITY = 1000;
export type CachedCandidates = { candidates: Candidate[]; retrieval: Retrieval };
type Lookup = { key: string | null; value: CachedCandidates | null };
export const Cached = Schema.Struct({
  candidates: Schema.Array(CandidateSchema),
  retrieval: RetrievalSchema,
});
export const SearchCache = Context.Service<{
  lookup: (input: SearchInput) => Effect.Effect<Lookup>;
  put: (key: string, value: CachedCandidates) => Effect.Effect<void>;
}>("conversation-search/SearchCache");

export type { Candidate, Retrieval } from "../../shared/models";

export const CANDIDATES_PER_INDEX = 20;
const RRF_CONSTANT = 60;
type Match = { readonly id: string; readonly score: number };
type IndexMode = "semantic" | "keyword";

const ranked = (matches: ReadonlyArray<Match>, mode: IndexMode) => {
  const seen = new Set<string>();
  return matches
    .filter((match) => Number.isFinite(match.score))
    .sort(
      (a, b) =>
        (mode === "keyword" ? a.score - b.score : b.score - a.score) || a.id.localeCompare(b.id),
    )
    .filter((match) => {
      if (seen.has(match.id)) return false;
      seen.add(match.id);
      return true;
    });
};

export const fuseRankings = (
  semantic: ReadonlyArray<Match>,
  keyword: ReadonlyArray<Match>,
): Candidate[] => {
  const fused = new Map<string, Candidate>();
  const add = (matches: ReadonlyArray<Match>, mode: IndexMode) => {
    ranked(matches, mode).forEach((match, index) => {
      const previous = fused.get(match.id);
      fused.set(match.id, {
        ...previous,
        id: match.id,
        scoreType: "rrf",
        score: (previous?.score ?? 0) + 1 / (RRF_CONSTANT + index + 1),
        ...(mode === "semantic" ? { semanticScore: match.score } : { bm25Score: match.score }),
      });
    });
  };
  add(semantic, "semantic");
  add(keyword, "keyword");
  return [...fused.values()].sort((a, b) => b.score - a.score || a.id.localeCompare(b.id));
};

const semanticCandidates = (input: SearchInput, limit: number) =>
  cachedEmbed(input.query).pipe(
    Effect.flatMap((values) => Vectors.use((vectors) => vectors.query(values, limit))),
    Effect.map((matches) =>
      ranked(matches, "semantic").filter((match) => match.score >= (input.minScore ?? -1)),
    ),
  );

const keywordCandidates = (input: SearchInput, limit: number) =>
  KeywordIndex.use((keywords) => keywords.query(input.query, limit)).pipe(
    Effect.map((matches) => ranked(matches, "keyword")),
  );

const bounded = <A, R>(effect: Effect.Effect<A, ServiceError, R>) =>
  effect.pipe(
    Effect.timeout("10 seconds"),
    Effect.catchTag("TimeoutError", () =>
      Effect.fail(ServiceError({ operation: "Search.indexTimeout" })),
    ),
  );

export const retrieveCandidates = (input: SearchInput) =>
  Effect.suspend(
    (): Effect.Effect<
      { candidates: Candidate[]; retrieval: Retrieval },
      ServiceError,
      | typeof Embeddings.Identifier
      | typeof Vectors.Identifier
      | typeof KeywordIndex.Identifier
      | typeof ObjectStore.Identifier
      | typeof DeletionReader.Identifier
    > => {
      const mode = input.mode ?? "hybrid";
      const limit = mode === "hybrid" ? CANDIDATES_PER_INDEX : (input.topK ?? 5);
      if (mode === "semantic")
        return bounded(semanticCandidates(input, limit)).pipe(
          Effect.map((matches) => ({
            candidates: matches.map((match): Candidate => ({
              ...match,
              scoreType: "cosine",
              semanticScore: match.score,
            })),
            retrieval: {
              requestedMode: mode,
              usedModes: [mode],
              failedModes: [],
              degraded: false,
            } satisfies Retrieval,
          })),
        );
      if (mode === "keyword")
        return bounded(keywordCandidates(input, limit)).pipe(
          Effect.map((matches) => ({
            candidates: matches.map((match): Candidate => ({
              ...match,
              scoreType: "bm25",
              bm25Score: match.score,
            })),
            retrieval: {
              requestedMode: mode,
              usedModes: [mode],
              failedModes: [],
              degraded: false,
            } satisfies Retrieval,
          })),
        );
      // Capture each failure independently so one index cannot cancel its sibling.
      return Effect.all(
        {
          semantic: bounded(semanticCandidates(input, limit)).pipe(Effect.result),
          keyword: bounded(keywordCandidates(input, limit)).pipe(Effect.result),
        },
        { concurrency: 2 },
      ).pipe(
        Effect.flatMap(({ semantic, keyword }) => {
          if (Result.isFailure(semantic) && Result.isFailure(keyword))
            return Effect.fail(
              ServiceError({
                operation: "Search.allIndexesFailed",
                retryAt: semantic.failure.retryAt ?? keyword.failure.retryAt,
              }),
            );
          const usedModes: IndexMode[] = [];
          const failedModes: IndexMode[] = [];
          (Result.isSuccess(semantic) ? usedModes : failedModes).push("semantic");
          (Result.isSuccess(keyword) ? usedModes : failedModes).push("keyword");
          return Effect.succeed({
            candidates: fuseRankings(
              Result.isSuccess(semantic) ? semantic.success : [],
              Result.isSuccess(keyword) ? keyword.success : [],
            ),
            retrieval: {
              requestedMode: mode,
              usedModes,
              failedModes,
              degraded: failedModes.length > 0,
            } satisfies Retrieval,
          });
        }),
      );
    },
  );

export const search = Effect.fn("search")((input: SearchInput) =>
  SearchCache.use((cache) =>
    cache.lookup(input).pipe(
      Effect.flatMap((lookup) =>
        (lookup.value ? Effect.succeed(lookup.value) : retrieveCandidates(input)).pipe(
          Effect.flatMap(({ candidates, retrieval }) =>
            Documents.use((documents) =>
              documents.getMany(candidates.map((match) => match.id)).pipe(
                Effect.flatMap((documents) => {
                  const byId = new Map(documents.map((document) => [document.id, document]));
                  const transcriptIds = [
                    ...new Set(
                      documents.flatMap((document) =>
                        document.reference ? [document.reference.transcriptId] : [],
                      ),
                    ),
                  ];
                  return DeletionReader.use((deletions) =>
                    deletions.deletedTranscripts(transcriptIds),
                  ).pipe(
                    Effect.map((status) => {
                      const removed = new Set(status);
                      return candidates.map((match) => {
                        const document = byId.get(match.id);
                        return !document ||
                          (document.reference && removed.has(document.reference.transcriptId))
                          ? null
                          : {
                              ...match,
                              text: document.text,
                              source: document.source,
                              chunkIndex: document.chunkIndex,
                              reference: document.reference,
                            };
                      });
                    }),
                  );
                }),
              ),
            ).pipe(
              Effect.tap((results) =>
                !lookup.value &&
                lookup.key &&
                !retrieval.degraded &&
                results.length > 0 &&
                results.every((result) => result !== null)
                  ? cache.put(lookup.key, { candidates, retrieval })
                  : Effect.void,
              ),
              Effect.map((results) => ({
                results: results.filter((result) => result !== null).slice(0, input.topK ?? 5),
                retrieval,
              })),
            ),
          ),
        ),
      ),
    ),
  ),
);

export type SearchResult = Effect.Success<ReturnType<typeof search>>["results"][number];

export const searchPassages = (input: SearchInput) =>
  search(
    input.mode === "keyword" ? input : { ...input, minScore: input.minScore ?? DEFAULT_MIN_SCORE },
  );

export const searchTranscript = (input: SearchInput) =>
  search({ ...input, topK: 1 }).pipe(
    Effect.flatMap(({ results, retrieval }) =>
      results[0]
        ? Effect.succeed({ ...results[0], retrieval })
        : Effect.fail(HttpError({ status: 404, message: "No matching transcript found" })),
    ),
    Effect.flatMap((match) => {
      const reference = match.reference;
      if (!reference)
        return Effect.fail(
          HttpError({
            status: 409,
            message: "Best match has no original transcript reference; reupload it",
          }),
        );
      return Originals.use((originals) => originals.open(reference)).pipe(
        Effect.map(
          (original) =>
            new Response(original.body, {
              headers: {
                "Content-Type": "text/plain; charset=utf-8",
                "Content-Length": String(original.size),
                "Cache-Control": "no-store",
                "X-Content-Type-Options": "nosniff",
                ETag: original.httpEtag,
                "X-Transcript-Id": reference.transcriptId,
                "X-Match-Id": match.id,
                "X-Match-Score": String(match.score),
                "X-Match-Score-Type": match.scoreType,
                "X-Search-Mode": match.retrieval.requestedMode,
                "X-Search-Used-Modes": match.retrieval.usedModes.join(","),
                "X-Search-Failed-Modes": match.retrieval.failedModes.join(","),
                "X-Search-Degraded": String(match.retrieval.degraded),
                "X-Match-Start-Byte": String(reference.startByte),
                "X-Match-End-Byte": String(reference.endByte),
              },
            }),
        ),
      );
    }),
  );
