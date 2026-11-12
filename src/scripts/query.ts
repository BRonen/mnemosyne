import { Schema } from "effect";
import { apiResponse, parseResponse } from "./api";
import { AnswerResponse, PassageResponse, SearchResponse } from "../shared/api-schemas";
import type { SearchMode } from "../shared/models";
export { SearchMode } from "../shared/models";

export const ResponseChoice = Schema.Literals(["answer", "passages", "transcript", "all"]);
export type ResponseChoice = typeof ResponseChoice.Type;
export type ResponseKind = Exclude<ResponseChoice, "all">;
export type Passage = typeof PassageResponse.Type & { readonly citation?: number };
export type QueryResult =
  | { kind: "passages"; data: typeof SearchResponse.Type }
  | { kind: "answer"; data: typeof AnswerResponse.Type }
  | {
      kind: "transcript";
      data: {
        blob: Blob;
        preview: string;
        truncated: boolean;
        retrieval: { readonly degraded: boolean; readonly usedModes: readonly string[] };
        startByte: string | null;
        endByte: string | null;
      };
    };

export const responseKinds = (choice: ResponseChoice): ResponseKind[] =>
  choice === "all" ? ["answer", "passages", "transcript"] : [choice];

export const queryEngine = async (
  query: string,
  mode: SearchMode,
  kind: ResponseKind,
  token: string,
  fetcher: typeof fetch = fetch,
): Promise<QueryResult> => {
  const response = await apiResponse(
    `/search/${kind}`,
    token,
    {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ query, mode, ...(kind === "transcript" ? {} : { topK: 5 }) }),
    },
    90_000,
    fetcher,
  );
  if (kind === "answer") return { kind, data: await parseResponse(AnswerResponse, response) };
  if (kind === "passages") return { kind, data: await parseResponse(SearchResponse, response) };
  // Keep the full download byte-for-byte, but bound the text rendered into the page.
  const blob = await response.blob();
  const previewLimit = 64 * 1024;
  return {
    kind,
    data: {
      blob,
      preview: await blob.slice(0, previewLimit).text(),
      truncated: blob.size > previewLimit,
      startByte: response.headers.get("X-Match-Start-Byte"),
      endByte: response.headers.get("X-Match-End-Byte"),
      retrieval: {
        degraded: response.headers.get("X-Search-Degraded") === "true",
        usedModes: response.headers.get("X-Search-Used-Modes")?.split(",").filter(Boolean) ?? [],
      },
    },
  };
};
