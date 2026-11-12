import { Effect } from "effect";
import { HttpError, isHttpError } from "./query-engine/model";

const MAX_BODY_BYTES = 8 * 1024;

export const jsonResponse = (value: unknown, status = 200) =>
  Response.json(value, {
    status,
    headers: { "Cache-Control": "no-store" },
  });

// Enforce the limit while reading, including chunked requests without a length.
export const readJson = (request: Request) =>
  Effect.tryPromise({
    try: async (): Promise<unknown> => {
      if (
        request.headers.get("Content-Type")?.split(";")[0]?.trim().toLowerCase() !==
        "application/json"
      ) {
        throw HttpError({ status: 415, message: "Expected application/json" });
      }
      const reader = request.body?.getReader();
      if (!reader) throw HttpError({ status: 400, message: "Expected a JSON body" });
      const chunks: Uint8Array[] = [];
      let size = 0;
      try {
        while (true) {
          const { done, value } = await reader.read();
          if (done) break;
          size += value.byteLength;
          if (size > MAX_BODY_BYTES) {
            await reader.cancel();
            throw HttpError({ status: 413, message: "Body exceeds 8192 bytes" });
          }
          chunks.push(value);
        }
      } finally {
        reader.releaseLock();
      }
      const bytes = new Uint8Array(size);
      let offset = 0;
      for (const chunk of chunks) {
        bytes.set(chunk, offset);
        offset += chunk.byteLength;
      }
      return JSON.parse(new TextDecoder("utf-8", { fatal: true, ignoreBOM: false }).decode(bytes));
    },
    catch: (error) =>
      isHttpError(error) ? error : HttpError({ status: 400, message: "Invalid JSON body" }),
  });
