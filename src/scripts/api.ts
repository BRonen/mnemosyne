import { Effect, Option, Schema } from "effect";
import { ErrorResponse } from "../shared/api-schemas";

export const apiResponse = async (
  path: string,
  auth: string,
  init: RequestInit = {},
  timeout = 60_000,
  fetcher: typeof fetch = fetch,
) => {
  const headers = new Headers(init.headers);
  headers.set("Authorization", `Bearer ${auth}`);
  const response = await fetcher(path, {
    ...init,
    headers,
    signal: init.signal
      ? AbortSignal.any([init.signal, AbortSignal.timeout(timeout)])
      : AbortSignal.timeout(timeout),
  });
  if (!response.ok) {
    const body = Schema.decodeUnknownOption(ErrorResponse)(await response.json().catch(() => null));
    throw new Error(
      response.status === 401
        ? "The API token was not accepted."
        : Option.match(body, {
            onSome: ({ error }) => error,
            onNone: () => `Request failed (${response.status}). Please try again.`,
          }),
    );
  }
  return response;
};

export const request = async <S extends Schema.ConstraintDecoder<unknown>>(
  schema: S,
  path: string,
  auth: string,
  init: RequestInit = {},
  timeout = 60_000,
): Promise<S["Type"]> => parseResponse(schema, await apiResponse(path, auth, init, timeout));
// Decoding returns the type supplied by the schema; callers cannot assert an
// arbitrary response type with request<T>(). Keep untrusted payloads out of errors.
export const parseResponse = <S extends Schema.ConstraintDecoder<unknown>>(
  schema: S,
  response: Response,
): Promise<S["Type"]> =>
  Effect.tryPromise({ try: () => response.json(), catch: () => new Error("Invalid JSON") }).pipe(
    Effect.flatMap(Schema.decodeUnknownEffect(schema)),
    Effect.mapError(() => new Error("Invalid response from the API. Please try again.")),
    Effect.runPromise,
  );
