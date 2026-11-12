// Only operational identifiers and measurements belong here. Never pass request
// bodies, tokens, source names, transcript text, or provider error messages.
type Fields = Record<string, string | number | boolean | null | undefined>;
export const emitMetric = (event: string, fields: Fields, warning = false) => {
  const record = { event, ...fields };
  if (warning) console.warn(record);
  else console.log(record);
};
export const safeOperation = (operation: string) =>
  /^[A-Za-z][A-Za-z0-9]*\.[A-Za-z][A-Za-z0-9]*$/.test(operation)
    ? operation
    : "Processor.unknownFailure";
