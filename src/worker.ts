import { handle } from "@astrojs/cloudflare/handler";
export { TranscriptProcessor } from "./server/transcript-processor";

export default { fetch: handle } satisfies ExportedHandler<Env>;
