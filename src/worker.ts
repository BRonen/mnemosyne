import { handle } from "@astrojs/cloudflare/handler";
export { TranscriptProcessor } from "./server/transcript-processor";

export { AdmissionController } from "./server/admission-controller";

export default { fetch: handle } satisfies ExportedHandler<Env>;
