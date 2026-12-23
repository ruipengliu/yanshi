// Runs the pure-v2 L0 Inspector verification scenarios (static/console/scenarios.js) in Node.js.
// Called by internal/testkit/e2e TestConsoleScenarios:
//
//   YANSHI_URL=ws://.../v2/connect YANSHI_HTTP=http://... YANSHI_TARGET=dev \
//   YANSHI_USER_A=... YANSHI_TOKEN_A=... YANSHI_USER_B=... YANSHI_TOKEN_B=... node run-scenarios.mjs [scenarioId...]
//
// Prints "ok" on the final line and exits 0 when every selected scenario passes.

import { SCENARIOS, runScenario } from "../static/console/scenarios.js";

const env = {
  wsUrl: process.env.YANSHI_URL,
  httpBase: process.env.YANSHI_HTTP,
  businessLine: process.env.YANSHI_BUSINESS_LINE ?? "",
  target: process.env.YANSHI_TARGET ?? "dev",
  helper: process.env.YANSHI_HELPER ?? "helper",
  users: [
    { endUser: process.env.YANSHI_USER_A, token: process.env.YANSHI_TOKEN_A ?? "" },
    { endUser: process.env.YANSHI_USER_B, token: process.env.YANSHI_TOKEN_B ?? "" },
  ],
};
const only = process.argv.slice(2);
let failed = 0;
for (const s of SCENARIOS) {
  if (only.length && !only.includes(s.id)) continue;
  const r = await runScenario(s, env, (m) => console.log(`  ${m}`));
  const label = r.skipped ? "SKIP" : r.ok ? "PASS" : "FAIL";
  console.log(`${label} ${s.id} ${s.title} (${r.ms} ms)${r.error ? `: ${r.error}` : ""}`);
  if (!r.ok && !r.skipped) failed++;
}
console.log(failed ? `${failed} scenario(s) failed` : "ok");
process.exit(failed ? 1 : 0);
