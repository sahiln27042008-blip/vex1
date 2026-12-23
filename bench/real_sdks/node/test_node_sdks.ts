 vimport OpenAI from "openai";
import * as mcpPkg from "@modelcontextprotocol/sdk/client/index.js";
import { VexGate, createVexFetch } from "../../../sdks/typescript/vex.ts";
import fs from "node:fs";
import path from "node:path";

const UPSTREAM = process.env.WIRETRAP_URL ?? "http://127.0.0.1:18500";
const VEX_URL = process.env.VEX_URL ?? "http://127.0.0.1:14500";

async function resetFault(mode: string) {
  await fetch(`${UPSTREAM}/_fault/reset`, { method: "POST", body: JSON.stringify({ mode }) });
}
async function getStats() {
  return (await (await fetch(`${UPSTREAM}/_fault/stats`)).json()) as {
    chat_commits: number; charge_commits: number; oauth_hits: number; billed_tokens: number;
  };
}
async function getReceipts() {
  return (await (await fetch(`${VEX_URL}/vex/receipts`)).json()) as any[];
}

async function runCase1() {
  const baselineRuns: number[] = [];
  const vexRuns: { commits: number; receipt_ok: boolean }[] = [];

  for (let i = 1; i <= 3; i++) {
    // Baseline: vexd OFF
    await resetFault("post_commit_503");
    const baseClient = new OpenAI({ apiKey: "sk-test", baseURL: `${UPSTREAM}/v1`, maxRetries: 2 });
    try {
      await baseClient.chat.completions.create({
        model: "gpt-4o",
        messages: [{ role: "user", content: `case1_base_${i}` }],
      });
    } catch { /* expected 503 after retries */ }
    const stBase = await getStats();
    baselineRuns.push(stBase.chat_commits);

    // VEX: vexd ON via createVexFetch
    await resetFault("post_commit_503");
    const gate = new VexGate(VEX_URL, `r_c1_${i}`, 0);
    const vexClient = new OpenAI({
      apiKey: "sk-test",
      baseURL: `${VEX_URL}/v1`,
      maxRetries: 2,
      fetch: createVexFetch(gate, { resource: "openai:chat", action: "complete", maxCost: 100, trigger: `c1_vex_${i}` }),
    });
    try {
      await vexClient.chat.completions.create({
        model: "gpt-4o",
        messages: [{ role: "user", content: `case1_vex_${i}` }],
      });
    } catch { /* expected 503/409 */ }
    const stVex = await getStats();
    const rcpts = await getReceipts();
    const hasSig = rcpts.some((r) => r.trigger === `c1_vex_${i}` && r.status === "Unknown" && r.signature_hex);
    vexRuns.push({ commits: stVex.chat_commits, receipt_ok: hasSig });
  }
  return { baselineRuns, vexRuns };
}

async function runCase4() {
  // Reference real @modelcontextprotocol/sdk import to confirm installed & loadable
  if (!mcpPkg.Client) throw new Error("mcp-ts-sdk Client missing");

  const baselineHits: number[] = [];
  const vexHits: number[] = [];

  for (let i = 1; i <= 3; i++) {
    await resetFault("oauth_stampede");
    await Promise.all(
      Array.from({ length: 5 }, () =>
        fetch(`${UPSTREAM}/oauth/token`, { method: "POST", body: JSON.stringify({ grant_type: "refresh_token" }) })
      )
    );
    baselineHits.push((await getStats()).oauth_hits);

    await resetFault("oauth_stampede");
    const gate = new VexGate(VEX_URL, `r_c4_${i}`, 0);
    const vFetch = createVexFetch(gate, { resource: "oauth:token", action: "refresh", maxCost: 1, coalesce: true });
    const resps = await Promise.all(
      Array.from({ length: 5 }, () =>
        vFetch(`${VEX_URL}/oauth/token`, { method: "POST", body: JSON.stringify({ grant_type: "refresh_token" }) })
      )
    );
    for (const r of resps) {
      if (r.status !== 200) throw new Error(`Case 4 expected 200, got ${r.status}`);
      const j = (await r.json()) as { access_token: string };
      if (j.access_token !== "tok_real_123") throw new Error("Case 4 bad token");
    }
    vexHits.push((await getStats()).oauth_hits);
  }
  return { baselineHits, vexHits };
}

async function runCase5() {
  const runs: { ok: boolean; chunks: string; receipt_ok: boolean }[] = [];
  for (let i = 1; i <= 3; i++) {
    await resetFault("safe");
    const gate = new VexGate(VEX_URL, `r_c5_${i}`, 0);
    const vexClient = new OpenAI({
      apiKey: "sk-test",
      baseURL: `${VEX_URL}/v1`,
      maxRetries: 0,
      fetch: createVexFetch(gate, { resource: "openai:chat", action: "stream", maxCost: 50, trigger: `c5_safe_${i}` }),
    });
    const stream = await vexClient.chat.completions.create({
      model: "gpt-4o",
      messages: [{ role: "user", content: `safe_${i}` }],
      stream: true,
    });
    let text = "";
    for await (const chunk of stream) {
      text += chunk.choices[0]?.delta?.content ?? "";
    }
    await new Promise((r) => setTimeout(r, 30));
    const rcpts = await getReceipts();
    const hasSig = rcpts.some((r) => r.trigger === `c5_safe_${i}` && r.status === "Committed" && r.signature_hex);
    runs.push({ ok: text === "VEX verified", chunks: text, receipt_ok: hasSig });
  }
  return runs;
}

async function main() {
  const pkgJson = JSON.parse(fs.readFileSync(path.join(process.cwd(), "package.json"), "utf8"));
  const case1 = await runCase1();
  const case4 = await runCase4();
  const case5 = await runCase5();
  console.log(JSON.stringify({
    versions: {
      openai: pkgJson.dependencies?.openai,
      mcp_sdk: pkgJson.dependencies?.["@modelcontextprotocol/sdk"],
    },
    case1,
    case4,
    case5,
  }, null, 2));
}

main().catch((e) => { console.error(e); process.exit(1); });

