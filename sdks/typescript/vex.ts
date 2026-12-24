/** VEX TypeScript Thin Adapter — auto-spawns vexd or connects to VEX_URL + OpenAI-Node fetch wrapper. */
import { spawn, ChildProcess } from "node:child_process";

export interface VexCallOpts {
  trigger: string; resource: string; action: string; maxCost: number;
  method?: string; body?: string; headers?: Record<string, string>; deadlineMs?: number; coalesce?: boolean;
}

export class VexGate {
  private proc?: ChildProcess;
  private endpoint: string;
  public readonly unixSocket?: string;
  constructor(endpoint?: string, private rootId = "root", private epoch = 0) {
    const raw = (endpoint ?? process.env.VEX_URL ?? "http://127.0.0.1:4100").replace(/\/+$/, "");
    if (raw.startsWith("unix://")) {
      this.unixSocket = raw.slice("unix://".length);
      this.endpoint = "http://localhost";
    } else {
      this.endpoint = raw;
    }
  }

  async start(binPath = "vexd"): Promise<void> {
    if (process.env.VEX_URL || this.unixSocket || (await this.healthy())) return;
    this.proc = spawn(binPath, [], { env: { ...process.env, VEX_LISTEN: this.endpoint.replace("http://", "") }, stdio: "ignore" });
    for (let i = 0; i < 30; i++) { if (await this.healthy()) return; await new Promise((r) => setTimeout(r, 50)); }
    throw new Error("vexd failed to become healthy");
  }

  private async healthy(): Promise<boolean> {
    try { return (await fetch(`${this.endpoint}/_vex/health`)).ok; } catch { return false; }
  }

  async call(path: string, opts: VexCallOpts): Promise<Response> {
    const headers: Record<string, string> = {
      ...(opts.headers ?? {}), "X-VEX-Trigger": opts.trigger, "X-VEX-Resource": opts.resource,
      "X-VEX-Action": opts.action, "X-VEX-Epoch": String(this.epoch),
      "X-VEX-MaxCost": String(opts.maxCost), "X-VEX-RootId": this.rootId,
    };
    if (opts.deadlineMs !== undefined) headers["X-VEX-Deadline-Ms"] = String(opts.deadlineMs);
    if (opts.coalesce) headers["X-VEX-Coalesce"] = "true";
    return fetch(`${this.endpoint}${path}`, { method: opts.method ?? "POST", body: opts.body, headers });
  }

  close(): void { this.proc?.kill("SIGTERM"); }
}

export interface VexFetchDefaults {
  resource?: string; action?: string; maxCost?: number; trigger?: string; coalesce?: boolean;
}

/** 1-line drop-in fetch wrapper for OpenAI-Node / MCP: `new OpenAI({ fetch: createVexFetch(gate) })` */
export function createVexFetch(gate: VexGate, defaults: VexFetchDefaults = {}): typeof fetch {
  let seq = 0;
  const { resource = "openai:api", action = "complete", maxCost = 100 } = defaults;
  return (input: RequestInfo | URL, init?: RequestInit) => {
    const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
    const path = new URL(url).pathname;
    const bodyStr = typeof init?.body === "string" ? init.body : undefined;
    // Derive stable trigger across SDK retries of the same request body if trigger is not pinned.
    const trig = defaults.trigger ?? (bodyStr ? `auto_${Buffer.from(path + bodyStr).toString("base64url").slice(0, 24)}` : `req_${++seq}`);
    return gate.call(path, {
      resource, action, maxCost, trigger: trig,
      method: init?.method ?? "POST", body: bodyStr, coalesce: defaults.coalesce,
    });
  };
}
