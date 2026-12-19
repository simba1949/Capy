/**
 * Zero-dependency TypeScript Plugin SDK for Capy JSON-RPC 2.0 stdio plugins.
 * Schema source of truth: ../openrpc.json
 */
import * as readline from "node:readline";

export interface JsonRpcRequest {
  jsonrpc: "2.0";
  id: number | string | null;
  method: string;
  params?: Record<string, unknown>;
}

export interface JsonRpcResponse {
  jsonrpc: "2.0";
  id: number | string | null;
  result?: unknown;
  error?: { code: number; message: string; data?: unknown };
}

export interface TransportPlan {
  url: string;
  method: string;
  headers: Record<string, string>;
  protocol: string;
  tier: string;
}

export interface RouterCandidateInfo {
  key: string;
  provider_id: string;
  group: string;
  model_id: string;
  priority: number;
  input_per_1m_usd: number;
  output_per_1m_usd: number;
  capability_score: number;
  billing_mode: string;
}

export function credentialPlaceholder(credId: string): string {
  return `{{capy:cred:${credId}}}`;
}

export type PluginHandler = (req: JsonRpcRequest) => Promise<unknown> | unknown;

export function runStdioPlugin(handler: PluginHandler): void {
  const rl = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });
  rl.on("line", async (line) => {
    const trimmed = line.trim();
    if (!trimmed) return;
    let req: JsonRpcRequest;
    try {
      req = JSON.parse(trimmed) as JsonRpcRequest;
    } catch (err) {
      const resp: JsonRpcResponse = {
        jsonrpc: "2.0",
        id: null,
        error: { code: -32700, message: String(err) },
      };
      process.stdout.write(`${JSON.stringify(resp)}\n`);
      return;
    }
    if (req.method === "sys/ping") {
      process.stdout.write(
        `${JSON.stringify({ jsonrpc: "2.0", id: req.id, result: { status: "ok", pid: process.pid } })}\n`
      );
      return;
    }
    try {
      const result = await handler(req);
      process.stdout.write(`${JSON.stringify({ jsonrpc: "2.0", id: req.id, result })}\n`);
    } catch (err) {
      process.stdout.write(
        `${JSON.stringify({
          jsonrpc: "2.0",
          id: req.id,
          error: { code: -32000, message: err instanceof Error ? err.message : String(err) },
        })}\n`
      );
    }
  });
}
