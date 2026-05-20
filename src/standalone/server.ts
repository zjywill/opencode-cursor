import { spawn, execFileSync } from "node:child_process";
import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import { LineBuffer } from "../streaming/line-buffer.js";
import { StreamToSseConverter, formatSseDone, formatSseChunk } from "../streaming/openai-sse.js";
import { parseStreamJsonLine } from "../streaming/parser.js";
import { isResult } from "../streaming/types.js";
import { buildPromptFromMessages } from "../proxy/prompt-builder.js";
import { extractCompletionFromStream } from "../streaming/extract.js";
import {
  extractOpenAiUsageFromResult,
  createChatCompletionUsageChunk,
  type OpenAiUsage,
} from "../usage.js";
import { resolveCursorAgentBinary, formatShellCommandForPlatform } from "../utils/binary.js";
import { parseAgentError, formatErrorForUser, stripAnsi } from "../utils/errors.js";
import { createLogger } from "../utils/logger.js";

const log = createLogger("standalone:server");

export type StandaloneOptions = {
  port?: number;
  host?: string;
  workspace?: string;
  force?: boolean;
};

export type StandaloneServer = {
  readonly url: string;
  close(): Promise<void>;
};

const DEFAULT_PORT = 32124;
const DEFAULT_HOST = "127.0.0.1";

export function startStandaloneServer(opts: StandaloneOptions = {}): Promise<StandaloneServer> {
  const port = opts.port ?? DEFAULT_PORT;
  const host = opts.host ?? DEFAULT_HOST;
  const workspace = opts.workspace ?? process.cwd();
  const force = opts.force ?? false;

  const server: Server = createServer((req, res) => {
    handleRequest(req, res, { workspace, force }).catch((error) => {
      const message = error instanceof Error ? error.message : String(error);
      log.error("Unhandled request error", { error: message });
      if (!res.headersSent) {
        res.writeHead(500, { "Content-Type": "application/json" });
      }
      if (!res.writableEnded) {
        res.end(JSON.stringify({ error: message }));
      }
    });
  });

  return new Promise((resolve, reject) => {
    const onError = (err: Error) => {
      server.off("listening", onListening);
      reject(err);
    };
    const onListening = () => {
      server.off("error", onError);
      const url = `http://${host}:${port}/v1`;
      log.info("Standalone server listening", { url });
      resolve({
        url,
        close: () => new Promise<void>((closeResolve) => server.close(() => closeResolve())),
      });
    };
    server.once("error", onError);
    server.once("listening", onListening);
    server.listen(port, host);
  });
}

type RequestContext = {
  workspace: string;
  force: boolean;
};

async function handleRequest(
  req: IncomingMessage,
  res: ServerResponse,
  ctx: RequestContext,
): Promise<void> {
  const url = new URL(req.url ?? "/", `http://${req.headers.host ?? "127.0.0.1"}`);
  const path = url.pathname;
  const method = req.method ?? "GET";

  if (path === "/health" && method === "GET") {
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ ok: true, workspace: ctx.workspace }));
    return;
  }

  if ((path === "/v1/models" || path === "/models") && method === "GET") {
    handleListModels(res);
    return;
  }

  if (path === "/v1/chat/completions" || path === "/chat/completions") {
    if (method !== "POST") {
      respondJsonError(res, 405, "Method not allowed");
      return;
    }
    await handleChatCompletion(req, res, ctx);
    return;
  }

  respondJsonError(res, 404, `Unsupported path: ${path}`);
}

function handleListModels(res: ServerResponse): void {
  try {
    const output = execFileSync(resolveCursorAgentBinary(), ["--list-models"], {
      encoding: "utf-8",
      timeout: 30_000,
    });
    const models: Array<{ id: string; object: "model"; created: number; owned_by: string }> = [];
    for (const line of stripAnsi(output).split("\n")) {
      const match = line.match(/^([a-z0-9.-]+)\s+-\s+(.+?)(?:\s+\((current|default)\))*\s*$/i);
      if (match) {
        models.push({
          id: match[1],
          object: "model",
          created: Math.floor(Date.now() / 1000),
          owned_by: "cursor",
        });
      }
    }
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ object: "list", data: models }));
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    log.error("Failed to list models", { error: message });
    respondJsonError(res, 500, "Failed to fetch models");
  }
}

async function handleChatCompletion(
  req: IncomingMessage,
  res: ServerResponse,
  ctx: RequestContext,
): Promise<void> {
  const raw = await readRequestBody(req);
  let body: any;
  try {
    body = raw.length > 0 ? JSON.parse(raw) : {};
  } catch (error) {
    respondJsonError(res, 400, "Invalid JSON body");
    return;
  }

  const messages: Array<any> = Array.isArray(body?.messages) ? body.messages : [];
  const stream = body?.stream === true;
  const tools: Array<any> = Array.isArray(body?.tools) ? body.tools : [];
  const model = normalizeModelName(body?.model);

  const prompt = buildPromptFromMessages(messages, tools, []);
  const cmd = [
    resolveCursorAgentBinary(),
    "--print",
    "--output-format",
    "stream-json",
    "--stream-partial-output",
    "--workspace",
    ctx.workspace,
    "--model",
    model,
  ];
  if (ctx.force) cmd.push("--force");

  const child = spawn(formatShellCommandForPlatform(cmd[0]), cmd.slice(1), {
    stdio: ["pipe", "pipe", "pipe"],
    shell: process.platform === "win32",
  });
  child.stdin.write(prompt);
  child.stdin.end();

  if (!stream) {
    await runNonStream(child, model, res);
    return;
  }
  await runStream(child, model, res);
}

async function runNonStream(
  child: ReturnType<typeof spawn>,
  model: string,
  res: ServerResponse,
): Promise<void> {
  const stdoutChunks: Buffer[] = [];
  const stderrChunks: Buffer[] = [];
  let spawnError: string | null = null;

  child.stdout!.on("data", (chunk) => stdoutChunks.push(Buffer.from(chunk)));
  child.stderr!.on("data", (chunk) => stderrChunks.push(Buffer.from(chunk)));
  child.on("error", (error) => {
    spawnError = String((error as Error)?.message ?? error);
  });

  const code: number | null = await new Promise((resolve) => {
    child.on("close", (exit) => resolve(exit));
  });

  const stdout = Buffer.concat(stdoutChunks).toString().trim();
  const stderr = Buffer.concat(stderrChunks).toString().trim();

  if (code !== 0 || spawnError !== null) {
    const errSource =
      stderr || stdout || spawnError || `cursor-agent exited with code ${String(code ?? "unknown")}`;
    const parsed = parseAgentError(errSource);
    const userError = formatErrorForUser(parsed);
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify(buildChatCompletion(model, userError)));
    return;
  }

  const completion = extractCompletionFromStream(stdout);
  res.writeHead(200, { "Content-Type": "application/json" });
  res.end(
    JSON.stringify(
      buildChatCompletion(
        model,
        completion.assistantText || stdout,
        completion.reasoningText || undefined,
        completion.usage,
      ),
    ),
  );
}

async function runStream(
  child: ReturnType<typeof spawn>,
  model: string,
  res: ServerResponse,
): Promise<void> {
  res.writeHead(200, {
    "Content-Type": "text/event-stream",
    "Cache-Control": "no-cache",
    Connection: "keep-alive",
  });

  const id = `cursor-acp-${Date.now()}`;
  const created = Math.floor(Date.now() / 1000);
  const converter = new StreamToSseConverter(model, { id, created });
  const lineBuffer = new LineBuffer();
  const stderrChunks: Buffer[] = [];
  let terminated = false;
  let usage: OpenAiUsage | undefined;
  let pendingToolCall = false;

  const terminateWithError = (message: string) => {
    if (terminated || res.writableEnded) return;
    res.write(formatSseChunk(buildErrorChunk(id, created, model, message)));
    res.write(formatSseDone());
    terminated = true;
    res.end();
    try {
      child.kill();
    } catch {
      /* ignore */
    }
  };

  child.stderr!.on("data", (chunk) => stderrChunks.push(Buffer.from(chunk)));
  child.on("error", (error) => {
    const errSource = String((error as Error)?.message ?? error);
    terminateWithError(formatErrorForUser(parseAgentError(errSource)));
  });

  const processLines = (lines: string[]): void => {
    for (const line of lines) {
      if (terminated || res.writableEnded) return;
      const event = parseStreamJsonLine(line);
      if (!event) continue;

      if (isResult(event)) {
        usage = extractOpenAiUsageFromResult(event) ?? usage;
      }

      for (const sse of converter.handleEvent(event)) {
        res.write(sse);
      }

      if (event.type === "tool_call") {
        pendingToolCall = true;
      }
    }
  };

  child.stdout!.on("data", (chunk) => {
    if (terminated) return;
    processLines(lineBuffer.push(Buffer.from(chunk)));
  });

  child.on("close", (code) => {
    if (terminated || res.writableEnded) return;
    processLines(lineBuffer.flush());

    if (code !== 0) {
      const stderrText = Buffer.concat(stderrChunks).toString().trim();
      const errSource = stderrText || `cursor-agent exited with code ${String(code ?? "unknown")}`;
      terminateWithError(formatErrorForUser(parseAgentError(errSource)));
      return;
    }

    const finishReason = pendingToolCall ? "tool_calls" : "stop";
    res.write(
      formatSseChunk({
        id,
        object: "chat.completion.chunk",
        created,
        model,
        choices: [{ index: 0, delta: {}, finish_reason: finishReason }],
      }),
    );
    if (usage !== undefined) {
      res.write(formatSseChunk(createChatCompletionUsageChunk(id, created, model, usage)));
    }
    res.write(formatSseDone());
    terminated = true;
    res.end();
  });
}

function readRequestBody(req: IncomingMessage): Promise<string> {
  return new Promise((resolve, reject) => {
    let body = "";
    req.setEncoding("utf-8");
    req.on("data", (chunk: string) => {
      body += chunk;
    });
    req.on("end", () => resolve(body));
    req.on("error", reject);
  });
}

function normalizeModelName(value: unknown): string {
  if (typeof value !== "string" || value.trim() === "") return "auto";
  return value.replace(/^cursor-acp\//, "");
}

function buildChatCompletion(
  model: string,
  content: string,
  reasoningContent?: string,
  usage?: OpenAiUsage,
) {
  const message: { role: "assistant"; content: string; reasoning_content?: string } = {
    role: "assistant",
    content,
  };
  if (reasoningContent && reasoningContent.length > 0) {
    message.reasoning_content = reasoningContent;
  }
  const response: any = {
    id: `cursor-acp-${Date.now()}`,
    object: "chat.completion",
    created: Math.floor(Date.now() / 1000),
    model,
    choices: [{ index: 0, message, finish_reason: "stop" }],
  };
  if (usage !== undefined) response.usage = usage;
  return response;
}

function buildErrorChunk(id: string, created: number, model: string, content: string) {
  return {
    id,
    object: "chat.completion.chunk",
    created,
    model,
    choices: [{ index: 0, delta: { content }, finish_reason: "stop" }],
  };
}

function respondJsonError(res: ServerResponse, status: number, message: string): void {
  res.writeHead(status, { "Content-Type": "application/json" });
  res.end(JSON.stringify({ error: message }));
}
