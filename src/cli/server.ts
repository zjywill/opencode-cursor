#!/usr/bin/env node
import { startStandaloneServer } from "../standalone/server.js";

type ParsedArgs = {
  port?: number;
  host?: string;
  workspace?: string;
  force: boolean;
  help: boolean;
};

function parseArgs(argv: string[]): ParsedArgs {
  const result: ParsedArgs = { force: false, help: false };
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    switch (arg) {
      case "-h":
      case "--help":
        result.help = true;
        break;
      case "--port": {
        const value = argv[++i];
        const port = Number.parseInt(value ?? "", 10);
        if (!Number.isFinite(port) || port <= 0 || port > 65535) {
          throw new Error(`Invalid --port value: ${value}`);
        }
        result.port = port;
        break;
      }
      case "--host":
        result.host = argv[++i];
        if (result.host === undefined || result.host === "") {
          throw new Error("Missing value for --host");
        }
        break;
      case "--workspace":
        result.workspace = argv[++i];
        if (result.workspace === undefined || result.workspace === "") {
          throw new Error("Missing value for --workspace");
        }
        break;
      case "--force":
        result.force = true;
        break;
      default:
        throw new Error(`Unknown argument: ${arg}`);
    }
  }
  return result;
}

function printHelp(): void {
  process.stdout.write(
    [
      "cursor-acp-server — standalone OpenAI-compatible proxy for cursor-agent",
      "",
      "Usage: cursor-acp-server [options]",
      "",
      "Options:",
      "  --port <number>     Listen port (default: 32124)",
      "  --host <addr>       Listen host (default: 127.0.0.1)",
      "  --workspace <path>  Workspace directory passed to cursor-agent (default: cwd)",
      "  --force             Pass --force to cursor-agent (allow all tools)",
      "  -h, --help          Show this help",
      "",
      "Endpoints:",
      "  GET  /health",
      "  GET  /v1/models",
      "  POST /v1/chat/completions",
      "",
    ].join("\n"),
  );
}

async function main(): Promise<void> {
  let args: ParsedArgs;
  try {
    args = parseArgs(process.argv.slice(2));
  } catch (error) {
    process.stderr.write(`${error instanceof Error ? error.message : String(error)}\n`);
    process.exit(2);
  }

  if (args.help) {
    printHelp();
    return;
  }

  const server = await startStandaloneServer({
    port: args.port,
    host: args.host,
    workspace: args.workspace,
    force: args.force,
  });

  process.stdout.write(`cursor-acp-server listening at ${server.url}\n`);

  const shutdown = async (signal: NodeJS.Signals) => {
    process.stdout.write(`\nReceived ${signal}, shutting down...\n`);
    try {
      await server.close();
    } finally {
      process.exit(0);
    }
  };
  process.on("SIGINT", shutdown);
  process.on("SIGTERM", shutdown);
}

main().catch((error) => {
  process.stderr.write(`${error instanceof Error ? error.stack ?? error.message : String(error)}\n`);
  process.exit(1);
});
