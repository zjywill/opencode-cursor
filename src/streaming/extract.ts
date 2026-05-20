import { MixedDeltaTracker } from "./delta-tracker.js";
import { parseStreamJsonLine } from "./parser.js";
import {
  extractText,
  extractThinking,
  isAssistantText,
  isResult,
  isThinking,
} from "./types.js";
import { extractOpenAiUsageFromResult, type OpenAiUsage } from "../usage.js";

export type ExtractedCompletion = {
  assistantText: string;
  reasoningText: string;
  usage?: OpenAiUsage;
};

/**
 * Aggregate a cursor-agent stream-json transcript into a single completion.
 * Partial deltas (with `timestamp_ms`) are stitched via MixedDeltaTracker;
 * a final non-partial event replaces partial buffers only when no partials
 * arrived first.
 */
export function extractCompletionFromStream(output: string): ExtractedCompletion {
  const lines = output.split("\n");
  let assistantText = "";
  let reasoningText = "";
  let usage: OpenAiUsage | undefined;
  let sawAssistantPartials = false;
  let sawThinkingPartials = false;
  const tracker = new MixedDeltaTracker();

  for (const line of lines) {
    const event = parseStreamJsonLine(line);
    if (!event) continue;

    if (isAssistantText(event)) {
      const text = extractText(event);
      if (text) {
        const isPartial = typeof (event as any).timestamp_ms === "number";
        if (isPartial) {
          sawAssistantPartials = true;
          assistantText += tracker.nextText(text);
        } else if (!sawAssistantPartials) {
          assistantText = text;
        }
      }
    }

    if (isThinking(event)) {
      const thinking = extractThinking(event);
      if (thinking) {
        const isPartial = typeof (event as any).timestamp_ms === "number";
        if (isPartial) {
          sawThinkingPartials = true;
          reasoningText += tracker.nextThinking(thinking);
        } else if (!sawThinkingPartials) {
          reasoningText = thinking;
        }
      }
    }

    if (isResult(event)) {
      usage = extractOpenAiUsageFromResult(event) ?? usage;
    }
  }

  return { assistantText, reasoningText, usage };
}
