import { asNullableRecord } from "@openclaw/normalization-core/record-coerce";
import { readTranscriptDisplayPosition } from "../../../../src/chat/transcript-display-position.ts";
import type { AssistantMessageDisclosure } from "./components/chat-message-text-preparation.ts";

export const tailEntryRetries = new WeakMap<object, AssistantMessageDisclosure>();

export function pendingTailEntry(message: unknown): message is object {
  return asNullableRecord(asNullableRecord(message)?.["__openclaw"])?.boundedTail === true;
}

export function boundedHistoryRow(message: unknown) {
  const m = asNullableRecord(message);
  const meta = asNullableRecord((m?.role === "user" || m?.role === "assistant") && m["__openclaw"]);
  return meta?.truncated === true && meta.reason === "oversized"
    ? { ...m, __openclaw: { ...meta, boundedTail: true } }
    : message;
}

export function nativeHistoryMessagePosition(message: unknown) {
  return readTranscriptDisplayPosition(
    asNullableRecord(asNullableRecord(message)?.["__openclaw"])?.transcriptPosition,
  );
}

export function chatHistoryTrimOrder(messages: readonly unknown[]): Uint32Array | undefined {
  const positions = messages.map(nativeHistoryMessagePosition);
  let order: Uint32Array | undefined;
  for (let start = 0; start < positions.length;) {
    const first = positions[start];
    let end = start + 1;
    if (first) {
      let previous = first;
      let relocated = Boolean(first.activity);
      let inverted = false;
      while (end < positions.length) {
        const next = positions[end];
        if (!next || next.source !== first.source) {
          break;
        }
        inverted ||= next.rawSeq < previous.rawSeq;
        relocated ||= Boolean(next.activity);
        previous = next;
        end++;
      }
      if (relocated && inverted) {
        order ??= Uint32Array.from({ length: messages.length }, (_, index) => index);
        const physical = order
          .subarray(start, end)
          .toSorted((a, b) => positions[a]!.rawSeq - positions[b]!.rawSeq);
        order.set(physical, start);
      }
    }
    start = end;
  }
  return order;
}

export type ChatHistoryPagination =
  | { hasMore: false; totalMessages?: number; completeSnapshot?: true }
  | {
      hasMore: true;
      boundedTail?: true;
      olderCursor?: string;
      needsBoundary?: true;
      nextOffset?: number;
      totalMessages?: number;
    };

export type ChatHistoryCursor = {
  cursor: string;
  snapshotKey: string;
  sessionId: string | null;
};

export function trimmedChatHistoryPagination(
  pagination: ChatHistoryPagination,
): ChatHistoryPagination {
  return {
    hasMore: true,
    needsBoundary: true,
    ...(pagination.hasMore && pagination.boundedTail ? { boundedTail: true } : {}),
    ...(pagination.totalMessages !== undefined ? { totalMessages: pagination.totalMessages } : {}),
  };
}

export function sameChatHistoryPagination(
  left: ChatHistoryPagination,
  right: ChatHistoryPagination,
): boolean {
  if (left.hasMore !== right.hasMore || left.totalMessages !== right.totalMessages) {
    return false;
  }
  if (left.hasMore && right.hasMore) {
    return (
      left.nextOffset === right.nextOffset &&
      left.olderCursor === right.olderCursor &&
      left.needsBoundary === right.needsBoundary &&
      left.boundedTail === right.boundedTail
    );
  }
  return !left.hasMore && !right.hasMore && left.completeSnapshot === right.completeSnapshot;
}
