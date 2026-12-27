import assert from "node:assert/strict";
import { rawDataToString } from "@openclaw/gateway-client/websocket-data";
import { asOptionalRecord } from "@openclaw/normalization-core/record-coerce";
import { expect, test, vi } from "vitest";
import { GATEWAY_CLIENT_CAPS } from "../../packages/gateway-protocol/src/client-info.js";
import type { SessionsMessagesSubscribeParams } from "../../packages/gateway-protocol/src/schema/sessions.js";
import {
  buildSlashCommandsFromEntries,
  type SlashCommandDef,
} from "../../ui/src/lib/chat/commands.ts";
import { refreshSlashCommands } from "../../ui/src/lib/chat/slash-command-catalog.ts";
import { syncSelectedSessionMessageSubscription } from "../../ui/src/pages/chat/chat-history-subscription.ts";
import { loadChatHistory } from "../../ui/src/pages/chat/chat-history.ts";
import { makeChatHost } from "../../ui/src/pages/chat/chat-host.test-support.ts";
import {
  applyChatCacheSnapshot,
  cacheChatSessionSnapshot,
} from "../../ui/src/pages/chat/session-message-cache.ts";
import {
  appendTranscriptMessage,
  appendTranscriptMessages,
} from "../config/sessions/session-accessor.js";
import * as auth from "./server.auth.test-helpers.js";
import { startGatewayServerHarness, type GatewayServerHarness } from "./server.e2e-ws-harness.js";
import { loadGatewaySessionEntryReadOnlyAsync } from "./session-utils-store.js";
import { installGatewayTestHooks, rpcReq } from "./test-helpers.js";

let harness: GatewayServerHarness;
installGatewayTestHooks({
  scope: "suite",
  setup: async () => {
    harness = await startGatewayServerHarness();
  },
  cleanup: async () => harness?.close(),
});

async function createTranscriptScope(ws: Parameters<typeof rpcReq>[0], key: string) {
  const created = await rpcReq(ws, "sessions.create", { key, agentId: "main" });
  expect(created.ok).toBe(true);
  const stored = await loadGatewaySessionEntryReadOnlyAsync(key, { agentId: "main" });
  assert(stored.entry?.sessionId);
  return {
    agentId: "main",
    sessionKey: key,
    sessionId: stored.entry.sessionId,
    storePath: stored.storePath,
  };
}

test("reconnects over the Gateway with legacy and compact cursor envelopes", async () => {
  const legacy = await harness.openClient();
  const compact = await harness.openClient({
    caps: [GATEWAY_CLIENT_CAPS.CHAT_HISTORY_COMPACT_DELTA],
  });
  const key = "agent:main:compact-loopback";
  const scope = await createTranscriptScope(legacy.ws, key);
  await appendTranscriptMessage(scope, {
    eventId: "initial",
    message: { role: "user", content: "Initial" },
  });
  const page = await rpcReq(legacy.ws, "chat.history", { sessionKey: key });
  expect(page.ok).toBe(true);
  const initial = asOptionalRecord(page.payload);
  assert(initial && typeof initial.deltaCursor === "string" && Array.isArray(initial.messages));
  await appendTranscriptMessage(scope, {
    eventId: "next-user",
    message: { role: "user", content: "Next" },
  });
  await appendTranscriptMessage(scope, {
    eventId: "next-assistant",
    message: { role: "assistant", content: "Reply", __openclaw: { runId: "loopback-run" } },
  });
  const subscribe = async (ws: typeof legacy.ws) => {
    const result = await rpcReq(ws, "sessions.messages.subscribe", {
      key,
      subscriptionId: "foreground",
      initialHistory: { cursor: initial.deltaCursor, limit: 80, maxBytes: 256 * 1024 },
    });
    expect(result.ok).toBe(true);
    const subscription = asOptionalRecord(result.payload);
    const history = asOptionalRecord(subscription?.initialHistory);
    expect(history?.ok).toBe(true);
    const delta = asOptionalRecord(history?.payload);
    assert(delta && Array.isArray(delta.messages));
    expect(delta.kind).toBe("delta");
    return delta;
  };
  const legacyDelta = await subscribe(legacy.ws);
  const compactDelta = await subscribe(compact.ws);
  assert(Array.isArray(legacyDelta.messages) && Array.isArray(compactDelta.messages));
  expect(legacyDelta.messages).toHaveLength(2);
  expect(compactDelta.messages).toHaveLength(2);
  expect(asOptionalRecord(legacyDelta.messages[0])?.session).toBeDefined();
  expect(asOptionalRecord(compactDelta.messages[0])?.session).toBeUndefined();
  expect(compactDelta.deltaCursor).toBe(legacyDelta.deltaCursor);
  const apply = async (response: unknown) => {
    const state = makeChatHost({
      sessionKey: key,
      requestHandlers: { "chat.history": () => response },
    });
    const snapshot = {
      deltaCursor: initial.deltaCursor as string,
      messages: initial.messages as unknown[],
      pagination: { hasMore: false, completeSnapshot: true } as const,
      sessionId: scope.sessionId,
    };
    applyChatCacheSnapshot(state, snapshot);
    cacheChatSessionSnapshot(state.chatMessagesBySession!, state, { sessionKey: key }, snapshot);
    await loadChatHistory(state);
    return state;
  };
  const legacyUi = await apply(legacyDelta);
  const compactUi = await apply(compactDelta);
  expect(compactUi.chatMessages).toEqual(legacyUi.chatMessages);
  expect(compactUi.chatMessages).toHaveLength(3);
  expect(compactUi.currentSessionId).toBe(scope.sessionId);
});

test.each([
  { id: auth.GATEWAY_CLIENT_NAMES.IOS_APP, platform: "ios" },
  { id: auth.GATEWAY_CLIENT_NAMES.ANDROID_APP, platform: "android" },
])(
  "keeps complete initial history in order without an opt-in for $id",
  async ({ id, platform }) => {
    const { ws } = await harness.openClient({
      client: { id, platform, mode: auth.GATEWAY_CLIENT_MODES.UI, version: "1.0.0" },
    });
    const key = "agent:main:native-history-" + id;
    const scope = await createTranscriptScope(ws, key);
    const rows = historyRows(20, 580);
    await appendTranscriptMessages(scope, { messages: rows.map((message) => ({ message })) });

    const response = await rpcReq(ws, "sessions.messages.subscribe", {
      key,
      initialHistory: { maxBytes: 256 * 1024 },
    });
    const history = readSubscriptionHistory(response);
    expect(history.messages.map(rowContent)).toEqual(rows);
    expect(history.hasMore).toBe(false);
    expect(history.boundedTail).toBeUndefined();
  },
);

function sampleBlock(index: number, repeat: number) {
  return { type: "text", text: `Row ${index + 1} ${"sample ".repeat(repeat)} end` };
}

function historyRows(count: number, lastRepeat: number) {
  return Array.from({ length: count }, (_, index) => ({
    role: index % 2 === 0 ? "user" : "assistant",
    content: [sampleBlock(index, index === count - 1 ? lastRepeat : 570)],
  }));
}

function rowContent(value: unknown) {
  const row = asOptionalRecord(value);
  return { role: row?.role, content: row?.content };
}

test("bounds only the opted-in browser subscription and pages back complete rows", async () => {
  const browser = {
    client: auth.CONTROL_UI_CLIENT,
    browserOrigin: auth.originForPort(harness.port),
  };
  const { ws, hello } = await harness.openClient({
    ...browser,
    caps: [GATEWAY_CLIENT_CAPS.CHAT_SUBSCRIPTION_TAIL, GATEWAY_CLIENT_CAPS.APPROVALS],
  });
  const legacy = await harness.openClient(browser);
  const key = "agent:main:browser-history";
  const scope = await createTranscriptScope(ws, key);
  const read = async (method: string, params: unknown) => {
    const { ok, payload } = await rpcReq(ws, method, params);
    expect(ok).toBe(true);
    assert(payload);
    return payload;
  };
  await read("chat.metadata", { sessionKey: key });
  const expected = historyRows(20, 1040);
  await appendTranscriptMessages(scope, { messages: expected.map((message) => ({ message })) });
  const request = { limit: 80, maxBytes: 256 * 1024 };
  const direct = await read("chat.startup", { sessionKey: key, ...request });
  assert(Array.isArray(direct.messages));
  expect(direct.messages.map(rowContent)).toEqual(expected);
  type InitialHistory = SessionsMessagesSubscribeParams["initialHistory"];
  const subscribe = (socket: typeof ws, initialHistory: InitialHistory, approvals = false) =>
    rpcReq(socket, "sessions.messages.subscribe", {
      key,
      ...(approvals ? { subscriptionId: "foreground", includeApprovals: true } : {}),
      initialHistory: { ...request, ...initialHistory },
    });
  const baselinePage = readSubscriptionHistory(
    await subscribe(legacy.ws, { knownState: {} }, true),
  );
  expect(baselinePage.messages.map(rowContent)).toEqual(expected);
  expect(baselinePage.boundedTail).toBeUndefined();
  const revision = asOptionalRecord(baselinePage.stateRevision)?.commands;
  assert(typeof revision === "string");
  const catalog = asOptionalRecord(baselinePage.metadata)?.commands;
  assert(Array.isArray(catalog) && catalog.length > 0);
  expect(asOptionalRecord(direct.metadata)?.commands).toEqual(catalog);
  const frames = new Map<string, number>();
  ws.on("message", (data) => {
    const raw = rawDataToString(data);
    const frame = asOptionalRecord(JSON.parse(raw));
    if (typeof frame?.id === "string") {
      frames.set(frame.id, Buffer.byteLength(raw));
    }
  });
  const readTail = async (knownState?: { commands?: string }) => {
    const response = await subscribe(ws, { knownState }, true);
    expect(response.payload).toMatchObject({
      approvalReplay: { sessionKey: key, approvals: [], truncated: false },
    });
    const page = readSubscriptionHistory(response);
    expect(page.boundedTail).toBe(true);
    const frameBytes = frames.get(response.id);
    assert(frameBytes !== undefined);
    const tailBytes = Buffer.byteLength(JSON.stringify(page.messages));
    expect(tailBytes).toBeLessThan(8 * 1024);
    expect(frameBytes).toBeLessThan(12_000);
    expect(frameBytes - tailBytes).toBeLessThan(12_000 - 8 * 1024);
    expect(page.messages.map(rowContent)).toEqual(expected.slice(-1));
    expect(page.hasMore).toBe(true);
    expect(page.activeLeafEntryId).toBe(baselinePage.activeLeafEntryId);
    expect(page.pendingInputs).toEqual(baselinePage.pendingInputs);
    expect(asOptionalRecord(page.metadata)?.commands).toBeUndefined();
    expect(asOptionalRecord(page.stateRevision)?.commands).toBe(
      knownState?.commands === revision ? revision : undefined,
    );
    return page;
  };
  const current = { commands: revision };
  await readTail();
  await readTail(current);
  await readTail({ commands: "stale" });
  const tail = await readTail({});
  const { deltaCursor: cursor, olderCursor, nextOffset } = tail;
  assert(typeof cursor === "string");
  assert(typeof olderCursor === "string" || typeof nextOffset === "number");
  const olderPage = await read("chat.history", {
    sessionKey: key,
    ...(typeof olderCursor === "string" ? { cursor: olderCursor } : { offset: nextOffset }),
  });
  assert(Array.isArray(olderPage.messages));
  expect([...olderPage.messages, ...tail.messages].map(rowContent)).toEqual(expected);
  const ui = makeChatHost({ sessionKey: key, requestHandlers: {} });
  vi.spyOn(ui.sessions, "subscribeMessages").mockResolvedValueOnce({
    key,
    agentId: null,
    initialHistory: { ok: true, payload: tail },
  });
  const admission = syncSelectedSessionMessageSubscription(ui, { initialHistory: true });
  await loadChatHistory(ui, { startup: true, deferBranches: true });
  expect(await admission).toBe(true);
  expect(ui.chatHistoryPagination).toMatchObject({ hasMore: true, boundedTail: true });
  expect(ui.request).not.toHaveBeenCalled();
  ui.request.mockImplementation(read);
  Object.defineProperty(ui.client, "hello", { value: hello });
  const onResolved = vi.fn<(commands: readonly SlashCommandDef[]) => void>();
  await refreshSlashCommands({ client: ui.client, agentId: "main", sessionKey: key, onResolved });
  expect(onResolved).toHaveBeenCalledOnce();
  expect(ui.request).toHaveBeenCalledExactlyOnceWith(
    "commands.list",
    expect.objectContaining({ sessionKey: key, agentId: "main", includeArgs: true }),
  );
  const commandLabels = (commands: readonly SlashCommandDef[]) =>
    commands.map(({ name, description }) => ({ name, description }));
  expect(commandLabels(onResolved.mock.calls[0]?.[0] ?? [])).toEqual(
    commandLabels(buildSlashCommandsFromEntries(catalog)),
  );
  const missed = historyRows(2, 890);
  await appendTranscriptMessages(scope, { messages: missed.map((message) => ({ message })) });
  const delta = readSubscriptionHistory(await subscribe(ws, { cursor, knownState: current }));
  expect(delta.kind).toBe("delta");
  expect(delta.messages.map((entry) => rowContent(asOptionalRecord(entry)?.message))).toEqual(
    missed,
  );
  const stale = await subscribe(ws, { cursor: "stale" });
  expect(stale).toMatchObject({
    ok: true,
    payload: { initialHistory: { ok: true, payload: { kind: "reset" } } },
  });
  for (const role of ["assistant", "user"]) {
    const oversized = {
      role,
      content: Array.from({ length: 3 }, (_, index) => sampleBlock(index, 650)),
    };
    await appendTranscriptMessage(scope, { message: oversized });
    for (const maxBytes of [request.maxBytes, 2048]) {
      const response = await subscribe(ws, { maxBytes });
      const page = readSubscriptionHistory(response);
      expect(frames.get(response.id)).toBeLessThan(12_000);
      expect(Buffer.byteLength(JSON.stringify(page.messages))).toBeLessThanOrEqual(
        Math.min(8 * 1024, maxBytes),
      );
      const meta = asOptionalRecord(asOptionalRecord(page.messages.at(-1))?.["__openclaw"]);
      expect(meta?.reason).toBe("oversized");
      assert(typeof meta?.id === "string");
      expect(page.hasMore).toBe(true);
      const result = await read("chat.message.get", { sessionKey: key, messageId: meta.id });
      expect(rowContent(result.message)).toEqual(oversized);
    }
  }
});

function readSubscriptionHistory(
  response: Awaited<ReturnType<typeof rpcReq>>,
): Record<string, unknown> & { messages: unknown[] } {
  expect(response.ok).toBe(true);
  const initial = asOptionalRecord(asOptionalRecord(response.payload)?.initialHistory);
  expect(initial?.ok).toBe(true);
  const page = asOptionalRecord(initial?.payload);
  assert(page && Array.isArray(page.messages));
  return { ...page, messages: page.messages };
}
