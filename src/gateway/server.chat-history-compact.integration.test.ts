import assert from "node:assert/strict";
import { rawDataToString } from "@openclaw/gateway-client/websocket-data";
import { asOptionalRecord } from "@openclaw/normalization-core/record-coerce";
import { sleepWithAbort } from "@openclaw/retry";
import { expect, onTestFinished, test, vi } from "vitest";
import { GATEWAY_CLIENT_CAPS } from "../../packages/gateway-protocol/src/client-info.js";
import type { SessionsMessagesSubscribeParams } from "../../packages/gateway-protocol/src/schema/sessions.js";
import { GatewayRequestError } from "../../ui/src/api/gateway-connect-errors.ts";
import { buildSlashCommandsFromEntries } from "../../ui/src/lib/chat/commands.ts";
import { refreshSlashCommands } from "../../ui/src/lib/chat/slash-command-catalog.ts";
import { syncSelectedSessionMessageSubscription } from "../../ui/src/pages/chat/chat-history-subscription.ts";
import { loadChatHistory } from "../../ui/src/pages/chat/chat-history.ts";
import { makeChatHost } from "../../ui/src/pages/chat/chat-host.test-support.ts";
import { signedText, text } from "../../ui/src/pages/chat/chat-thread-fixtures.test-support.ts";
import {
  applyChatCacheSnapshot,
  cacheChatSessionSnapshot,
} from "../../ui/src/pages/chat/session-message-cache.ts";
import { appendTranscriptMessage } from "../config/sessions/session-accessor.js";
import { appendTranscriptMessages } from "../config/sessions/session-accessor.transcript-turn.js";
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

test("reconnects over the Gateway with legacy and compact cursor envelopes", async () => {
  const legacy = await harness.openClient();
  const compact = await harness.openClient({
    caps: [GATEWAY_CLIENT_CAPS.CHAT_HISTORY_COMPACT_DELTA],
  });
  const key = "agent:main:compact-loopback";
  const created = await rpcReq(legacy.ws, "sessions.create", { key, agentId: "main" });
  expect(created.ok).toBe(true);
  const stored = await loadGatewaySessionEntryReadOnlyAsync(key, { agentId: "main" });
  assert(stored.entry?.sessionId);
  const scope = {
    agentId: "main",
    sessionKey: key,
    sessionId: stored.entry.sessionId,
    storePath: stored.storePath,
  };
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

test("bounds only the opted-in browser subscription and pages back complete rows", async () => {
  const block = (n: number, i: number) => text(`Row ${i + 1} ${"sample ".repeat(n)}end`);
  const rows = (...sizes: number[]) =>
    sizes.map((n, i) => ({ role: i % 2 ? "assistant" : "user", content: [block(n, i)] }));
  const web = { client: auth.CONTROL_UI_CLIENT, browserOrigin: auth.originForPort(harness.port) };
  const caps = [GATEWAY_CLIENT_CAPS.CHAT_SUBSCRIPTION_TAIL, GATEWAY_CLIENT_CAPS.APPROVALS];
  const { ws, hello } = await harness.openClient({ ...web, caps });
  const key = "agent:main:browser-history";
  const read = async (method: string, params: unknown) => {
    const { ok, payload } = await rpcReq(ws, method, params);
    assert(ok && payload);
    return payload;
  };
  const { sessionId } = await read("sessions.create", { key, agentId: "main" });
  assert(typeof sessionId === "string");
  const scope = { agentId: "main", sessionKey: key, sessionId };
  const save = (items: ReturnType<typeof rows>) =>
    appendTranscriptMessages(scope, { messages: items.map((message) => ({ message })) });
  await read("chat.metadata", { sessionKey: key });
  const expected = rows(...Array<number>(19).fill(570), 1040);
  await save(expected);
  const request = { limit: 80, maxBytes: 256 * 1024 };
  const direct = await read("chat.startup", { sessionKey: key, ...request });
  expect(direct.messages).toMatchObject(expected);
  const frames = new Map<unknown, number>();
  ws.on("message", (data) => {
    const raw = rawDataToString(data);
    frames.set(asOptionalRecord(JSON.parse(raw))?.id, Buffer.byteLength(raw));
  });
  type Page = Record<string, unknown> & { messages: unknown[] };
  type Receipt = { initialHistory: { ok: boolean; payload: Page }; approvalReplay?: unknown };
  const foreground = { subscriptionId: "foreground", includeApprovals: true };
  type Opening = SessionsMessagesSubscribeParams["initialHistory"];
  const subscribe = async (input: Opening, socket = ws, options?: typeof foreground) => {
    const body = { key, ...options, initialHistory: { ...request, ...input } };
    const { id, ok, payload } = await rpcReq<Receipt>(socket, "sessions.messages.subscribe", body);
    assert(ok && payload?.initialHistory.ok === true);
    const page = payload.initialHistory.payload;
    assert(page.kind === "reset" || Array.isArray(page.messages));
    return { page, bytes: frames.get(id) ?? Infinity, replay: payload.approvalReplay };
  };
  const { IOS_APP, ANDROID_APP } = auth.GATEWAY_CLIENT_NAMES;
  for (const [platform, id] of Object.entries({ ios: IOS_APP, android: ANDROID_APP })) {
    const client = { id, platform, mode: auth.GATEWAY_CLIENT_MODES.UI, version: "1.0.0" };
    const native = await harness.openClient({ client });
    const { page } = await subscribe({ limit: undefined }, native.ws);
    expect(page, id).toMatchObject({ messages: expected, hasMore: false });
    expect(page.boundedTail).toBeUndefined();
  }
  const { ws: legacy } = await harness.openClient(web);
  const { page: base } = await subscribe({ knownState: {} }, legacy, foreground);
  expect(base.messages).toMatchObject(expected);
  expect(base.boundedTail).toBeUndefined();
  const revision = asOptionalRecord(base.stateRevision)?.commands;
  const catalog = asOptionalRecord(base.metadata)?.commands;
  assert(typeof revision === "string" && Array.isArray(catalog) && catalog.length > 0);
  expect(asOptionalRecord(direct.metadata)?.commands).toEqual(catalog);
  const current = { commands: revision };
  let tail: Page | undefined;
  for (const knownState of [undefined, current, { commands: "stale" }, {}]) {
    const { page, bytes, replay } = await subscribe({ knownState }, ws, foreground);
    expect(replay).toMatchObject({ sessionKey: key, approvals: [], truncated: false });
    const tailBytes = Buffer.byteLength(JSON.stringify(page.messages));
    expect(tailBytes).toBeLessThan(8192);
    expect(bytes).toBeLessThan(12000);
    expect(bytes - tailBytes).toBeLessThan(12000 - 8192);
    expect(page).toMatchObject({ messages: expected.slice(-1), boundedTail: true, hasMore: true });
    expect(page.activeLeafEntryId).toBe(base.activeLeafEntryId);
    expect(page.pendingInputs).toEqual(base.pendingInputs);
    expect(asOptionalRecord(page.metadata)?.commands).toBeUndefined();
    const retained = knownState === current ? revision : undefined;
    expect(asOptionalRecord(page.stateRevision)?.commands).toBe(retained);
    tail = page;
  }
  assert(typeof tail?.deltaCursor === "string" && typeof tail.olderCursor === "string");
  const { deltaCursor: cursor, olderCursor } = tail;
  const older = await read("chat.history", { sessionKey: key, cursor: olderCursor });
  assert(Array.isArray(older.messages));
  expect([...older.messages, ...tail.messages]).toMatchObject(expected);
  const ui = makeChatHost({ sessionKey: key, requestHandlers: {} });
  const error = { code: "UNAVAILABLE", message: "busy", retryable: true };
  const failure = { ok: false as const, error, boundedTail: true };
  const hydrate = async (payload?: Page, lateCursor = false) => {
    const initialHistory = payload ? { ok: true as const, payload } : failure;
    const receipt = sleepWithAbort(payload ? 0 : 2700).then(() => ({ key, initialHistory }));
    vi.spyOn(ui.sessions, "subscribeMessages").mockReturnValueOnce(receipt);
    const cached = ui.chatHistoryCursor;
    ui.chatHistoryCursor = payload?.kind ? cached : undefined;
    const ready = syncSelectedSessionMessageSubscription(ui, { initialHistory: true, force: true });
    if (lateCursor) {
      ui.chatHistoryCursor = cached;
    }
    await loadChatHistory(ui, { startup: true, deferBranches: true });
    expect(await ready).toBe(true);
  };
  await hydrate(tail);
  expect(ui.chatHistoryPagination).toMatchObject({ hasMore: true, boundedTail: true });
  expect(ui.request).not.toHaveBeenCalled();
  ui.request.mockImplementation(read);
  Object.defineProperty(ui.client, "hello", { value: hello });
  const onResolved = vi.fn();
  await refreshSlashCommands({ client: ui.client, agentId: "main", sessionKey: key, onResolved });
  const labels = buildSlashCommandsFromEntries(catalog).map(({ name, description }) =>
    expect.objectContaining({ name, description }),
  );
  expect(onResolved).toHaveBeenCalledExactlyOnceWith(labels);
  const commands = { sessionKey: key, agentId: "main", includeArgs: true };
  expect(ui.request.mock.calls).toMatchObject([["commands.list", commands]]);
  const missed = rows(40, 40, 1100);
  const progress = missed[1]?.content[0];
  assert(missed[1] && progress);
  const note = { runId: "active", itemId: "progress" };
  Object.assign(missed[1], { openclawStreamFallback: { ...note, source: "segment" } });
  await save(missed.slice(0, 1));
  const { page: delta } = await subscribe({ cursor, knownState: current });
  expect(delta).toMatchObject({ kind: "delta", messages: [{ message: missed[0] }] });
  await hydrate(delta);
  expect(ui.chatHistoryPagination.totalMessages).toBe(20);
  await save(missed.slice(1));
  const { page: next } = await subscribe(request);
  const inFlightRun = { runId: "active", text: "Live reply", events: [] };
  ui.request.mockClear().mockImplementationOnce((method, params) => {
    expect.soft(ui.chatMessages).toMatchObject(missed.slice(-1));
    expect.soft(ui.chatStream).toBe(inFlightRun.text);
    ui.chatStreamSegments = [{ ...note, text: progress.text, ts: 1 }];
    expect.soft(ui.chatHistoryPagination).toMatchObject({ olderCursor: next.olderCursor });
    return read(method, params);
  });
  const running = { status: "running", hasActiveRun: true, activeRunIds: [inFlightRun.runId] };
  const sessionInfo = { ...asOptionalRecord(next.sessionInfo), ...running };
  await hydrate({ ...next, sessionInfo, inFlightRun });
  await vi.waitFor(() => expect(ui.chatMessages).toMatchObject([...expected.slice(-1), ...missed]));
  expect(ui.chatStreamSegments).toEqual([]);
  const gap = { cursor: next.olderCursor, limit: 2, maxBytes: 8192 };
  expect(ui.request.mock.calls).toMatchObject([["chat.history", gap, expect.anything()]]);
  expect(ui.chatHistoryPagination).toMatchObject({ olderCursor, boundedTail: true });
  const { page: reset } = await subscribe({ cursor: "stale" });
  expect(reset.kind).toBe("reset");
  const summary = [
    signedText("Checking the museum schedule.".padEnd(6144, "a"), "commentary", "checking"),
    signedText("Use the north entrance.".padEnd(5120, "b"), "final_answer", "answer"),
  ];
  await save([{ role: "assistant", content: summary }]);
  const parts = (await subscribe(request, legacy)).page.messages.slice(-2);
  const progressRow = { openclawStreamFallback: { itemId: "checking" } };
  expect(parts).toMatchObject([progressRow, { role: "assistant" }]);
  await hydrate((await subscribe(request)).page);
  await vi.waitFor(() => expect(ui.chatMessages.slice(-2)).toEqual(parts));
  for (const row of missed.slice(0, 2)) {
    const message = { role: row.role, content: [650, 650, 650].map(block) };
    await save([{ ...row, ...message }]);
    const { page: ordinary } = await subscribe(request, legacy);
    const restored = () => expect(ui.chatMessages.at(-1)).toEqual(ordinary.messages.at(-1));
    for (const maxBytes of [request.maxBytes, 2048]) {
      const { page, bytes } = await subscribe({ maxBytes });
      expect(bytes).toBeLessThan(12000);
      const budget = Math.min(maxBytes, 8192);
      expect(Buffer.byteLength(JSON.stringify(page.messages))).toBeLessThanOrEqual(budget);
      const meta = asOptionalRecord(asOptionalRecord(page.messages.at(-1))?.["__openclaw"]);
      assert(page.hasMore === true && meta?.reason === "oversized" && typeof meta.id === "string");
      await hydrate(page, maxBytes === request.maxBytes);
      const marked = { ...meta, truncated: true, boundedTail: true };
      expect(ui.chatMessages.at(-1)).toMatchObject({ role: row.role, __openclaw: marked });
      await vi.waitFor(restored);
      const full = await read("chat.message.get", { sessionKey: key, messageId: meta.id });
      expect(full.message).toMatchObject(message);
    }
    const { page: clipped } = await subscribe(request);
    assert(typeof clipped.deltaCursor === "string");
    await hydrate({ ...clipped, windowReset: true }).then(() => vi.waitFor(restored));
    ui.request.mockRejectedValueOnce(new GatewayRequestError(error));
    await hydrate(clipped);
    await vi.waitFor(restored);
    expect(ui.chatMessages).not.toContainEqual(parts[0]);
    const { page: resumed } = await subscribe({ cursor: clipped.deltaCursor });
    expect(resumed.kind).toBe("delta");
    await hydrate(resumed);
    await vi.waitFor(() => expect(ui.chatMessages).toContainEqual(parts[0]));
  }
  vi.useFakeTimers();
  onTestFinished(() => void vi.useRealTimers());
  ui.request.mockClear().mockResolvedValue(next);
  await Promise.all([hydrate(), vi.advanceTimersByTimeAsync(3200)]);
  await hydrate(reset);
  const calls = ui.request.mock.calls;
  expect(calls.map(([method]) => method)).toEqual(["chat.startup", "chat.startup"]);
  expect(calls.map(([, p]) => asOptionalRecord(p)?.retryInitialHistory)).toEqual([true, undefined]);
});
