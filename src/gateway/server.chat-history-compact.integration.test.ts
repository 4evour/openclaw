import assert from "node:assert/strict";
import { rawDataToString } from "@openclaw/gateway-client/websocket-data";
import { asOptionalRecord } from "@openclaw/normalization-core/record-coerce";
import { expect, test, vi } from "vitest";
import {
  GATEWAY_CLIENT_CAPS,
  GATEWAY_CLIENT_IDS,
  GATEWAY_CLIENT_MODES,
} from "../../packages/gateway-protocol/src/client-info.js";
import {
  buildSlashCommandsFromEntries,
  type SlashCommandDef,
} from "../../ui/src/lib/chat/commands.ts";
import { refreshSlashCommands } from "../../ui/src/lib/chat/slash-command-catalog.ts";
import { loadChatHistory } from "../../ui/src/pages/chat/chat-history.ts";
import { makeChatHost } from "../../ui/src/pages/chat/chat-host.test-support.ts";
import {
  applyChatCacheSnapshot,
  cacheChatSessionSnapshot,
} from "../../ui/src/pages/chat/session-message-cache.ts";
import { createTestGatewayClient } from "../../ui/src/test-helpers/gateway-client.ts";
import {
  appendTranscriptMessage,
  appendTranscriptMessages,
} from "../config/sessions/session-accessor.js";
import { LOOPBACK_PORT_PROBE_HOSTS } from "../infra/ports-probe.js";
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

test.each([GATEWAY_CLIENT_IDS.IOS_APP, GATEWAY_CLIENT_IDS.ANDROID_APP])(
  "keeps complete initial history in order without an opt-in for %s",
  async (id) => {
    const { ws } = await harness.openClient({
      client: {
        id,
        mode: GATEWAY_CLIENT_MODES.UI,
        platform: id === GATEWAY_CLIENT_IDS.IOS_APP ? "ios" : "android",
        version: "1.0.0",
      },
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
  },
);

function historyRows(count: number, lastRepeat: number) {
  return Array.from({ length: count }, (_, index) => ({
    role: index % 2 === 0 ? "user" : "assistant",
    content: [
      {
        type: "text",
        text: `Row ${index + 1} ${"sample ".repeat(index === count - 1 ? lastRepeat : 570)} end`,
      },
    ],
  }));
}

function rowContent(value: unknown) {
  const row = asOptionalRecord(value);
  return { role: row?.role, content: row?.content };
}

test("bounds only the opted-in browser subscription and pages back complete rows", async () => {
  const client = {
    id: GATEWAY_CLIENT_IDS.CONTROL_UI,
    mode: GATEWAY_CLIENT_MODES.WEBCHAT,
    platform: "web",
    version: "1.0.0",
  };
  const browserOrigin = `http://${LOOPBACK_PORT_PROBE_HOSTS[0]}:${harness.port}`;
  const { ws, hello } = await harness.openClient({
    browserOrigin,
    client,
    caps: [GATEWAY_CLIENT_CAPS.CHAT_SUBSCRIPTION_TAIL, GATEWAY_CLIENT_CAPS.APPROVALS],
  });
  const legacy = await harness.openClient({ browserOrigin, client });
  const key = "agent:main:browser-history";
  const scope = await createTranscriptScope(ws, key);
  expect((await rpcReq(ws, "chat.metadata", { sessionKey: key })).ok).toBe(true);
  const expected = historyRows(20, 1040);
  await appendTranscriptMessages(scope, { messages: expected.map((message) => ({ message })) });
  const request = { limit: 80, maxBytes: 256 * 1024 };
  const startup = await rpcReq(ws, "chat.startup", { sessionKey: key, ...request });
  expect(startup.ok).toBe(true);
  const direct = asOptionalRecord(startup.payload);
  assert(Array.isArray(direct?.messages));
  expect(direct.messages.map(rowContent)).toEqual(expected);
  const subscribe = { key, subscriptionId: "foreground", includeApprovals: true };
  const baseline = await rpcReq(legacy.ws, "sessions.messages.subscribe", {
    ...subscribe,
    initialHistory: { ...request, knownState: {} },
  });
  const baselinePage = readSubscriptionHistory(baseline);
  expect(baselinePage.messages.map(rowContent)).toEqual(expected);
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
    const response = await rpcReq(ws, "sessions.messages.subscribe", {
      ...subscribe,
      initialHistory: { ...request, knownState },
    });
    expect(response.payload).toMatchObject({
      approvalReplay: { sessionKey: key, approvals: [], truncated: false },
    });
    const page = readSubscriptionHistory(response);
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
  await readTail();
  await readTail({ commands: revision });
  await readTail({ commands: "stale" });
  const tail = await readTail({});
  const cursor = tail.deltaCursor;
  assert(typeof cursor === "string");
  assert(typeof tail.olderCursor === "string" || typeof tail.nextOffset === "number");
  const older = await rpcReq(ws, "chat.history", {
    sessionKey: key,
    ...(typeof tail.olderCursor === "string"
      ? { cursor: tail.olderCursor }
      : { offset: tail.nextOffset }),
  });
  expect(older.ok).toBe(true);
  const olderPage = asOptionalRecord(older.payload);
  assert(Array.isArray(olderPage?.messages));
  expect([...olderPage.messages, ...tail.messages].map(rowContent)).toEqual(expected);
  const listCommands = vi.fn(async (method: string, params: unknown) => {
    const response = await rpcReq(ws, method, params);
    return response.payload;
  });
  const slashClient = createTestGatewayClient(listCommands);
  Object.defineProperty(slashClient, "hello", { value: hello });
  const onResolved = vi.fn<(commands: readonly SlashCommandDef[]) => void>();
  await refreshSlashCommands({
    client: slashClient,
    agentId: "main",
    sessionKey: key,
    onResolved,
  });
  expect(onResolved).toHaveBeenCalledOnce();
  expect(listCommands).toHaveBeenCalledExactlyOnceWith(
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
  const delta = readSubscriptionHistory(
    await rpcReq(ws, "sessions.messages.subscribe", {
      key,
      initialHistory: { ...request, cursor, knownState: { commands: revision } },
    }),
  );
  expect(delta.kind).toBe("delta");
  expect(delta.messages.map((entry) => rowContent(asOptionalRecord(entry)?.message))).toEqual(
    missed,
  );
  const stale = await rpcReq(ws, "sessions.messages.subscribe", {
    key,
    initialHistory: { ...request, cursor: "stale" },
  });
  expect(stale).toMatchObject({
    ok: true,
    payload: { initialHistory: { ok: true, payload: { kind: "reset" } } },
  });
  const oversized = {
    role: "assistant",
    content: Array.from({ length: 3 }, () => ({ type: "text", text: "sample ".repeat(650) })),
  };
  await appendTranscriptMessage(scope, { message: oversized });
  for (const maxBytes of [request.maxBytes, 2048]) {
    const response = await rpcReq(ws, "sessions.messages.subscribe", {
      key,
      initialHistory: { ...request, maxBytes },
    });
    const page = readSubscriptionHistory(response);
    expect(frames.get(response.id)).toBeLessThan(12_000);
    expect(Buffer.byteLength(JSON.stringify(page.messages))).toBeLessThanOrEqual(
      Math.min(8 * 1024, maxBytes),
    );
    const meta = asOptionalRecord(asOptionalRecord(page.messages.at(-1))?.["__openclaw"]);
    expect(meta?.reason).toBe("oversized");
    assert(typeof meta?.id === "string");
    expect(page.hasMore).toBe(true);
    const recovered = await rpcReq(ws, "chat.message.get", { sessionKey: key, messageId: meta.id });
    expect(recovered.ok).toBe(true);
    expect(rowContent(asOptionalRecord(recovered.payload)?.message)).toEqual(oversized);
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
