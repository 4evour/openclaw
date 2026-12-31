/* @vitest-environment jsdom */

import { GatewayProtocolRequestTimeoutError as Timeout } from "@openclaw/gateway-client/browser";
import { expect, it, vi } from "vitest";
import { isMovableChatQueueItem } from "../../lib/chat/chat-queue-order.ts";
import { listStoredChatOutboxes } from "../../lib/chat/outbox-store-projection.ts";
import { sessionsResult } from "../../lib/sessions/session-capability.test-support.ts";
import { useFakeClock } from "../../test-helpers/fake-clock.ts";
import { gatewayRequestError } from "../../test-helpers/gateway-errors.test-support.ts";
import { reloadChatDocumentStorage } from "./chat-delivery-attachments.test-support.ts";
import { getChatHistoryLoadState } from "./chat-history-state.ts";
import { loadChatHistory } from "./chat-history.ts";
import { requestCalls } from "./chat-host.test-support.ts";
import { chatOutboxOwner } from "./chat-outbox-owner.ts";
import {
  makeChatPageHost,
  page,
  sessionId,
  sessionKey,
} from "./chat-pending-inputs.test-support.ts";
import { applyChatPendingInputs, getChatPendingInputs } from "./chat-pending-inputs.ts";
import { shouldRenderQueuedSendInThread } from "./chat-progress.ts";
import { holdProviderReviewQueuedInputs } from "./chat-provider-review.ts";
import { enqueueChatMessage, updateQueuedMessage } from "./chat-queue.ts";
import { checkQuietRunHistory } from "./chat-quiet-run.runtime.ts";
import { resumeStoredChatOutboxes, retryQueuedChatMessage } from "./chat-send-actions.ts";
import { handleSendChat } from "./chat-send-submit.ts";
import { chatQueueCleanupError as cleanupError } from "./chat-send-support.ts";
import { handlePageGatewayEvent } from "./chat-state-events.test-support.ts";
import { renderedTranscript } from "./chat-state.test-support.ts";
import { useChatSendBrowserFixture } from "./outbox-browser.test-support.ts";
import { updateQueuedMessageEdit } from "./queued-message-edit.ts";
import { isChatBusy } from "./run-lifecycle.ts";
import { setChatHistoryCursor } from "./session-message-cache.ts";

const runId = "train";
const requestTimeout = (method: string) =>
  new Timeout({ method, timeoutMs: 30_000, requestSent: true });
const seed = { role: "assistant", content: "Earlier answer", __openclaw: { id: "start", seq: 1 } };
const user = {
  role: "user",
  content: "Which train?",
  __openclaw: { id: "input", seq: 2, idempotencyKey: runId + ":user" },
};
useChatSendBrowserFixture();

async function live(selectedKey = sessionKey, branch?: { activeLeafEntryId: string | null }) {
  const active = {
    sessionKey: selectedKey,
    sessionId,
    agentId: "main",
    hasActiveRun: true,
    activeRunIds: [runId],
  };
  const pendingInputs = { items: [], total: 0, queuedCount: 0 };
  const sessionInfo = {
    key: selectedKey,
    kind: "direct",
    sessionId,
    activeLeafEntryId: "start",
    hasActiveRun: false,
    ...branch,
  };
  const host = makeChatPageHost({
    sessionKey: selectedKey,
    currentSessionId: sessionId,
    requestHandlers: {
      "chat.history": {
        sessionId,
        messages: branch?.activeLeafEntryId === null ? [] : [seed],
        sessionInfo,
        deltaCursor: "from-start",
        pendingInputs,
      },
    },
  });
  await loadChatHistory(host, { deferBranches: true });
  expect(getChatHistoryLoadState(host).phase).toBe("committed");
  expect(host.chatHistoryCursor?.cursor).toBe("from-start");
  host.chatRunId = runId;
  host.chatStream = "";
  host.request.mockClear();
  host.request.mockResolvedValue({
    sessionId,
    messages: [seed, user],
    sessionInfo: { ...sessionInfo, ...active, activeLeafEntryId: "input" },
    deltaCursor: "through-input",
    pendingInputs,
  });
  const deliver = (message: unknown = user, fields: Record<string, unknown> = {}) =>
    handlePageGatewayEvent(host, {
      type: "event",
      event: "session.message",
      payload: { ...active, messageId: "input", messageSeq: 2, message, ...fields },
    });
  const change = (reason: string, fields: Record<string, unknown> = {}) =>
    handlePageGatewayEvent(host, {
      type: "event",
      event: "sessions.changed",
      payload: { ...active, reason, ...fields },
    });
  const settle = async () => {
    const load = getChatHistoryLoadState(host);
    if (load.phase === "in-flight") {
      await load.promise;
    }
  };
  const reads = () => requestCalls(host.request, "chat.history");
  return { host, deliver, change, settle, reads };
}

const savedReply = { role: "assistant", content: "Now", __openclaw: { id: "end", seq: 3, runId } };
const idle = {
  key: sessionKey,
  kind: "direct" as const,
  sessionId,
  lastRunId: runId,
  status: "done" as const,
  hasActiveRun: false,
  activeRunIds: [],
  updatedAt: 5,
};
const completed = { messages: [seed, user, savedReply], sessionId, sessionInfo: idle };
async function localTurn(empty = false) {
  const chat = await live(sessionKey, empty ? { activeLeafEntryId: null } : undefined);
  const { host, change } = chat;
  host.chatRunId = null;
  host.chatStream = null;
  host.chatSessionMessageSubscription = { key: sessionKey };
  host.chatSessionMessageSubscriptionRequestedKey = sessionKey;
  let nextId = 0;
  vi.stubGlobal("crypto", {
    randomUUID: vi.fn(() => `next-${++nextId}`).mockReturnValueOnce(runId),
  });
  useFakeClock();
  const sent = Promise.withResolvers<unknown>();
  const ack = Promise.withResolvers<unknown>();
  host.request.mockImplementationOnce((method, params) => {
    sent.resolve([method, params]);
    change("send");
    return ack.promise;
  });
  const sending = handleSendChat(host, user.content);
  expect(await sent.promise).toMatchObject(["chat.send", { idempotencyKey: runId }]);
  host.request.mockResolvedValue(completed);
  const accept = async (status = "started") => {
    ack.resolve({ status, runId });
    await sending;
  };
  const finish = async (id = runId, settled = false) => {
    const message = id === runId ? savedReply : seed;
    const payload = { sessionKey, runId: id, state: "final", message };
    handlePageGatewayEvent(host, { type: "event", event: "chat", payload });
    if (settled) {
      change("agent.input.settled", { ...idle, session: idle, clientRunId: id });
    }
    await vi.advanceTimersByTimeAsync(64);
    await chat.settle();
  };
  return { ...chat, accept, finish };
}

it("folds the change 15 ms before acknowledgment and 30 s repeats into one terminal read", async () => {
  const { host, change, reads, finish, accept } = await localTurn();
  await vi.advanceTimersByTimeAsync(15);
  expect(reads()).toHaveLength(0);
  await accept();
  expect(host.chatRunId).toBe(runId);
  change("agent.run.started");
  await vi.advanceTimersByTimeAsync(30_000);
  change("agent.input.queued");
  await finish("other");
  expect(reads()).toHaveLength(0);
  await finish(runId, true);
  await finish();
  expect(reads()).toHaveLength(1);
  expect(host.chatMessages).toMatchObject(completed.messages);
});

it("publishes live input immediately and recovers a second client's queued message at turn end", async () => {
  const { host, change, deliver, reads, accept, finish } = await localTurn();
  await accept();
  deliver();
  expect(host.chatMessages).toMatchObject([seed, user]);
  change("agent.input.queued");
  const remote = {
    ...page.items[0],
    state: "queued",
    queued: true,
    runId: "another",
    id: "remote",
  };
  host.request.mockResolvedValue({
    ...completed,
    pendingInputs: { items: [remote], total: 1, queuedCount: 1 },
  });
  expect(reads()).toHaveLength(0);
  await finish();
  expect(reads()).toHaveLength(1);
  expect(getChatPendingInputs(host)?.page.items).toMatchObject([remote]);
});

async function pendingInterrupt(empty = false) {
  const { host, accept, reads } = await localTurn(empty);
  await accept();
  const held = Promise.withResolvers<unknown>();
  host.request.mockImplementation((method) =>
    method === "chat.history" ? held.promise : { status: "started", runId: "next" },
  );
  const sends = () => requestCalls(host.request, "chat.send").map(([, params]) => params);
  const queued = () => listStoredChatOutboxes(host).flatMap(({ queue }) => queue);
  host.chatMessage = "Change trains";
  const sending = handleSendChat(host, undefined, { followUpMode: "interrupt" });
  await vi.dynamicImportSettled();
  expect.soft(sends()).toHaveLength(1);
  expect.soft(reads()).toHaveLength(1);
  const original = {
    sessionKey,
    sessionId,
    text: "Change trains",
    queueMode: "interrupt",
    offlineTarget: "captured",
    expectedLeafEntryId: empty ? null : "start",
  };
  expect(queued()).toMatchObject([original]);
  expect(host.chatMessage).toBe("");
  return { host, held, sending, queued, sends, original };
}

const otherReply = { ...savedReply, __openclaw: { id: "sibling", seq: 4, runId: "other" } };
const later = { ...savedReply, __openclaw: { id: "later", seq: 4, runId: "other" } };
const active = {
  key: sessionKey,
  kind: "direct" as const,
  sessionId,
  updatedAt: 10,
  status: "running" as const,
  hasActiveRun: true,
  activeRunIds: [runId],
};

it.each([
  ["active", active, [seed, user], "input", "input"],
  ["first message", active, [user], "input", "input"],
  ["replacement", { ...active, sessionId: "replacement" }, [seed, user], "input", null],
  ["another run", { ...active, activeRunIds: ["other"] }, [seed, user], "input", null],
  ["appended", idle, [...completed.messages, later], "later", "end"],
  ["sibling", idle, [otherReply], "sibling", null],
  ["shared input", idle, [seed, user, otherReply], "sibling", null],
  ["active sibling", active, [seed, user, otherReply], "sibling", null],
  ["unidentified", { ...active, activeRunIds: [] }, [seed, user], "input", null],
  ["new draft", idle, [otherReply], "sibling", null],
] as const)("keeps Interrupt on its branch: %s", async (mode, info, messages, leaf, anchor) => {
  const { host, held, sending, sends, queued, original } = await pendingInterrupt(
    mode === "first message",
  );
  const draft = mode === "new draft" ? "Next draft" : "";
  host.chatMessage = draft;
  const sessionInfo = { ...info, activeLeafEntryId: leaf };
  held.resolve({ sessionId: info.sessionId, sessionInfo, messages });
  expect(await sending).toBe(Boolean(anchor));
  expect(host.chatMessage).toBe(draft);
  if (!anchor) {
    expect(sends()).toHaveLength(1);
    expect(queued()).toMatchObject([{ ...original, sendState: "held" }]);
    return;
  }
  const guard = info.hasActiveRun ? { queueMode: "interrupt" } : { requireIdle: true };
  expect(sends()).toHaveLength(2);
  expect(sends()[1]).toMatchObject({
    ...guard,
    sessionKey,
    sessionId,
    expectedSessionId: sessionId,
    message: original.text,
    expectedLeafEntryId: anchor,
  });
  if (!info.hasActiveRun) {
    expect(sends()[1]).not.toHaveProperty("queueMode");
  }
});

it.each([
  [false, "start"],
  [false, "sibling"],
  [true, null],
  [true, "sibling"],
  [false, "replacement"],
] as const)("holds Interrupt after navigation (empty=%s, returning to %s)", async (empty, leaf) => {
  const { host, held, sending, sends, queued, original } = await pendingInterrupt(empty);
  Object.assign(host, {
    sessionKey: "agent:main:other",
    currentSessionId: "other",
    chatMessage: "New draft",
    chatRunId: null,
    chatQueue: [],
  });
  held.resolve(completed);
  expect(await sending).toBe(true);
  expect(queued()).toMatchObject([original]);
  await resumeStoredChatOutboxes(host);
  await resumeStoredChatOutboxes(host);
  expect(host.chatMessage).toBe("New draft");
  expect(sends()).toHaveLength(1);
  const target = leaf === "replacement" ? leaf : sessionId;
  Object.assign(host, { sessionKey, currentSessionId: target });
  const sessionInfo = { ...idle, sessionId: target, activeLeafEntryId: leaf };
  host.request.mockResolvedValue({ ...completed, sessionId: target, sessionInfo });
  await loadChatHistory(host, { fresh: true });
  chatOutboxOwner(host).syncHost(host);
  const row = host.chatQueue[0]!;
  expect(row).toMatchObject({ ...original, sendState: "held" });
  expect(isMovableChatQueueItem(row)).toBe(false);
  expect(shouldRenderQueuedSendInThread(row)).toBe(false);
  await retryQueuedChatMessage(host, row.id, { source: "user" });
  expect(updateQueuedMessageEdit(host, "Correction")).toBe(true);
  await handleSendChat(host, "Correction", { resumeQueuedMessageEditId: row.id });
  expect(sends()).toHaveLength(1);
  expect(queued()).toMatchObject([{ ...original, text: "Correction", sendState: "held" }]);
});

it.each(["refused", "receipt found", "receipt missing"])(
  "reconciles Interrupt by original delivery ID after reload: %s",
  async (outcome) => {
    const { host, held, sending, sends, queued, original } = await pendingInterrupt();
    const attempted = outcome !== "refused";
    const failure = attempted
      ? requestTimeout("chat.send")
      : gatewayRequestError("INVALID_REQUEST", "Branch changed", {
          details: { reason: "active-leaf-changed" },
        });
    const sessionInfo = { ...active, activeLeafEntryId: "input" };
    const history = { messages: [seed, user], sessionId, sessionInfo };
    host.request.mockRejectedValueOnce(failure).mockResolvedValue(completed);
    held.resolve(attempted ? history : completed);
    expect(await sending).toBe(attempted);
    await vi.dynamicImportSettled();
    const { id, sendRunId } = queued()[0]!;
    expect(sends()[1]).toMatchObject({ sessionId, idempotencyKey: sendRunId });
    const retained = { ...original, sendRunId, sendAttempts: Number(attempted) };
    reloadChatDocumentStorage([]);
    const branch = attempted
      ? history
      : { ...completed, sessionInfo: { ...idle, activeLeafEntryId: "sibling" } };
    const { host: restored, reads } = await live(sessionKey, {
      activeLeafEntryId: attempted ? "input" : "sibling",
    });
    await resumeStoredChatOutboxes(restored);
    expect(restored.chatDisplayedLeafEntryId).toBe(attempted ? "input" : "sibling");
    expect(restored.chatQueue).toMatchObject([{ ...retained, sendState: "held" }]);
    const found = outcome === "receipt found";
    const receipt = { runId: sendRunId, state: "consumed", consumedByEventId: "saved" };
    restored.request.mockResolvedValue({ ...branch, inputReceipts: found ? [receipt] : [] });
    const before = reads().length;
    await retryQueuedChatMessage(restored, id, { source: "user" });
    expect(requestCalls(restored.request, "chat.send")).toEqual([]);
    if (attempted) {
      expect.soft(reads()).toHaveLength(before + 1);
      expect(reads().at(-1)?.[1]).toMatchObject({ inputRunIds: [sendRunId] });
      expect(restored.chatError).toBeFalsy();
      expect(restored.chatQueuedEdit).toBeFalsy();
    }
    expect(restored.chatQueue).toMatchObject(found ? [] : [{ ...retained, sendState: "held" }]);
  },
);

it.each(["reconnect", "branch-switch", "reset"])("allows a fresh read on %s", async (reason) => {
  const { host, change, accept, reads, settle } = await localTurn();
  await accept();
  if (reason === "reconnect") {
    host.connectionEpoch++;
  }
  change(reason === "reconnect" ? "send" : reason);
  await settle();
  expect(reads()).toHaveLength(1);
});

it.each(["ok", "error", "timeout"])("catches up once on a terminal %s receipt", async (status) => {
  const { reads, accept, settle } = await localTurn();
  await accept(status);
  await settle();
  expect(reads()).toHaveLength(1);
});

async function silentTurn(prefix = "N") {
  const chat = await localTurn();
  const { host, deliver, accept, settle } = chat;
  await accept();
  deliver();
  const emit = (event: string, fields: Record<string, unknown> = {}) =>
    handlePageGatewayEvent(host, {
      type: "event",
      event,
      payload: { sessionKey, runId, ...fields },
    });
  const delta = { state: "delta", message: { role: "assistant", content: prefix } };
  emit("chat", delta);
  expect(host.chatStream).toBe(prefix);
  const probe = {};
  const check = async (elapsed: number) => {
    await vi.advanceTimersByTimeAsync(elapsed);
    await checkQuietRunHistory(probe, host, host.sessions, () => true);
    await settle();
  };
  await check(0);
  return { ...chat, emit, delta, check, probe };
}

const progress = { stream: "usage", seq: 1, ts: 10, data: { outputTokens: 1 } };
const running = { ...active, activeRunIds: undefined };
it.each(["chat", "agent"])("avoids history through four minutes of %s activity", async (event) => {
  const { host, reads, emit, check, delta } = await silentTurn();
  const describe = vi.spyOn(host.sessions, "describe").mockRejectedValue(new Error("offline"));
  for (let seq = 1; seq <= 4; seq++) {
    await check(30_000);
    await check(30_000);
    emit(event, { ...(event === "chat" ? delta : progress), seq });
  }
  expect(reads()).toHaveLength(0);
  expect(describe).not.toHaveBeenCalled();
  expect(host.chatRunId).toBe(runId);
  expect(host.chatStream).toBe("N");
});

it.each(["idle", "successor", "status unavailable"])(
  "recovers a missing final after 90 silent seconds: %s",
  async (scenario) => {
    const { host, reads, emit, check } = await silentTurn();
    const describe = vi.spyOn(host.sessions, "describe");
    if (scenario === "status unavailable") {
      describe.mockRejectedValue(new Error("offline"));
    } else {
      describe.mockResolvedValue({ session: running });
    }
    if (scenario === "successor") {
      host.request.mockResolvedValue({
        ...completed,
        sessionInfo: { ...running, activeRunIds: ["next"] },
      });
    }
    await check(30_000);
    emit("tick");
    emit("heartbeat");
    emit("agent", { ...progress, isHeartbeat: true });
    emit("chat", { state: "delta", message: { role: "assistant", content: "HEARTBEAT_OK" } });
    await check(30_000);
    emit("agent", { ...progress, sessionKey: "agent:main:other" });
    emit("chat", { state: "delta", deltaText: "Other", sessionKey: "agent:main:other" });
    await check(29_999);
    expect(reads()).toHaveLength(0);
    await check(1);
    expect(describe).not.toHaveBeenCalled();
    expect(reads()).toHaveLength(1);
    expect(host.chatRunId).toBe(scenario === "successor" ? "next" : null);
    expect(host.chatMessages).toMatchObject(completed.messages);
  },
);

it.each([
  ["missing IDs", running],
  ["empty IDs", { ...running, activeRunIds: [] }],
  ["running status only", { ...running, hasActiveRun: undefined }],
  ["queued status only", { ...running, status: "queued", hasActiveRun: undefined }],
] as const)(
  "preserves live text and the local queue for unidentified activity: %s",
  async (_name, session) => {
    const { host, check, reads } = await silentTurn();
    host.request.mockResolvedValue({
      messages: [seed],
      sessionId,
      sessionInfo: { ...session, activeLeafEntryId: "start" },
    });
    const item = enqueueChatMessage(host, "After this reply");
    expect(item).not.toBeNull();
    expect(host.chatQueue).toMatchObject([{ text: "After this reply" }]);
    await check(90_000);
    await vi.dynamicImportSettled();
    expect(reads()).toHaveLength(1);
    expect(host.chatRunId).toBe(runId);
    expect(host.chatStream).toBe("N");
    expect(host.chatMessages).toMatchObject([seed, user]);
    expect(host.chatQueue).toMatchObject([{ id: item?.id, text: "After this reply" }]);
    expect(requestCalls(host.request, "chat.send")).toHaveLength(1);
  },
);

it("renders the recovered answer and preserves distinct provisional text", async () => {
  const { host, reads, check } = await silentTurn("Still working");
  await check(90_000);
  expect(host.chatRunId).toBeNull();
  expect(host.chatMessages).toMatchObject([
    ...completed.messages,
    { openclawStreamFallback: { runId, replacementText: "Still working" } },
  ]);
  expect(renderedTranscript(host).filter(({ text }) => text === "Now")).toEqual([
    { role: "assistant", text: "Now" },
  ]);
  await check(180_000);
  expect(reads()).toHaveLength(1);
});

it.each([
  "missed final",
  "unidentified",
  "timeout",
  "interrupted",
  "settlement timeout",
  "settlement activity",
])("recovers only after confirmed settlement: %s", async (mode) => {
  const { host, reads, check, emit, probe, settle } = await silentTurn();
  const retrySettlement = mode.startsWith("settlement");
  const describe = vi.spyOn(host.sessions, "describe").mockResolvedValue({
    session: mode === "interrupted" ? { ...idle, status: "interrupted" as const } : idle,
  });
  if (mode === "timeout") {
    host.request.mockRejectedValueOnce(requestTimeout("chat.history"));
  } else {
    const sessionInfo = mode === "unidentified" ? running : active;
    host.request.mockResolvedValueOnce({ messages: [seed, user], sessionId, sessionInfo });
  }
  await check(90_000);
  expect(isChatBusy(host)).toBe(true);
  expect(reads()).toHaveLength(1);
  if (mode !== "missed final" && !retrySettlement) {
    describe.mockRejectedValueOnce(new Error("offline"));
    for (const session of [
      active,
      active,
      active,
      running,
      { ...idle, lastRunId: undefined },
      { ...idle, lastRunId: "other" },
      { ...idle, sessionId: "other" },
      { ...idle, hasActiveRun: undefined },
      { ...idle, activeRunIds: [runId] },
    ]) {
      describe.mockResolvedValueOnce({ session });
    }
    emit("chat", { state: "delta", message: { role: "assistant", content: "HEARTBEAT_OK" } });
    for (let i = 1; i <= 10; i++) {
      emit("tick");
      await check(30_000);
      expect(describe).toHaveBeenCalledTimes(i);
      expect(reads()).toHaveLength(1);
    }
    emit("agent", progress);
  }
  if (retrySettlement) {
    const response = Promise.withResolvers<typeof completed>();
    host.request.mockReturnValueOnce(response.promise);
    await vi.advanceTimersByTimeAsync(30_000);
    await checkQuietRunHistory(probe, host, host.sessions, () => true);
    await vi.dynamicImportSettled();
    expect(reads()).toHaveLength(2);
    if (mode === "settlement timeout") {
      response.reject(requestTimeout("chat.history"));
    } else {
      emit("agent", progress);
      response.resolve(completed);
    }
    await settle();
    expect(isChatBusy(host)).toBe(true);
  }
  const attempts = describe.mock.calls.length;
  await check(29_999);
  expect(describe).toHaveBeenCalledTimes(attempts);
  await check(1);
  expect(describe).toHaveBeenCalledTimes(attempts + 1);
  expect(reads()).toHaveLength(retrySettlement ? 3 : 2);
  expect(isChatBusy(host)).toBe(false);
  expect(host.chatMessages).toMatchObject(completed.messages);
  await check(120_000);
  expect(reads()).toHaveLength(retrySettlement ? 3 : 2);
  expect(describe).toHaveBeenCalledTimes(attempts + 1);
});

it.each([
  ["run", { chatRunId: "next", chatStream: "New reply" }],
  ["session", { currentSessionId: "replacement" }],
  ["branch", { chatDisplayedLeafEntryId: "other" }],
  ["disconnect", { connected: false }],
  ["disposal", {}],
  ["activity", null],
  ["same clock", null],
] as const)("discards an in-flight probe on %s", async (change, patch) => {
  const { host, probe, settle, check, reads, emit } = await silentTurn();
  host.request.mockResolvedValueOnce({ messages: [seed, user], sessionId, sessionInfo: active });
  await check(90_000);
  const status = Promise.withResolvers<{ session: typeof idle }>();
  const describe = vi.spyOn(host.sessions, "describe").mockReturnValue(status.promise);
  let current = true;
  const observe = () => checkQuietRunHistory(probe, host, host.sessions, () => current);
  await vi.advanceTimersByTimeAsync(30_000);
  if (change === "same clock") {
    emit("agent", progress);
  }
  const pending = observe();
  current = change !== "disposal";
  if (patch) {
    Object.assign(host, patch);
  } else {
    emit("agent", progress);
  }
  const again = observe();
  status.resolve({ session: idle });
  await Promise.all([pending, again]);
  await settle();
  expect(describe).toHaveBeenCalledTimes(1);
  expect(reads()).toHaveLength(1);
  if (change === "run") {
    expect(host).toMatchObject(patch);
  }
});

const phases = [
  "committed",
  "idle",
  "add",
  "idless",
  "cleanup",
  "read",
  "redirect",
  "retry",
  "edited",
];
it.each(phases)("echo: %s", async (phase) => {
  const review = phase === "retry" || phase === "edited";
  const storage = (review || phase === "cleanup" || phase === "read") && sessionStorage;
  const { host: ui, ...chat } = await live(sessionKey, { activeLeafEntryId: "prior" });
  vi.stubGlobal("crypto", { randomUUID: vi.fn(() => "next").mockReturnValueOnce(runId) });
  useFakeClock();
  ui.request.mockImplementationOnce(() => {
    chat.deliver();
    vi.stubGlobal("sessionStorage", phase === "read" ? undefined : sessionStorage);
    const timeout = { method: "chat.send", timeoutMs: 30_000, requestSent: true };
    return storage ? Promise.reject(new Timeout(timeout)) : { runId, status: "started" };
  });
  await handleSendChat(Object.assign(ui, { chatRunId: null, chatStream: null }), user.content);
  expect(ui.chatDisplayedLeafEntryId).toBe("input");
  if (storage) {
    vi.stubGlobal("sessionStorage", storage);
    if (phase === "cleanup" || review) {
      vi.spyOn(storage, "removeItem").mockThrowOnce(new Error("Storage blocked"));
      await vi.advanceTimersByTimeAsync(500);
      expect([ui.chatError, ui.chatQueue[0]?.sendRunId]).toEqual([cleanupError(), runId]);
    }
    if (review) {
      const { id } = ui.chatQueue[0]!;
      const row = {
        key: sessionKey,
        kind: "direct" as const,
        agentId: "main",
        sessionId,
        updatedAt: 20,
      };
      const providerReview = {
        id: "review",
        runId,
        explanation: "Confirm the next step.",
        continuationMessage: "Continue.",
        canContinue: true,
      };
      ui.sessionsResult = sessionsResult([{ ...row, providerReview }], 20);
      expect(holdProviderReviewQueuedInputs(ui)).toBe(true);
      await retryQueuedChatMessage(ui, id, { source: "user" });
      expect(ui.chatQueue).toMatchObject([{ id, sendState: "held", sendRunId: runId }]);
      ui.sessionsResult = sessionsResult([{ ...row, updatedAt: 21 }], 21);
      if (phase === "edited") {
        updateQueuedMessage(ui, id, (item) => ({ ...item, text: "Another train?" }));
      }
      await retryQueuedChatMessage(ui, id, { source: "user" });
      const stored = listStoredChatOutboxes(ui).flatMap((outbox) => outbox.queue);
      const expected = phase === "edited" ? [{ id, text: "Another train?" }] : [];
      expect(requestCalls(ui.request, "chat.send")).toHaveLength(1);
      expect([ui.chatQueue, stored]).toMatchObject([expected, expected]);
      if (phase === "retry") {
        ui.request.mockResolvedValueOnce({ status: "started", runId: "next", messageSeq: 4 });
        await handleSendChat(ui, "From which platform?");
        const sends = requestCalls(ui.request, "chat.send").map(([, params]) => params);
        expect(sends).toMatchObject([
          { message: user.content },
          { message: "From which platform?" },
        ]);
      }
      return;
    }
    chat.change("mailbox");
    await vi.dynamicImportSettled();
    return expect([requestCalls(ui.request, "chat.send").length, ui.chatQueue]).toEqual([1, []]);
  }
  chat.change("agent.run.started");
  const message = { role: "assistant", content: "In ten minutes." };
  const answer = { ...message, stopReason: "stop", __openclaw: { id: "answer", seq: 3, runId } };
  chat.deliver(answer, { runId, messageId: "answer", messageSeq: 3 });
  expect.soft(chat.reads()).toHaveLength(0);
  const session = { status: "done", hasActiveRun: false, activeRunIds: [], lastRunId: runId };
  const sessionInfo = { key: sessionKey, sessionId, activeLeafEntryId: "tip", ...session };
  const row = { sessionId, sessionInfo, messages: [seed, user, answer], deltaCursor: "saved" };
  const io = Promise.withResolvers<typeof row>();
  ui.request.mockClear().mockReturnValue(io.promise);
  const payload = { sessionKey, runId, state: "final", message };
  handlePageGatewayEvent(ui, { type: "event", event: "chat", payload });
  if (phase === "redirect") {
    ui.request.mockResolvedValueOnce({ status: "started", runId: "next" });
    await handleSendChat(ui, "/redirect Take the bus").then(() => io.resolve(row));
    await vi.advanceTimersByTimeAsync(64).then(chat.settle);
    return expect([ui.chatRunId, chat.reads().length]).toEqual(["next", 1]);
  }
  chat.change("agent.input.settled", { ...session, session, clientRunId: runId });
  const change = phase === "idless" ? "agent.input.settled" : "agent.input.queued";
  chat.change(phase === "idle" ? "mailbox" : change, { ...session, session });
  await vi.advanceTimersByTimeAsync(phase === "committed" ? 64 : 60064).then(() => io.resolve(row));
  await chat.settle();
  const want = ["add", "idless"].includes(phase) ? { phase: "failed", retryable: true } : { phase };
  expect([chat.reads().length, getChatHistoryLoadState(ui)]).toMatchObject([1, want]);
  if (phase !== "committed") {
    return expect(ui.chatMessages.at(-1)).toMatchObject(message);
  }
  expect([ui.chatDisplayedLeafEntryId, ui.chatMessages]).toEqual(["tip", [seed, user, answer]]);
  const correction = { ...answer, content: "In five minutes." };
  ui.request.mockReset().mockResolvedValueOnce({ ...row, messages: [seed, user, correction] });
  chat.deliver(correction, { runId, messageId: "answer", messageSeq: 3, session });
  await chat.settle();
  expect([chat.reads().length, ui.chatMessages.at(-1)]).toEqual([1, correction]);
  await handleSendChat(ui, "From which platform?");
  const sends = requestCalls(ui.request, "chat.send").map(([, params]) => params);
  expect(sends).toMatchObject([{ sessionId, expectedLeafEntryId: "tip" }]);
});
it("folds only the selected Matrix thread's echo when stored keys coincide", async () => {
  const selected = "agent:main:matrix:direct:@alice:example.org:thread:$Ab";
  const sibling = { sessionKey: selected.toLowerCase() };
  const { host, deliver, change, settle, reads } = await live(selected);
  deliver(user, sibling);
  change("agent.run.started", sibling);
  await settle();
  expect(host.chatMessages).toEqual([seed]);
  expect(host.chatDisplayedLeafEntryId).toBe("start");
  expect(reads()).toHaveLength(0);

  deliver();
  change("agent.run.started");
  await settle();
  expect(host.chatMessages).toMatchObject([seed, user]);
  expect(host.chatDisplayedLeafEntryId).toBe("input");
  expect(host.chatHistoryCursor?.cursor).toBe("from-start");
  expect(reads()).toHaveLength(0);
});

it("folds the local echo, same-run start and repeated echo into terminal catch-up", async () => {
  const { host, deliver, change, settle, reads } = await live();
  deliver();
  await settle();
  change("agent.run.started");
  await settle();
  deliver();
  await settle();
  expect(reads()).toHaveLength(0);
  expect(host.chatRunId).toBe(runId);
  expect(host.chatMessages).toHaveLength(2);
  expect(host.chatMessages.at(-1)).toMatchObject(user);
  expect(host.chatHistoryCursor?.cursor).toBe("from-start");
  handlePageGatewayEvent(host, {
    type: "event",
    event: "chat",
    payload: {
      sessionKey,
      runId,
      state: "delta",
      seq: 1,
      deltaText: "The train",
      message: { role: "assistant", content: "The train" },
    },
  });
  expect(host.chatStream).toContain("The train");
  expect(reads()).toHaveLength(0);
  const answer = {
    role: "assistant",
    content: "The train leaves now.",
    __openclaw: { id: "answer", seq: 3, runId },
  };
  host.request.mockResolvedValue({
    sessionId,
    messages: [seed, user, answer],
    sessionInfo: {
      key: sessionKey,
      sessionId,
      kind: "direct",
      activeLeafEntryId: "answer",
      hasActiveRun: false,
      lastRunId: runId,
    },
    deltaCursor: "through-answer",
  });
  handlePageGatewayEvent(host, {
    type: "event",
    event: "chat",
    payload: { sessionKey, runId, state: "final", message: answer },
  });
  await settle();
  expect(reads()).toHaveLength(1);
  expect(reads()[0]?.[1]).toMatchObject({ cursor: "from-start" });
  expect(host.chatMessages).toMatchObject([seed, user, answer]);
  expect(host.chatRunId).toBeNull();
});

it.each([
  "cursor",
  "epoch",
  "branch",
  "pending",
  "queue",
  "other-run",
  "other-session",
  "gap",
  "steer",
  "idless",
  "unconfirmed",
])("reads fresh history for %s instead of trusting a similar user row", async (variant) => {
  const { host, deliver, reads, settle } = await live();
  const fields: Record<string, unknown> = {};
  const meta: Record<string, unknown> = { ...user["__openclaw"] };
  switch (variant) {
    case "cursor":
      setChatHistoryCursor(host, undefined);
      break;
    case "epoch":
      host.connectionEpoch++;
      break;
    case "branch":
      host.chatDisplayedLeafEntryId = "other-branch";
      break;
    case "pending":
      applyChatPendingInputs(host, page);
      break;
    case "queue":
      host.chatQueue = [
        { id: "held", text: "Another input", createdAt: 2, sendRunId: "next", sendAttempts: 1 },
      ];
      break;
    case "other-run":
      meta.idempotencyKey = "other:user";
      break;
    case "other-session":
      fields.sessionId = "replaced";
      break;
    case "gap":
      meta.seq = 5;
      fields.messageSeq = 5;
      break;
    case "steer":
      meta.steerTargetRunId = "prior";
      break;
    case "idless":
      delete meta.id;
      delete meta.idempotencyKey;
      fields.messageId = undefined;
      break;
    case "unconfirmed":
      fields.activeRunIds = undefined;
      break;
  }
  deliver({ ...user, __openclaw: meta }, fields);
  await settle();
  expect(reads()).toHaveLength(1);
});

it.each([
  "send",
  "agent.input.queued",
  "agent.input.steering",
  "agent.input.settled",
  "agent.input.queue-status",
  "reset",
  "branch-switch",
])("does not absorb a %s invalidation", async (reason) => {
  const { deliver, change, settle, reads } = await live();
  deliver();
  await settle();
  const prior = reads().length;
  change(reason);
  await settle();
  expect(reads()).toHaveLength(prior + 1);
});

it("does not absorb a run start without a matching projected message", async () => {
  const { change, settle, reads } = await live();
  change("agent.run.started");
  await settle();
  expect(reads()).toHaveLength(1);
});

it("targets the projected input rather than its shared parent when interrupting", async () => {
  const { host, deliver, settle, reads } = await live();
  deliver();
  await settle();
  expect(reads()).toHaveLength(0);
  expect(host.chatHistoryCursor?.cursor).toBe("from-start");
  host.request.mockResolvedValue({ status: "started" });
  host.chatMessage = "Book that train.";
  await handleSendChat(host, undefined, { followUpMode: "interrupt" });
  const sends = requestCalls(host.request, "chat.send");
  expect(sends, host.chatError ?? undefined).toHaveLength(1);
  expect(sends[0]?.[1]).toMatchObject({
    sessionId,
    expectedLeafEntryId: "input",
    queueMode: "interrupt",
  });
});
