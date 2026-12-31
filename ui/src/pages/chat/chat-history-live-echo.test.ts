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
import { makeRequestMock, requestCalls } from "./chat-host.test-support.ts";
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
import { emitGatewayEvent, renderedTranscript } from "./chat-state.test-support.ts";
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
const sessionRow = { key: sessionKey, kind: "direct" as const, sessionId, updatedAt: 5 };
const done = { ...sessionRow, lastRunId: runId, status: "done" as const };
const idle = { ...done, hasActiveRun: false, activeRunIds: [] };
const running = { ...sessionRow, status: "running" as const, hasActiveRun: true };
const active = { ...running, activeRunIds: [runId] };
const completed = { messages: [seed, user, savedReply], sessionId, sessionInfo: idle };
const inputBranch = { ...active, activeLeafEntryId: "input" };
const currentBranch = { sessionId, messages: [seed, user], sessionInfo: inputBranch };
const progress = { stream: "usage", seq: 1, ts: 10, data: { outputTokens: 1 } };
const heartbeat = { state: "delta", message: { role: "assistant", content: "HEARTBEAT_OK" } };

async function localTurn({ empty = false, delay = 0, status = "started" } = {}) {
  const chat = await live(sessionKey, empty ? { activeLeafEntryId: null } : undefined);
  const { host, change, reads } = chat;
  host.chatRunId = null;
  host.chatStream = null;
  host.chatSessionMessageSubscription = { key: sessionKey };
  host.chatSessionMessageSubscriptionRequestedKey = sessionKey;
  let nextId = 0;
  vi.stubGlobal("crypto", { randomUUID: () => (nextId++ ? "next-" + nextId : runId) });
  useFakeClock();
  const ack = Promise.withResolvers<unknown>();
  host.request.mockImplementationOnce(() => {
    change("send");
    return ack.promise;
  });
  const sends = () => requestCalls(host.request, "chat.send").map(([, params]) => params);
  const sending = handleSendChat(host, user.content);
  await vi.dynamicImportSettled();
  expect(sends()).toMatchObject([{ idempotencyKey: runId }]);
  await vi.advanceTimersByTimeAsync(delay);
  expect(reads()).toHaveLength(0);
  host.request.mockResolvedValue(completed);
  ack.resolve({ status, runId });
  await sending;
  const emit = (event: string, fields?: object) =>
    emitGatewayEvent(host, event, { sessionKey, runId, ...fields });
  const probe = {};
  const check = async (elapsed: number, wait = true) => {
    await vi.advanceTimersByTimeAsync(elapsed);
    await checkQuietRunHistory(probe, host, host.sessions, () => true);
    return wait ? chat.settle() : vi.dynamicImportSettled();
  };
  const describe = vi.spyOn(host.sessions, "describe");
  return { ...chat, emit, sends, check, probe, describe };
}

it.each([runId, "other"])("checks a 7s ACK at +5s after a lost final: %s", async (lastRunId) => {
  const { host, check, reads, describe } = await localTurn({ delay: 7_000 });
  describe.mockResolvedValue({ session: { ...idle, lastRunId } });
  await check(4_999);
  expect(describe).not.toHaveBeenCalled();
  expect(reads()).toHaveLength(0);
  await check(1);
  expect(describe).toHaveBeenCalledOnce();
  const settled = lastRunId === runId;
  expect(reads()).toHaveLength(Number(settled));
  expect(isChatBusy(host)).toBe(!settled);
  if (settled) {
    expect(host.chatMessages).toMatchObject(completed.messages);
  }
});

it.each([false, true])("folds -15 ms and +30 s changes at turn end (peer: %s)", async (peer) => {
  const { host, change, deliver, reads, emit, settle } = await localTurn({ delay: 15 });
  expect(host.chatRunId).toBe(runId);
  change("agent.run.started");
  const remote = { ...page.items[0], state: "queued", queued: true };
  if (peer) {
    deliver();
    expect(host.chatMessages).toMatchObject([seed, user]);
    const pendingInputs = { items: [remote], total: 1, queuedCount: 1 };
    host.request.mockResolvedValue({ ...completed, pendingInputs });
  }
  await vi.advanceTimersByTimeAsync(30_000);
  change("agent.input.queued");
  emit("chat", { state: "final", runId: "other", message: seed });
  await vi.advanceTimersByTimeAsync(64).then(settle);
  expect(reads()).toHaveLength(0);
  const final = { state: "final", message: savedReply };
  emit("chat", final);
  change("agent.input.settled", { ...idle, session: idle, clientRunId: runId });
  await vi.advanceTimersByTimeAsync(64).then(settle);
  emit("chat", final);
  await vi.advanceTimersByTimeAsync(64).then(settle);
  expect(reads()).toHaveLength(1);
  expect(host.chatMessages).toMatchObject(completed.messages);
  if (peer) {
    expect(getChatPendingInputs(host)?.page.items).toMatchObject([remote]);
  }
});

async function pendingInterrupt(empty = false, quiet = false) {
  const { host, reads, check, deliver, emit, sends } = await localTurn({ empty });
  const held = Promise.withResolvers<unknown>();
  const ack = { status: "started", runId: "next" };
  host.request.mockImplementation((method) => (method === "chat.history" ? held.promise : ack));
  if (quiet) {
    deliver();
    await check(90_000, false);
    expect(reads()).toHaveLength(1);
  }
  const queued = () => listStoredChatOutboxes(host).flatMap(({ queue }) => queue);
  const text = "Change trains";
  host.chatMessage = text;
  const sending = handleSendChat(host, undefined, { followUpMode: "interrupt" });
  await vi.dynamicImportSettled();
  expect(sends()).toHaveLength(1);
  expect(reads()).toHaveLength(1);
  const branch = quiet ? {} : { expectedLeafEntryId: empty ? null : "start" };
  const capture = { queueMode: "interrupt", offlineTarget: "captured" };
  const original = { sessionKey, sessionId, text, ...capture, ...branch };
  const row = queued()[0]!;
  expect(queued()).toMatchObject([original]);
  expect(host.chatMessage).toBe("");
  const expectDelivery = (leaf: string | null, finished = false) => {
    if (!leaf) {
      expect(sends()).toHaveLength(1);
      expect(queued()).toMatchObject([{ ...original, sendState: "held", sendAttempts: 0 }]);
      return;
    }
    const guard = finished ? { requireIdle: true } : { queueMode: "interrupt" };
    const target = { sessionKey, sessionId, expectedSessionId: sessionId };
    const input = { message: text, idempotencyKey: row.sendRunId, expectedLeafEntryId: leaf };
    expect(sends()).toMatchObject([{}, { ...guard, ...target, ...input }]);
    if (finished) {
      expect(sends()[1]).not.toHaveProperty("queueMode");
    }
  };
  return { host, held, sending, queued, row, sends, original, reads, emit, expectDelivery };
}

it("verifies Interrupt from one quiet read discarded after live output resumes", async () => {
  const { host, held, sending, reads, emit, expectDelivery } = await pendingInterrupt(false, true);
  emit("chat", { state: "delta", deltaText: "Live" });
  held.resolve({ ...currentBranch, deltaCursor: "stale" });
  expect(await sending).toBe(true);
  expect(reads()).toHaveLength(1);
  expect(host.chatHistoryCursor?.cursor).not.toBe("stale");
  expectDelivery("input");
});

it.each([
  ["matching", {}],
  ["leaf changed", { chatDisplayedLeafEntryId: "sibling" }],
  ["run changed", { chatRunId: "other" }],
  ["refused", null],
] as const)("checks Interrupt again after automatic settings repair: %s", async (mode, change) => {
  const { host, held, sending, sends, expectDelivery } = await pendingInterrupt();
  const model = "sample";
  const provider = "openai";
  const config = { model, modelProvider: provider, cyberAccessProgram: "daybreak_blue" as const };
  const row = { ...inputBranch, ...config };
  const entry = { ...row, cyberAccessProgram: "standard" as const };
  host.sessionsResult = sessionsResult([row], 10);
  const availableAccessPrograms = { cyber: ["standard" as const] };
  host.chatModelCatalog = [{ id: model, name: model, provider, availableAccessPrograms }];
  const repair = Promise.withResolvers<unknown>();
  const patch = { "sessions.patch": repair.promise, "sessions.list": sessionsResult([entry], 11) };
  const ack = { status: "started", runId: "next" };
  host.request.mockImplementation(makeRequestMock({ ...patch, "chat.send": ack }));
  held.resolve({ ...currentBranch, sessionInfo: row });
  await vi.dynamicImportSettled();
  expect(requestCalls(host.request, "sessions.patch")).toHaveLength(1);
  expect(sends()).toHaveLength(1);
  if (change) {
    Object.assign(host, change);
    repair.resolve({ ok: true, path: "", key: sessionKey, entry });
  } else {
    repair.reject(gatewayRequestError("INVALID_REQUEST", "Settings rejected"));
  }
  await sending;
  expectDelivery(mode === "matching" ? "input" : null);
});

it("rechecks a timed-out Interrupt on Retry without losing the unsent text", async () => {
  const { host, held, sending, queued, row, reads, expectDelivery } = await pendingInterrupt();
  held.reject(requestTimeout("chat.history"));
  await vi.advanceTimersByTimeAsync(60_001);
  await sending;
  expectDelivery(null);
  expect(queued()[0]?.sendError).toMatch(/couldn.t verify.*conversation.*retry/i);
  const before = reads().length;
  host.request.mockResolvedValueOnce(currentBranch);
  const retry = () => retryQueuedChatMessage(host, row.id, { source: "user" });
  await Promise.all([retry(), retry()]);
  expect(host.chatQueuedEdit).toBeFalsy();
  expect(reads()).toHaveLength(before + 1);
  expectDelivery("input");
});

const otherReply = { ...savedReply, __openclaw: { id: "sibling", seq: 4, runId: "other" } };
const later = { ...savedReply, __openclaw: { id: "later", seq: 4, runId: "other" } };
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
  const { host, held, sending, expectDelivery } = await pendingInterrupt(mode === "first message");
  const draft = mode === "new draft" ? "Next draft" : "";
  host.chatMessage = draft;
  const sessionInfo = { ...info, activeLeafEntryId: leaf };
  held.resolve({ sessionId: info.sessionId, sessionInfo, messages });
  expect(await sending).toBe(Boolean(anchor));
  expect(host.chatMessage).toBe(draft);
  expectDelivery(anchor, !info.hasActiveRun);
  if (!anchor) {
    const reason = mode === "unidentified" ? /verify/i : /conversation changed/i;
    expect(host.chatQueue[0]?.sendError).toMatch(reason);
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
  const other = { sessionKey: "agent:main:other", currentSessionId: "other", chatRunId: null };
  Object.assign(host, { ...other, chatMessage: "New draft", chatQueue: [] });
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

const receipts = ["refused", "receipt found", "receipt missing"];
it.each(receipts)(
  "reconciles Interrupt by original delivery ID after reload: %s",
  async (outcome) => {
    const { host, held, sending, sends, queued, original } = await pendingInterrupt();
    const attempted = outcome !== "refused";
    const details = { reason: "active-leaf-changed" };
    const failure = attempted
      ? requestTimeout("chat.send")
      : gatewayRequestError("INVALID_REQUEST", "Branch changed", { details });
    host.request.mockRejectedValueOnce(failure).mockResolvedValue(completed);
    held.resolve(attempted ? currentBranch : completed);
    expect(await sending).toBe(attempted);
    await vi.dynamicImportSettled();
    const { id, sendRunId } = queued()[0]!;
    expect(sends()[1]).toMatchObject({ sessionId, idempotencyKey: sendRunId });
    const retained = { ...original, sendRunId, sendAttempts: Number(attempted), sendState: "held" };
    reloadChatDocumentStorage([]);
    const activeLeafEntryId = attempted ? "input" : "sibling";
    const switched = { ...completed, sessionInfo: { ...idle, activeLeafEntryId } };
    const branch = attempted ? currentBranch : switched;
    const { host: restored, reads } = await live(sessionKey, { activeLeafEntryId });
    await resumeStoredChatOutboxes(restored);
    expect(restored.chatDisplayedLeafEntryId).toBe(activeLeafEntryId);
    expect(restored.chatQueue).toMatchObject([retained]);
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
    expect(restored.chatQueue).toMatchObject(found ? [] : [retained]);
  },
);

it.each(["reconnect", "branch-switch", "reset"])("allows a fresh read on %s", async (reason) => {
  const { host, change, reads, settle } = await localTurn();
  if (reason === "reconnect") {
    host.connectionEpoch++;
  }
  change(reason === "reconnect" ? "send" : reason);
  await settle();
  expect(reads()).toHaveLength(1);
});

it.each(["ok", "error", "timeout"])("catches up once on a terminal %s receipt", async (status) => {
  const { reads, settle } = await localTurn({ status });
  await settle();
  expect(reads()).toHaveLength(1);
});

async function silentTurn(prefix = "N") {
  const chat = await localTurn();
  const { host, deliver, emit, check } = chat;
  deliver();
  const delta = { state: "delta", message: { role: "assistant", content: prefix } };
  emit("chat", delta);
  expect(host.chatStream).toBe(prefix);
  await check(0);
  chat.describe.mockRejectedValue(new Error("offline"));
  return { ...chat, delta };
}

it.each(["chat", "agent"])("avoids history through four minutes of %s activity", async (event) => {
  const { host, reads, emit, check, delta, describe } = await silentTurn();
  for (let seq = 1; seq <= 4; seq++) {
    await check(30_000);
    await check(30_000);
    emit(event, { ...(event === "chat" ? delta : progress), seq });
  }
  expect(reads()).toHaveLength(0);
  expect(describe).not.toHaveBeenCalled();
  expect(host).toMatchObject({ chatRunId: runId, chatStream: "N" });
});

it.each(["idle", "successor", "status unavailable"])(
  "recovers a missing final after 90 silent seconds: %s",
  async (scenario) => {
    const { host, reads, emit, check, describe } = await silentTurn();
    if (scenario !== "status unavailable") {
      describe.mockResolvedValue({ session: running });
    }
    const next = scenario === "successor" ? "next" : null;
    const sessionInfo = next ? { ...running, activeRunIds: [next] } : idle;
    host.request.mockResolvedValue({ ...completed, sessionInfo });
    await check(30_000);
    emit("tick");
    emit("heartbeat");
    emit("agent", { ...progress, isHeartbeat: true });
    emit("chat", heartbeat);
    await check(30_000);
    emit("agent", { ...progress, sessionKey: "agent:main:other" });
    emit("chat", { state: "delta", deltaText: "Other", sessionKey: "agent:main:other" });
    await check(29_999);
    expect(reads()).toHaveLength(0);
    await check(1);
    expect(describe).not.toHaveBeenCalled();
    expect(reads()).toHaveLength(1);
    expect(host).toMatchObject({ chatRunId: next, chatMessages: completed.messages });
  },
);

it.each([
  ["missing IDs", running],
  ["empty IDs", { ...running, activeRunIds: [] }],
  ["running status only", { ...running, hasActiveRun: undefined }],
  ["queued status only", { ...running, status: "queued", hasActiveRun: undefined }],
] as const)("keeps live text and queue on unidentified activity: %s", async (_, info) => {
  const { host, check, reads, sends } = await silentTurn();
  const sessionInfo = { ...info, activeLeafEntryId: "start" };
  host.request.mockResolvedValue({ messages: [seed], sessionId, sessionInfo });
  const text = "After this reply";
  const item = enqueueChatMessage(host, text);
  expect(item).toMatchObject({ text });
  expect(host.chatQueue).toMatchObject([{ text }]);
  await check(90_000);
  await vi.dynamicImportSettled();
  expect(reads()).toHaveLength(1);
  expect(host).toMatchObject({ chatRunId: runId, chatStream: "N", chatMessages: [seed, user] });
  expect(host.chatQueue).toMatchObject([{ id: item?.id, text }]);
  expect(sends()).toHaveLength(1);
});

it("renders the recovered answer and preserves distinct provisional text", async () => {
  const { host, reads, check } = await silentTurn("Still working");
  await check(90_000);
  expect(host.chatRunId).toBeNull();
  const openclawStreamFallback = { runId, replacementText: "Still working" };
  expect(host.chatMessages).toMatchObject([...completed.messages, { openclawStreamFallback }]);
  const answers = renderedTranscript(host).filter(({ text }) => text === "Now");
  expect(answers).toEqual([{ role: "assistant", text: "Now" }]);
  await check(180_000);
  expect(reads()).toHaveLength(1);
});

const retries = ["settlement timeout", "settlement activity"];
const recoveries = ["missed final", "unidentified", "timeout", "interrupted", ...retries];
it.each(recoveries)("recovers only after confirmed settlement: %s", async (mode) => {
  const { host, reads, check, emit, describe, settle } = await silentTurn();
  const retrySettlement = retries.includes(mode);
  const status = mode === "interrupted" ? "interrupted" : "done";
  describe.mockResolvedValue({ session: { ...idle, status } });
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
    const repeated = [active, active, active, running];
    for (const session of [
      ...repeated,
      { ...idle, lastRunId: undefined },
      { ...idle, lastRunId: "other" },
      { ...idle, sessionId: "other" },
      { ...idle, hasActiveRun: undefined },
      { ...idle, activeRunIds: [runId] },
    ]) {
      describe.mockResolvedValueOnce({ session });
    }
    emit("chat", heartbeat);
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
    await check(30_000, false);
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
  const { host, probe, settle, check, reads, emit, describe } = await silentTurn();
  host.request.mockResolvedValueOnce(currentBranch);
  await check(90_000);
  const status = Promise.withResolvers<{ session: typeof idle }>();
  describe.mockReturnValue(status.promise);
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
  const both = Promise.all([pending, observe()]);
  status.resolve({ session: idle });
  await both;
  await settle();
  expect(describe).toHaveBeenCalledTimes(1);
  expect(reads()).toHaveLength(1);
  expect(host).toMatchObject(patch ?? { chatRunId: runId });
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
