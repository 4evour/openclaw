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
import { syncSelectedSessionMessageSubscription } from "./chat-history-subscription.ts";
import { loadChatHistory } from "./chat-history.ts";
import { makeRequestMock, requestCalls } from "./chat-host.test-support.ts";
import { chatOutboxOwner } from "./chat-outbox-owner.ts";
import {
  makeChatPageHost,
  page,
  sessionId,
  sessionKey,
} from "./chat-pending-inputs.test-support.ts";
import { applyChatPendingInputs } from "./chat-pending-inputs.ts";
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
import { isChatBusy } from "./run-lifecycle.ts";
import { setChatHistoryCursor } from "./session-message-cache.ts";

const runId = "train";
const timedOut = (method: string) => new Timeout({ method, timeoutMs: 30_000, requestSent: true });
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
const replies = [seed, user, savedReply];
const completed = { messages: replies, sessionId, sessionInfo: idle };
const inputBranch = { ...active, activeLeafEntryId: "input" };
const currentBranch = { sessionId, messages: [seed, user], sessionInfo: inputBranch };
const progress = { stream: "usage", seq: 1, ts: 10, data: { outputTokens: 1 } };
const delta = (content: string) => ({ state: "delta", message: { role: "assistant", content } });
const capture = { sessionKey, sessionId, queueMode: "interrupt", offlineTarget: "captured" };
const historyTimeout = () => Promise.reject(timedOut("chat.history"));
const nextAck = { status: "started", runId: "next" };
const final = { state: "final", message: savedReply };
const remote = { ...page.items[0]!, state: "queued", queued: true } as const;

async function turn({ empty = false, ms = 0, status = "started", wait = false, text = "" } = {}) {
  const { host, ...chat } = await live(sessionKey, empty ? { activeLeafEntryId: null } : undefined);
  Object.assign(host, { chatRunId: null, chatStream: null });
  const subscription = wait && Promise.withResolvers<{ key: string }>();
  const sends = () => requestCalls(host.request, "chat.send").map(([, params]) => params);
  const send = async () => {
    chat.change("send");
    await vi.advanceTimersByTimeAsync(ms);
    expect.soft(chat.reads()).toHaveLength(0);
    return { status, runId };
  };
  const subscribe = subscription ? subscription.promise : { key: sessionKey };
  const handlers = { "sessions.messages.subscribe": subscribe, "chat.send": send };
  host.request.mockImplementation(makeRequestMock({ ...handlers, "chat.history": completed }));
  const ready = syncSelectedSessionMessageSubscription(host);
  let nextId = 0;
  vi.stubGlobal("crypto", { randomUUID: () => (nextId++ ? "next-" + nextId : runId) });
  useFakeClock();
  await handleSendChat(host, user.content);
  expect(sends()).toMatchObject([{ idempotencyKey: runId }]);
  const emit = (event: string, fields?: object) =>
    emitGatewayEvent(host, event, { sessionKey, runId, ...fields });
  const probe = {};
  const current = vi.fn(() => true);
  const observe = () => checkQuietRunHistory(probe, host, host.sessions, current);
  const describe = vi.spyOn(host.sessions, "describe");
  const check = async (elapsed: number, history: number, probes = 0, settle = true) => {
    await vi.advanceTimersByTimeAsync(elapsed);
    await observe();
    await (settle ? chat.settle() : vi.dynamicImportSettled());
    expect([describe.mock.calls.length, chat.reads().length]).toEqual([probes, history]);
  };
  if (text) {
    chat.deliver();
    emit("chat", delta(text));
    expect(host.chatStream).toBe(text);
    await check(0, 0);
  }
  return { host, ...chat, emit, sends, check, current, observe, describe, subscription, ready };
}

it.each([runId, "other"])("checks a 7s ACK at +5s after a lost final: %s", async (lastRunId) => {
  const { host, check, describe } = await turn({ ms: 7_000 });
  describe.mockResolvedValue({ session: { ...idle, lastRunId } });
  await check(4_999, 0);
  const settled = lastRunId === runId;
  await check(1, Number(settled), 1);
  expect(isChatBusy(host)).toBe(!settled);
  expect(host.chatMessages).toMatchObject(settled ? replies : [seed, { role: "user" }]);
});

it.each([false, true])("folds -15 ms and +30 s changes at turn end (peer: %s)", async (peer) => {
  const { host, change, deliver, check, emit } = await turn({ ms: 15 });
  expect(host.chatRunId).toBe(runId);
  change("agent.run.started");
  if (peer) {
    deliver();
    expect(host.chatMessages).toMatchObject([seed, user]);
    const pendingInputs = { items: [remote], total: 1, queuedCount: 1 };
    host.request.mockResolvedValue({ ...completed, pendingInputs });
  }
  await vi.advanceTimersByTimeAsync(30_000);
  change("agent.input.queued");
  emit("chat", { state: "final", runId: "other", message: seed });
  await check(64, 0);
  emit("chat", final);
  await check(12, 0, 0, false);
  change("agent.input.settled", { ...idle, session: idle, clientRunId: runId });
  await check(52, 1);
  emit("chat", final);
  await check(64, 1);
  expect(host.chatMessages).toMatchObject(replies);
  expect(host.chatPendingInputs?.page.items ?? []).toMatchObject(peer ? [remote] : []);
});

async function pendingInterrupt({ empty = false, snapshot = "", text = "Change trains" } = {}) {
  const { host, subscription, ...chat } = await turn({ empty, wait: snapshot === "await" });
  const held = Promise.withResolvers<unknown>();
  host.request.mockImplementation((method) => (method === "chat.history" ? held.promise : nextAck));
  if (snapshot) {
    chat.deliver();
    expect(host.chatMessages).toMatchObject([seed, user]);
    expect(host.chatHistoryCursor?.cursor).toBe("from-start");
    if (snapshot !== "ordinary delta") {
      await chat.check(90_000, subscription ? 0 : 1, 0, false);
    }
  }
  const queued = () => listStoredChatOutboxes(host).flatMap(({ queue }) => queue);
  host.chatMessage = text;
  const sending = handleSendChat(host, undefined, { followUpMode: "interrupt" });
  await vi.dynamicImportSettled();
  if (subscription) {
    expect(chat.reads()).toHaveLength(0);
    subscription.resolve({ key: sessionKey });
    await vi.dynamicImportSettled();
  }
  expect([await chat.ready, chat.reads().length, host.chatMessage]).toEqual([true, 1, ""]);
  const tip = snapshot ? {} : { expectedLeafEntryId: empty ? null : "start" };
  const { id, sendRunId } = queued()[0]!;
  const original = { ...capture, ...tip, id, sendRunId, text, sendAttempts: 0, sendState: "held" };
  const expectDelivery = (leaf: string | null, finished = false, attempts = 1) => {
    if (!leaf) {
      return expect([chat.sends().length, queued()]).toMatchObject([1, [original]]);
    }
    const guard = finished ? { requireIdle: true } : { queueMode: "interrupt" };
    const target = { ...guard, sessionKey, sessionId, expectedSessionId: sessionId, message: text };
    const input = { ...target, idempotencyKey: sendRunId, expectedLeafEntryId: leaf };
    expect(chat.sends()).toMatchObject([{}, ...Array.from({ length: attempts }, () => input)]);
    expect(chat.sends().at(-1)).not.toHaveProperty(finished ? "queueMode" : "requireIdle");
    expect(queued()).toEqual([]);
  };
  expectDelivery(null);
  const retry = () => retryQueuedChatMessage(host, id, { source: "user" });
  return { host, ...chat, held, sending, queued, original, expectDelivery, retry };
}

const accepted = ["await", "started"];
const stale = ["delta", "other leaf", "resubscribed", "timeout", "ordinary delta"];
it.each([...accepted, ...stale])("checks a snapshot after live output: %s", async (snapshot) => {
  const { host, held, reads, ...chat } = await pendingInterrupt({ snapshot });
  expect(requestCalls(host.request, "sessions.messages.subscribe")).toHaveLength(1);
  expect(getChatHistoryLoadState(host).phase).toBe("in-flight");
  chat.emit("chat", delta("Live"));
  expect(host.chatStream).toBe("Live");
  if (snapshot === "resubscribed") {
    expect(await syncSelectedSessionMessageSubscription(host)).toBe(true);
  }
  const info = snapshot === "other leaf" ? { ...active, activeLeafEntryId: "side" } : inputBranch;
  const patch = snapshot.endsWith("delta") ? { kind: "delta", messages: [] } : {};
  const result = { ...currentBranch, deltaCursor: "stale", sessionInfo: info, ...patch };
  held.resolve(snapshot === "timeout" ? historyTimeout() : result);
  await chat.settle();
  expect([getChatHistoryLoadState(host).phase, host.chatStream]).toEqual(["committed", "Live"]);
  const valid = accepted.includes(snapshot);
  expect([await chat.sending, reads().length]).toEqual([valid, 1]);
  expect(reads()[0]?.[1]).not.toHaveProperty("cursor");
  expect(host.chatHistoryCursor?.cursor).not.toBe("stale");
  chat.expectDelivery(valid ? "input" : null);
});

it("keeps known redirect commands out of literal Interrupt delivery", async () => {
  const { host, reads, sends } = await turn();
  host.request.mockResolvedValue(nextAck);
  await handleSendChat(host, "/redirect Change trains", { followUpMode: "interrupt" });
  expect(sends()).toMatchObject([{}, { queueMode: "interrupt", message: "Change trains" }]);
  expect(reads()).toHaveLength(0);
});

it.each([
  ["matching", {}],
  ["leaf changed", { chatDisplayedLeafEntryId: "sibling" }],
  ["run changed", { chatRunId: "other" }],
  ["refused", null],
] as const)("checks Interrupt again after automatic settings repair: %s", async (mode, change) => {
  const { host, held, sending, sends, expectDelivery } = await pendingInterrupt();
  const model = { id: "sample", name: "sample", provider: "openai" };
  const config = { ...inputBranch, model: model.id, modelProvider: model.provider };
  const row = { ...config, cyberAccessProgram: "daybreak_blue" as const };
  const entry = { ...config, cyberAccessProgram: "standard" as const };
  host.sessionsResult = sessionsResult([row], 10);
  host.chatModelCatalog = [{ ...model, availableAccessPrograms: { cyber: ["standard"] } }];
  const repair = () => {
    expect.soft(sends()).toHaveLength(1);
    if (!change) {
      throw gatewayRequestError("INVALID_REQUEST", "Settings rejected");
    }
    Object.assign(host, change);
    return { ok: true, path: "", key: sessionKey, entry };
  };
  const patch = { "sessions.patch": repair, "sessions.list": sessionsResult([entry], 11) };
  host.request.mockImplementation(makeRequestMock({ ...patch, "chat.send": nextAck }));
  held.resolve({ ...currentBranch, sessionInfo: row });
  await sending;
  expect(requestCalls(host.request, "sessions.patch")).toHaveLength(1);
  expectDelivery(mode === "matching" ? "input" : null);
});

it("rechecks a timed-out Interrupt on Retry without losing the unsent text", async () => {
  const { host, held, sending, queued, retry, reads, expectDelivery } = await pendingInterrupt();
  held.reject(timedOut("chat.history"));
  await vi.advanceTimersByTimeAsync(60_001);
  await sending;
  expectDelivery(null);
  expect(queued()[0]?.sendError).toMatch(/couldn.t verify.*conversation.*retry/i);
  const before = reads().length;
  host.request.mockResolvedValueOnce(currentBranch);
  const verifying = Promise.all([loadChatHistory(host, { snapshot: {} }), retry(), retry()]);
  expectDelivery(null);
  await verifying;
  expect([Boolean(host.chatQueuedEdit), reads().length]).toEqual([false, before + 1]);
  expectDelivery("input");
});

const literal = "/reports/draft.txt is ready";
const otherReply = { ...savedReply, __openclaw: { id: "sibling", seq: 4, runId: "other" } };
it.each([
  ["active", active, [seed, user], "input", "input"],
  ["first message", active, [user], "input", "input"],
  ["replacement", { ...active, sessionId: "replacement" }, [seed, user], "input", null],
  ["another run", { ...active, activeRunIds: ["other"] }, [seed, user], "input", null],
  ["appended", idle, [...replies, otherReply], "sibling", "end"],
  ["literal active", active, [seed, user], "input", "input", literal],
  ["literal settled", idle, replies, "end", null, literal],
  ["bang settled", idle, replies, "end", null, "!sample"],
  ["emphasis", idle, replies, "end", "end", "!! Wonderful"],
  ["literal replacement", { ...idle, sessionId: "replacement" }, replies, "end", null, literal],
  ["literal sibling", idle, [otherReply], "sibling", null, literal],
  ["sibling", idle, [otherReply], "sibling", null],
  ["shared input", idle, [seed, user, otherReply], "sibling", null],
  ["shared answer", idle, [...replies, otherReply], "sibling", null],
  ["active sibling", active, [seed, user, otherReply], "sibling", null],
  ["unidentified", { ...active, activeRunIds: [] }, [seed, user], "input", null],
] as const)("keeps Interrupt on its branch: %s", async (...[mode, info, rows, leaf, to, text]) => {
  const { host, ...chat } = await pendingInterrupt({ empty: mode === "first message", text });
  const draft = mode === "sibling" ? "Next draft" : "";
  host.chatMessage = draft;
  const sessionInfo = { ...info, activeLeafEntryId: leaf };
  if (mode === "shared answer") {
    chat.emit("chat", final);
    chat.change("branch-switch", { ...sessionInfo, session: sessionInfo });
  }
  chat.held.resolve({ sessionId: info.sessionId, sessionInfo, messages: rows });
  expect([await chat.sending, host.chatMessage]).toEqual([Boolean(to), draft]);
  chat.expectDelivery(to, !info.hasActiveRun);
  if (mode.endsWith("settled")) {
    expect(host.chatQueue[0]?.sendError).toMatch(/not sent.*retry.*open.*review/i);
    await chat.retry();
    expect(host.chatQueuedEdit).toMatchObject({ id: chat.original.id, draftText: text });
    chat.expectDelivery(null);
  } else if (!to) {
    const reason = mode === "unidentified" ? /verify/i : /conversation changed/i;
    expect(host.chatQueue[0]?.sendError).toMatch(reason);
  }
});

const fromSeed = ["start", "sibling", "replacement"].map((leaf) => ({ leaf, empty: false }));
const fromEmpty = [null, "sibling"].map((leaf) => ({ leaf, empty: true }));
it.each([...fromSeed, ...fromEmpty])("returns to $leaf (empty=$empty)", async ({ empty, leaf }) => {
  const { host, held, sending, original, ...chat } = await pendingInterrupt({ empty });
  const other = { sessionKey: "agent:main:other", currentSessionId: "other", chatRunId: null };
  Object.assign(host, { ...other, chatMessage: "New draft", chatQueue: [] });
  held.resolve(completed);
  expect(await sending).toBe(true);
  await resumeStoredChatOutboxes(host);
  await resumeStoredChatOutboxes(host);
  expect(host.chatMessage).toBe("New draft");
  chat.expectDelivery(null);
  const target = leaf === "replacement" ? leaf : sessionId;
  Object.assign(host, { sessionKey, currentSessionId: target });
  const sessionInfo = { ...idle, sessionId: target, activeLeafEntryId: leaf };
  host.request.mockResolvedValue({ ...completed, sessionId: target, sessionInfo });
  await loadChatHistory(host, { fresh: true });
  chatOutboxOwner(host).syncHost(host);
  const row = host.chatQueue[0]!;
  expect(row).toMatchObject(original);
  expect(isMovableChatQueueItem(row) || shouldRenderQueuedSendInThread(row)).toBe(false);
  const attachments = [{ id: "map", mimeType: "image/png", dataUrl: "data:image/png;base64,aQ==" }];
  updateQueuedMessage(host, row.id, (item) => ({ ...item, attachments }));
  await chat.retry();
  const text = empty ? "/help deploy" : "Correction";
  host.updateQueuedChatMessageEdit(text);
  host.uploadConfig!.current.uploadsEnabled = false;
  host.submitQueuedChatMessageEdit();
  expect([host.chatError || host.chatQueuedEdit, chat.sends().length]).toEqual([null, 1]);
  expect(chat.queued()).toMatchObject([{ ...original, text, attachments }]);
});

const receipts = ["model", "refused", "found", "missing", "row 51", "quiet found", "quiet missing"];
it.each(["busy", ...receipts])("checks only the original Interrupt delivery: %s", async (mode) => {
  const { host, held, sending, original, ...chat } = await pendingInterrupt();
  const busy = mode === "busy";
  const model = mode === "model";
  const attempted = !busy && !model && mode !== "refused";
  const details = { reason: busy ? "chat-session-busy" : "active-leaf-changed" };
  const code = busy ? "UNAVAILABLE" : "INVALID_REQUEST";
  const refusal = gatewayRequestError(code, "Refused", { details, retryable: busy });
  const reject = () => {
    expect.soft(chat.queued()).toMatchObject([{ ...original, sendAttempts: 1 }]);
    throw attempted ? timedOut("chat.send") : refusal;
  };
  const kept = { ...original, sendAttempts: Number(attempted) };
  const send = vi.fn().mockImplementationOnce(reject).mockResolvedValue(nextAck);
  const read = vi.fn().mockResolvedValueOnce(currentBranch).mockResolvedValue(completed);
  host.request.mockImplementation(makeRequestMock({ "chat.send": send, "chat.history": read }));
  if (model) {
    updateQueuedMessage(host, original.id, (item) => ({ ...item, sendState: "waiting-model" }));
    kept.sendState = "failed";
  }
  held.resolve(attempted ? currentBranch : completed);
  expect(await sending).toBe(mode !== "refused");
  await vi.dynamicImportSettled();
  const { id, sendRunId } = original;
  expect(chat.sends()).toMatchObject(model ? [{}] : [{}, { sessionId, idempotencyKey: sendRunId }]);
  if (busy) {
    expect(chat.queued()).toMatchObject([original]);
    await chat.retry();
    expect(chat.sends()).toHaveLength(2);
    await chat.retry();
    return chat.expectDelivery("end", true, 2);
  }
  const found = mode.endsWith("found") || mode === "row 51";
  const receipt = { runId: sendRunId, state: "consumed", consumedByEventId: "saved" };
  const history = { ...currentBranch, inputReceipts: found ? [receipt] : [] };
  if (mode.startsWith("quiet")) {
    const snapshot = Promise.withResolvers<unknown>();
    host.request.mockReturnValueOnce(snapshot.promise);
    await chat.check(90_000, 2, 0, false);
    expect.soft(chat.queued()[0]?.sendError).toMatch(/delivery unconfirmed/i);
    const retry = chat.retry();
    chat.emit("chat", delta("Live"));
    snapshot.resolve(history);
    await retry;
    expect([host.chatStream, Boolean(host.chatQueuedEdit)]).toEqual(["Live", false]);
    expect(chat.queued()).toMatchObject(found ? [] : [kept]);
    return expect([chat.reads().length, chat.sends().length]).toEqual([2, 2]);
  }
  reloadChatDocumentStorage([]);
  const leaf = attempted ? "input" : "sibling";
  const { host: restored, reads } = await live(sessionKey, { activeLeafEntryId: leaf });
  await resumeStoredChatOutboxes(restored);
  expect(restored).toMatchObject({ chatDisplayedLeafEntryId: leaf, chatQueue: [kept] });
  if (mode === "row 51") {
    const items = Array.from({ length: 50 }, (_, i) => ({ ...remote, id: `i${i}`, runId: `${i}` }));
    applyChatPendingInputs(restored, { items, total: 50, queuedCount: 50 });
  }
  restored.request.mockResolvedValue(history);
  const before = reads().length;
  await retryQueuedChatMessage(restored, id, { source: "user" });
  expect(requestCalls(restored.request, "chat.send")).toEqual([]);
  expect(reads()).toHaveLength(before + Number(attempted));
  if (attempted) {
    expect(reads().at(-1)?.[1]).toMatchObject({ inputRunIds: [sendRunId] });
    expect(restored.chatError || restored.chatQueuedEdit).toBeFalsy();
  } else {
    expect(restored.chatQueuedEdit).toMatchObject({ id, draftText: original.text });
  }
  expect(restored.chatQueue).toMatchObject(found ? [] : [kept]);
});

const terminal = ["ok", "error", "timeout"];
it.each(["reconnect", "branch-switch", "reset", ...terminal])("one read: %s", async (reason) => {
  const status = terminal.includes(reason) ? reason : "started";
  const { host, change, check } = await turn({ status });
  if (status === "started") {
    host.connectionEpoch += Number(reason === "reconnect");
    change(reason === "reconnect" ? "send" : reason);
  }
  await check(0, 1);
});

const note = { runId: "inject-note", seq: 0, state: "final", message: seed };
it.each(["chat", "agent", "session.tool"])("tracks only this run's %s activity", async (event) => {
  const { host, emit, check, describe } = await turn({ text: "N" });
  for (let seq = 1; seq <= 4; seq++) {
    await check(30_000, 0);
    await check(30_000, 0);
    emit(event, { ...(event === "chat" ? delta("N") : progress), seq });
  }
  expect(host).toMatchObject({ chatRunId: runId, chatStream: "N" });
  const peer = () => emit(event, event === "chat" ? note : { ...progress, runId: "peer" });
  const session = event === "chat" ? { ...idle, lastRunId: "other" } : idle;
  host.request.mockResolvedValueOnce(currentBranch);
  host.request.mockResolvedValueOnce({ ...completed, sessionInfo: session });
  await check(89_999, 0);
  peer();
  await check(1, 1);
  describe.mockImplementationOnce(async () => {
    peer();
    return { session };
  });
  await check(30_000, 2, 1);
  const injected = { ...seed, __openclaw: { id: "note" } };
  const chatMessages = event === "chat" ? [seed, injected, user, savedReply] : replies;
  expect(host).toMatchObject({ chatRunId: null, chatMessages });
});

it.each(["idle", "successor", "provisional"])("90s missing final: %s", async (scenario) => {
  const provisional = scenario === "provisional";
  const { host, emit, check } = await turn({ text: provisional ? "Still working" : "N" });
  const next = scenario === "successor" ? "next" : null;
  const sessionInfo = next ? { ...running, activeRunIds: [next] } : idle;
  host.request.mockResolvedValue({ ...completed, sessionInfo });
  await check(30_000, 0);
  emit("tick");
  emit("heartbeat");
  emit("agent", { ...progress, isHeartbeat: true });
  emit("chat", delta("HEARTBEAT_OK"));
  await check(30_000, 0);
  emit("agent", { ...progress, sessionKey: "agent:main:other" });
  emit("chat", { ...delta("Other"), sessionKey: "agent:main:other" });
  await check(29_999, 0);
  await check(1, 1);
  const openclawStreamFallback = { runId, replacementText: "Still working" };
  const chatMessages = provisional ? [...replies, { openclawStreamFallback }] : replies;
  expect(host).toMatchObject({ chatRunId: next, chatMessages });
  const answers = renderedTranscript(host).filter(({ text }) => text === "Now");
  expect(answers).toEqual([{ role: "assistant", text: "Now" }]);
  await check(180_000, 1);
});

it.each([
  ["missing IDs", running],
  ["empty IDs", { ...running, activeRunIds: [] }],
  ["running status only", { ...running, hasActiveRun: undefined }],
  ["queued status only", { ...running, status: "queued", hasActiveRun: undefined }],
] as const)("keeps live text and queue on unidentified activity: %s", async (_, info) => {
  const { host, check, sends, reads } = await turn({ text: "N" });
  const sessionInfo = { ...info, activeLeafEntryId: "start" };
  host.request.mockResolvedValue({ messages: [seed], sessionId, sessionInfo });
  const item = enqueueChatMessage(host, "After this reply");
  expect(host.chatQueue).toMatchObject([{ id: item?.id, text: "After this reply" }]);
  await check(90_000, 1);
  await vi.dynamicImportSettled();
  expect([reads().length, sends().length]).toEqual([1, 1]);
  expect(host).toMatchObject({ chatRunId: runId, chatStream: "N", chatMessages: [seed, user] });
  expect(host.chatQueue).toMatchObject([item]);
});

const retries = ["settlement timeout", "settlement activity"];
const recoveries = ["missed final", "unidentified", "timeout", "interrupted", ...retries];
it.each(recoveries)("recovers only after confirmed settlement: %s", async (mode) => {
  const { host, check, emit, describe: probe } = await turn({ text: "N" });
  const retrySettlement = retries.includes(mode);
  probe.mockResolvedValue({ session: mode === "interrupted" ? { ...idle, status: mode } : idle });
  const saved = { ...currentBranch, sessionInfo: mode === "unidentified" ? running : active };
  host.request.mockImplementationOnce(mode === "timeout" ? historyTimeout : () => saved);
  await check(90_000, 1);
  expect(isChatBusy(host)).toBe(true);
  if (mode !== "missed final" && !retrySettlement) {
    const identity = [{ lastRunId: undefined }, { lastRunId: " " }, { sessionId: "other" }];
    const gaps = [...identity, { hasActiveRun: undefined }, { activeRunIds: [runId] }];
    const rows = [active, active, active, running, ...gaps.map((p) => Object.assign({}, idle, p))];
    probe.mockRejectedValueOnce(new Error("offline"));
    rows.forEach((session) => probe.mockResolvedValueOnce({ session }));
    emit("chat", delta("HEARTBEAT_OK"));
    for (let i = 1; i <= rows.length + 1; i++) {
      emit("tick");
      await check(30_000, 1, i);
    }
    emit("agent", progress);
  } else if (retrySettlement) {
    const activity = () => {
      emit("agent", progress);
      return completed;
    };
    host.request.mockImplementationOnce(mode === "settlement timeout" ? historyTimeout : activity);
    await check(30_000, 2, 1);
    expect(isChatBusy(host)).toBe(true);
  }
  const attempts = probe.mock.calls.length;
  const total = retrySettlement ? 3 : 2;
  await check(29_999, total - 1, attempts);
  await check(1, total, attempts + 1);
  expect([isChatBusy(host), host.chatMessages]).toMatchObject([false, replies]);
  await check(120_000, total, attempts + 1);
});

it.each([
  ["run", { chatRunId: "next", chatStream: "New reply" }],
  ["session", { currentSessionId: "replacement" }],
  ["branch", { chatDisplayedLeafEntryId: "other" }],
  ["disconnect", { connected: false }],
  ["disposal", {}],
  ["activity", null],
  ["same clock", null],
  ["delta", null],
] as const)("discards an in-flight probe on %s", async (change, patch) => {
  const { host, observe, current, check, emit, describe } = await turn({ text: "N" });
  host.request.mockResolvedValueOnce(currentBranch);
  await check(90_000, 1);
  describe.mockResolvedValue({ session: idle }).mockImplementationOnce(async () => {
    current.mockReturnValue(change !== "disposal");
    Object.assign(host, patch);
    if (change === "delta") {
      emit("chat", delta("Now"));
      await vi.advanceTimersByTimeAsync(5_000);
    } else if (!patch) {
      emit("agent", progress);
    }
    await observe();
    return { session: idle };
  });
  await vi.advanceTimersByTimeAsync(30_000);
  if (change === "same clock") {
    emit("agent", progress);
  }
  await check(0, 1, 1);
  expect(host).toMatchObject(patch ?? { chatRunId: runId });
  if (change === "delta") {
    expect(host.chatStream).toBe("Now");
    await check(29_999, 1, 1);
    await check(1, 2, 2);
    expect(host).toMatchObject({ chatRunId: null, chatMessages: completed.messages });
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
