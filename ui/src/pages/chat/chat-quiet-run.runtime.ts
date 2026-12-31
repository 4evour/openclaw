import { DEFAULT_GATEWAY_REQUEST_TIMEOUT_MS } from "@openclaw/gateway-client/browser";
import type { ApplicationContext } from "../../app/context.ts";
import { areUiSessionKeysEquivalent } from "../../lib/sessions/session-key.ts";
import { captureChatConnectionOwner } from "./chat-connection-owner.ts";
import {
  chatHistoryRequests,
  getChatHistoryLoadState,
  localHistoryTurn,
} from "./chat-history-state.ts";
import { loadChatHistory } from "./chat-history.ts";
import type { ChatPageHost } from "./chat-state-host.ts";
import { resolveChatAgentId } from "./chat-state-route.ts";

export type QuietRunProbe = {
  observation?: {
    runId: string;
    historyVersion: number;
    streamLength: number;
    startup: ChatPageHost["chatRunStartup"];
    readAfter: number;
  };
};

export async function checkQuietRunHistory(
  probe: QuietRunProbe,
  state: ChatPageHost,
  sessions: ApplicationContext["sessions"],
  isCurrent: () => boolean,
): Promise<void> {
  if (!state.connected || probe.observation?.readAfter === Infinity) {
    return;
  }
  if (!isCurrent() || !state.chatRunId) {
    return;
  }
  const load = getChatHistoryLoadState(state);
  if (load.phase !== "committed" && !(load.phase === "failed" && load.retryable)) {
    probe.observation = undefined;
    return;
  }
  const turn = localHistoryTurn(state);
  if (turn && !turn.reads) {
    if (!turn.acked || performance.now() - turn.lastActivity < 90_000) {
      return;
    }
    turn.lastActivity = Infinity;
    turn.reads++;
    void loadChatHistory(state, { deferBranches: true, reconcileBeforeSend: true, quiet: true });
    probe.observation = undefined;
  }
  if (turn?.reads === 2 && turn.lastActivity === Infinity) {
    return;
  }
  const { chatRunId: runId, chatRunStartup: startup } = state;
  const requests = chatHistoryRequests(state);
  const { historyVersion, delayedAck } = requests;
  const streamLength = state.chatStream?.length ?? 0;
  let previous = probe.observation;
  const now = performance.now();
  const early =
    !turn &&
    delayedAck?.runId === runId &&
    !streamLength &&
    delayedAck.sessionId === state.currentSessionId &&
    delayedAck.connectionEpoch === state.connectionEpoch &&
    load.phase === "committed" &&
    load.sessionId === delayedAck.sessionId &&
    load.client === state.client &&
    load.connectionEpoch === state.connectionEpoch &&
    (previous?.runId !== runId ||
      previous.historyVersion !== historyVersion ||
      previous.startup === startup);
  if (delayedAck && !early) {
    delete requests.delayedAck;
  }
  if (
    previous?.runId !== runId ||
    previous.historyVersion !== historyVersion ||
    previous.streamLength !== streamLength ||
    previous.startup !== startup
  ) {
    const readAfter = turn && previous?.runId === runId ? previous.readAfter : now + 30_000;
    previous = { runId, historyVersion, streamLength, startup, readAfter };
    probe.observation = previous;
  }
  const normalDeadline = previous.readAfter;
  const beforeDeadline = now < normalDeadline;
  const earlyDue = early && now >= delayedAck.readAfter;
  if (!state.client || (beforeDeadline && !earlyDue)) {
    return;
  }
  delete requests.delayedAck;
  const { sessionKey, client, currentSessionId, chatDisplayedLeafEntryId } = state;
  const agentId = resolveChatAgentId(state);
  const ownsConnection = captureChatConnectionOwner(state);
  const activity = turn?.activity;
  const timeoutMs = beforeDeadline ? normalDeadline - now : DEFAULT_GATEWAY_REQUEST_TIMEOUT_MS;
  previous.readAfter = Infinity;
  const result = await sessions
    .describe({ key: sessionKey, agentId }, { client, refresh: true, timeoutMs })
    .catch(() => undefined);
  if (probe.observation !== previous) {
    return;
  }
  previous.readAfter = beforeDeadline ? normalDeadline : performance.now() + 30_000;
  const row = result?.session;
  if (
    row?.activeRunIds?.includes(runId) ||
    !isCurrent() ||
    !ownsConnection() ||
    localHistoryTurn(state) !== turn ||
    turn?.activity !== activity ||
    state.sessionKey !== sessionKey ||
    state.currentSessionId !== currentSessionId ||
    state.chatDisplayedLeafEntryId !== chatDisplayedLeafEntryId ||
    resolveChatAgentId(state) !== agentId ||
    state.chatRunId !== runId ||
    state.chatRunStartup !== startup ||
    (state.chatStream?.length ?? 0) !== streamLength ||
    getChatHistoryLoadState(state) !== load
  ) {
    return;
  }
  if (turn) {
    if (
      !currentSessionId ||
      row?.sessionId !== currentSessionId ||
      !areUiSessionKeysEquivalent(row.key, sessionKey) ||
      row.lastRunId !== runId ||
      row.hasActiveRun !== false ||
      row.activeRunIds?.length ||
      !["done", "failed", "interrupted", "killed", "timeout"].includes(row.status ?? "")
    ) {
      return;
    }
    turn.reads = 2;
    turn.lastActivity = Infinity;
  }
  void loadChatHistory(state, { deferBranches: true, quiet: Boolean(turn) });
}
