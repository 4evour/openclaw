import { isDeepStrictEqual } from "node:util";
import { asOptionalRecord } from "@openclaw/normalization-core/record-coerce";
import { Check } from "typebox/value";
import {
  GATEWAY_OWNER_PROFILE_ID,
  UserChannelIdentitySchema,
} from "../../packages/gateway-protocol/src/schema/users.js";
import { decodeRequesterOrigin } from "../agents/requester-origin.js";
import { readTranscriptSenderIdentity } from "../chat/sender-identity.js";
import { KeyedAsyncQueue } from "../plugin-sdk/keyed-async-queue.js";
import {
  readConfigMachineStateAsync,
  writeConfigMachineStateAsync,
} from "../state/config-machine-state-async.js";
import { readCanonicalUserChannelIdentityProfileId } from "../state/user-channel-identity-operations.js";
import { emitUserProfilesChanged } from "../state/user-profile-events.js";
import type { UserChannelIdentity } from "../state/user-profiles.types.js";

const displayKey = "gateway.sharedOwner.channelDisplay";
const displayUpdates = new KeyedAsyncQueue();

export async function readOwnerChannelDisplay(): Promise<UserChannelIdentity[]> {
  const entries = await readConfigMachineStateAsync<unknown>(displayKey);
  return Array.isArray(entries)
    ? entries.filter((value): value is UserChannelIdentity =>
        Check(UserChannelIdentitySchema, value),
      )
    : [];
}

export async function updateOwnerChannelDisplay(
  { channelId, accountId }: Pick<UserChannelIdentity, "channelId" | "accountId">,
  senderId: string | null,
  assertCurrent?: () => void,
) {
  return displayUpdates.enqueue(displayKey, async () => {
    const previous = await readOwnerChannelDisplay();
    const next = previous.filter(
      (entry) => entry.channelId !== channelId || entry.accountId !== accountId,
    );
    if (senderId === null && next.length === previous.length) {
      return;
    }
    if (senderId !== null) {
      const entry = { channelId, accountId, senderId };
      if (
        next.length !== previous.length ||
        !Check(UserChannelIdentitySchema, entry) ||
        (await readCanonicalUserChannelIdentityProfileId(entry))
      ) {
        throw new Error("This account is already linked or unavailable.");
      }
      next.push(entry);
    }
    assertCurrent?.();
    await writeConfigMachineStateAsync(displayKey, next);
    emitUserProfilesChanged();
  });
}

function readOwnerChannelCandidate(value: unknown) {
  const message = asOptionalRecord(value);
  const metadata = asOptionalRecord(message?.["__openclaw"]);
  const identity = readTranscriptSenderIdentity(metadata?.senderIdentity);
  if (
    message?.role !== "user" ||
    !metadata ||
    identity?.type !== "observation" ||
    identity.senderKind === "bot" ||
    !identity.pluginId ||
    !identity.accountId ||
    metadata.senderId !== identity.id ||
    metadata.forwarded ||
    message.display === false ||
    (message.provenance && asOptionalRecord(message.provenance)?.kind !== "external_user")
  ) {
    return undefined;
  }
  const transport = asOptionalRecord(metadata.transport);
  const origin = decodeRequesterOrigin(metadata.requesterOrigin);
  if (
    transport?.channel !== identity.pluginId ||
    (transport.accountId ?? origin?.accountId) !== identity.accountId ||
    (origin &&
      (origin.messageProvider !== identity.pluginId ||
        origin.accountId !== identity.accountId ||
        (origin.senderId && origin.senderId !== identity.id)))
  ) {
    return undefined;
  }
  return identity;
}

export function withOwnerChannelDisplay(value: unknown) {
  const message = asOptionalRecord(value);
  return {
    ...message,
    __openclaw: {
      ...asOptionalRecord(message?.["__openclaw"]),
      senderDisplayProfileId: GATEWAY_OWNER_PROFILE_ID,
    },
  };
}

async function confirmedAuthors() {
  const accounts = await readOwnerChannelDisplay();
  const linked = await Promise.all(
    accounts.map((account) => readCanonicalUserChannelIdentityProfileId(account)),
  );
  return accounts.filter((_, index) => !linked[index]);
}

function matchesAuthor(accounts: UserChannelIdentity[], value: unknown) {
  const identity = accounts.length ? readOwnerChannelCandidate(value) : undefined;
  return (
    identity !== undefined &&
    accounts.some(
      (entry) =>
        entry.channelId === identity.pluginId &&
        entry.accountId === identity.accountId &&
        entry.senderId === identity.id,
    )
  );
}

export function createLiveChannelAuthors(signal: AbortSignal, changed: () => void) {
  let authors: UserChannelIdentity[] = [];
  let generation = 0;
  let ready = false;
  return {
    matches: (value: unknown) => ready && matchesAuthor(authors, value),
    async refresh() {
      const current = ++generation;
      ready = false;
      const next = await confirmedAuthors().catch(() => undefined);
      if (current !== generation || signal.aborted || !next) {
        return;
      }
      ready = true;
      if (isDeepStrictEqual(authors, next)) {
        return;
      }
      authors = next;
      changed();
    },
  };
}

export async function projectOwnerChannelDisplay<T>(
  messages: T[],
): Promise<(T | Record<string, unknown>)[]> {
  if (!messages.some(readOwnerChannelCandidate)) {
    return messages;
  }
  const accounts = await confirmedAuthors().catch(() => undefined);
  return accounts?.length
    ? messages.map((message) =>
        matchesAuthor(accounts, message) ? withOwnerChannelDisplay(message) : message,
      )
    : messages;
}
