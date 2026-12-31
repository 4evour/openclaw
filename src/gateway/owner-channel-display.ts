import { asOptionalRecord } from "@openclaw/normalization-core/record-coerce";
import { Check } from "typebox/value";
import {
  GATEWAY_OWNER_PROFILE_ID,
  UserChannelIdentitySchema,
} from "../../packages/gateway-protocol/src/schema/users.js";
import { decodeRequesterOrigin } from "../agents/requester-origin.js";
import { readTranscriptSenderIdentity } from "../chat/sender-identity.js";
import { readCanonicalUserChannelIdentityProfileId } from "../state/user-channel-identity-operations.js";
import {
  getCanonicalUserPreferences,
  setCanonicalUserPreferences,
} from "../state/user-preferences.js";
import { OWNER_CHANNEL_DISPLAY_KEY } from "../state/user-preferences.validation.js";
import { emitUserProfilesChanged } from "../state/user-profile-events.js";
import type { UserChannelIdentity } from "../state/user-profiles.types.js";

export async function readOwnerChannelDisplay(): Promise<UserChannelIdentity[]> {
  const prefs = await getCanonicalUserPreferences(GATEWAY_OWNER_PROFILE_ID, [
    OWNER_CHANNEL_DISPLAY_KEY,
  ]);
  const entries: unknown = prefs?.entries[OWNER_CHANNEL_DISPLAY_KEY];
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
  const result = await setCanonicalUserPreferences(
    GATEWAY_OWNER_PROFILE_ID,
    {
      [OWNER_CHANNEL_DISPLAY_KEY]: next.length ? next : null,
    },
    {
      expectedEntries: { [OWNER_CHANNEL_DISPLAY_KEY]: previous.length ? previous : null },
      verifiedOwnerChannelDisplay: true,
      assertCurrent,
    },
  );
  if (!result?.ok) {
    throw new Error("Channel accounts changed. Refresh your profile and try again.");
  }
  emitUserProfilesChanged();
}

export function readOwnerChannelCandidate(value: unknown) {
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

export async function projectOwnerChannelDisplay(messages: unknown[]) {
  if (!messages.some(readOwnerChannelCandidate)) {
    return messages;
  }
  const accounts = await readOwnerChannelDisplay();
  if (!accounts.length) {
    return messages;
  }
  const available = new Map<UserChannelIdentity, Promise<string | undefined>>();
  return Promise.all(
    messages.map(async (value) => {
      const identity = readOwnerChannelCandidate(value);
      if (!identity) {
        return value;
      }
      const account = accounts.find(
        (entry) =>
          entry.channelId === identity.pluginId &&
          entry.accountId === identity.accountId &&
          entry.senderId === identity.id,
      );
      if (!account) {
        return value;
      }
      const personal = available.get(account) ?? readCanonicalUserChannelIdentityProfileId(account);
      available.set(account, personal);
      return (await personal) ? value : withOwnerChannelDisplay(value);
    }),
  );
}
