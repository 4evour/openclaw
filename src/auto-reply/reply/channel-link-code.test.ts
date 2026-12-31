import { randomUUID } from "node:crypto";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { GATEWAY_OWNER_PROFILE_ID } from "../../../packages/gateway-protocol/src/schema/users.js";
import { issueChannelLinkCode, takeChannelLinkCode } from "../../gateway/channel-link-codes.js";
import { createChannelMentionProjector } from "../../gateway/chat-display-projection.channel-mentions.js";
import {
  createLiveChannelAuthors,
  projectOwnerChannelDisplay,
  updateOwnerChannelDisplay,
} from "../../gateway/owner-channel-display.js";
import {
  gatewayConnect,
  gatewayProfile,
} from "../../gateway/server/client-fixtures.test-support.js";
import * as machineState from "../../state/config-machine-state-async.js";
import {
  changeCanonicalUserChannelIdentity,
  listCanonicalUserChannelIdentities,
  readCanonicalUserChannelIdentityProfileId,
} from "../../state/user-channel-identity-operations.js";
import {
  getCanonicalUserPreferences,
  setCanonicalUserPreferences,
} from "../../state/user-preferences.js";
import { ensureGatewayOwnerProfile, ensureProfileForEmail } from "../../state/user-profiles.js";
import {
  createOpenClawTestState,
  type OpenClawTestState,
} from "../../test-utils/openclaw-test-state.js";
import { bindRequesterProfile, bindUnlinkedChannelRequester } from "../requester-profile.js";
import type { MsgContext } from "../templating.js";
import { tryRedeemChannelLinkCode } from "./channel-link-code.js";
import { createRoutedTestCtx } from "./test-ctx.js";

let state: OpenClawTestState;
let alice: string;
let bob: string;
beforeEach(async () => {
  state = await createOpenClawTestState({ scenario: "minimal", applyEnv: true });
  alice = ensureProfileForEmail(`alice-${randomUUID()}@example.test`).id;
  bob = ensureProfileForEmail(`bob-${randomUUID()}@example.test`).id;
});
afterEach(async () => {
  await state.cleanup();
});

const sender = { channelId: "slack", accountId: "default", senderId: "U0123456789" };

function message(text: string, overrides: Partial<MsgContext> = {}) {
  return createRoutedTestCtx("slack", "slack:U0123456789", {
    SenderId: sender.senderId,
    Body: text,
    RawBody: text,
    CommandBody: text,
    ...overrides,
  });
}

function unlinked(text: string, overrides: Partial<MsgContext> = {}) {
  const ctx = message(text, overrides);
  bindUnlinkedChannelRequester(ctx, () => true);
  return ctx;
}

const issue = (profileId: string, accountId = "default") =>
  `link ${issueChannelLinkCode({ profileId, channelId: "slack", accountId }).code}`;

it("links the verified direct-message sender to the code's profile and spends the code", async () => {
  const text = issue(alice);
  expect(await tryRedeemChannelLinkCode(unlinked(text))).toEqual({
    handled: true,
    reply: { text: expect.stringMatching(/^Linked this account to your profile/) },
  });
  expect(await listCanonicalUserChannelIdentities(alice)).toEqual([
    { profileId: alice, identity: sender },
  ]);
  expect(await tryRedeemChannelLinkCode(unlinked(text))).toEqual({
    handled: true,
    reply: { text: expect.stringMatching(/invalid or expired/) },
  });
});

it("spends a code posted outside a direct message and leaves the message to normal handling", async () => {
  const text = issue(alice);
  expect(await tryRedeemChannelLinkCode(unlinked(text, { ChatType: "group" }))).toEqual({
    handled: false,
  });
  expect(takeChannelLinkCode(text)).toBeUndefined();
  expect(await listCanonicalUserChannelIdentities(alice)).toEqual([]);
});

it("refuses codes from another account, unverified senders and the shared Owner", async () => {
  const otherAccount = issue(alice, "work");
  expect((await tryRedeemChannelLinkCode(unlinked(otherAccount))).handled).toBe(true);
  expect(takeChannelLinkCode(otherAccount)).toBeUndefined();

  const unverified = await tryRedeemChannelLinkCode(message(issue(alice)));
  expect(unverified).toEqual({
    handled: true,
    reply: { text: expect.stringMatching(/can't verify your account/) },
  });
  const bot = await tryRedeemChannelLinkCode(unlinked(issue(alice), { SenderIsBot: true }));
  expect(bot).toEqual(unverified);

  expect(await tryRedeemChannelLinkCode(unlinked(issue(GATEWAY_OWNER_PROFILE_ID)))).toEqual({
    handled: true,
    reply: { text: expect.stringMatching(/^Linking didn't complete/) },
  });
  expect(await listCanonicalUserChannelIdentities(alice)).toEqual([]);
});

it("shows only the confirmed account as Shared Owner without linking its permissions", async () => {
  const profileId = ensureGatewayOwnerProfile("Owner").id;
  const target = {
    profileId,
    channelId: "slack",
    accountId: "default",
    displayOnly: true,
  } as const;
  const row = (accountId: string) => ({
    role: "user",
    __openclaw: {
      senderIdentity: {
        type: "observation",
        pluginId: "slack",
        accountId,
        id: sender.senderId,
        senderKind: "unknown",
      },
      senderId: sender.senderId,
      transport: { channel: "slack", accountId },
    },
  });
  const messages = [row("default"), row("other")];
  const legacy = { "chat.ownerChannelDisplay": [sender] };
  expect(await setCanonicalUserPreferences(profileId, legacy)).toMatchObject({ ok: true });
  expect(await projectOwnerChannelDisplay(messages)).toEqual(messages);
  const text = `link ${issueChannelLinkCode(target).code}`;
  expect(await tryRedeemChannelLinkCode(unlinked(text))).toMatchObject({
    reply: { text: expect.stringContaining("Shared Owner") },
  });
  expect(await readCanonicalUserChannelIdentityProfileId(sender)).toBeUndefined();
  const displayed = await projectOwnerChannelDisplay(messages);
  expect(displayed[0]).toMatchObject({
    __openclaw: { senderDisplayProfileId: profileId, senderIdentity: { type: "observation" } },
  });
  expect(displayed[1]).toBe(messages[1]);
  const reader = createChannelMentionProjector(
    {},
    {
      connect: gatewayConnect(["operator.sessions.read"]),
      authenticatedUserProfile: gatewayProfile(profileId),
    },
    "agent:main:main",
  );
  const nested = {
    role: "assistant",
    __openclaw: { replyToMessage: { ok: true, message: messages[0] } },
  };
  expect((await reader.project([nested]))[0]).toMatchObject({
    __openclaw: { replyToMessage: { message: displayed[0] } },
  });
  const changed = vi.fn();
  const live = createLiveChannelAuthors(new AbortController().signal, changed);
  await live.refresh();
  await live.refresh();
  expect(changed).toHaveBeenCalledOnce();
  using failedRead = vi
    .spyOn(machineState, "readConfigMachineStateAsync")
    .mockRejectedValueOnce(new Error("overloaded"));
  expect(live.matches(messages[0])).toBe(true);
  expect(live.matches(messages[1])).toBe(false);
  expect(failedRead).not.toHaveBeenCalled();
  expect(await projectOwnerChannelDisplay(messages)).toBe(messages);
  expect(failedRead).toHaveBeenCalledOnce();
  await changeCanonicalUserChannelIdentity("link", bob, sender);
  await live.refresh();
  expect(live.matches(messages[0])).toBe(false);
  expect(changed).toHaveBeenCalledTimes(2);
  expect(await projectOwnerChannelDisplay(messages)).toEqual(messages);
  await updateOwnerChannelDisplay(target, null);
  expect(await readCanonicalUserChannelIdentityProfileId(sender)).toBe(bob);
  await changeCanonicalUserChannelIdentity("unlink", bob, sender);
  expect(await projectOwnerChannelDisplay(messages)).toEqual(messages);
  expect(messages[0]?.["__openclaw"]).not.toHaveProperty("senderDisplayProfileId");
  expect((await getCanonicalUserPreferences(profileId))?.entries).toMatchObject(legacy);
  expect(
    await setCanonicalUserPreferences(profileId, { "chat.ownerChannelDisplay": "custom" }),
  ).toMatchObject({ ok: true });
});

it("never re-links a sender that already belongs to another profile", async () => {
  await changeCanonicalUserChannelIdentity("link", bob, sender);
  const ctx = message(issue(alice));
  bindRequesterProfile(ctx, { id: bob, displayName: "Bob", isCurrent: () => true });
  expect(await tryRedeemChannelLinkCode(ctx)).toEqual({
    handled: true,
    reply: { text: expect.stringMatching(/already linked to another profile/) },
  });
  expect(await tryRedeemChannelLinkCode(unlinked(issue(alice)))).toEqual({
    handled: true,
    reply: { text: expect.stringMatching(/already linked to another profile/) },
  });
  expect(await listCanonicalUserChannelIdentities(alice)).toEqual([]);
  expect(await listCanonicalUserChannelIdentities(bob)).toEqual([
    { profileId: bob, identity: sender },
  ]);
});
