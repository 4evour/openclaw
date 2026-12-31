import { expect, it, vi } from "vitest";
import type { RealtimeTranscriptionProviderPlugin } from "../../plugins/types.js";
import {
  buildRealtimeInstructions,
  buildTalkTranscriptionConfig,
  resolveConfiguredRealtimeTranscriptionProvider,
} from "./session-config.js";

const mocks = vi.hoisted(() => {
  const resolveConfig = vi.fn<NonNullable<RealtimeTranscriptionProviderPlugin["resolveConfig"]>>(
    ({ rawConfig }) => rawConfig,
  );
  const provider = (
    id: string,
    autoSelectOrder: number,
    keyed: boolean,
  ): RealtimeTranscriptionProviderPlugin => ({
    id,
    label: id,
    autoSelectOrder,
    ...(keyed ? { defaultModel: "voice-default", resolveConfig } : {}),
    isConfigured: () => keyed,
    isConfiguredAsync: async (ctx) => keyed || ctx.selectedExplicitly === true,
    createSession: () => {
      throw new Error("not used");
    },
  });
  return {
    resolveConfig,
    providers: [provider("saved-only", 35, false), provider("keyed", 40, true)],
  };
});
// mock-isolation: Two fixture providers stand in for the plugin registry.
vi.mock("../../realtime-transcription/provider-registry.js", () => ({
  listRealtimeTranscriptionProviders: () => [...mocks.providers],
  getRealtimeTranscriptionProvider: (id?: string) =>
    mocks.providers.find((provider) => provider.id === id),
}));

it("tells a transcription provider it is named, and not during automatic selection", async () => {
  const select = async (configuredProviderId?: string) =>
    (
      await resolveConfiguredRealtimeTranscriptionProvider({
        config: {},
        configuredProviderId,
        providerConfigs: {},
      })
    ).provider.id;
  expect(await select()).toBe("keyed");
  expect(await select("saved-only")).toBe("saved-only");
});

it.each([undefined, "chosen"])(
  "distinguishes a session model %j from a voice default at both selection steps",
  async (requestedModel) => {
    const config = { agents: { defaults: { voiceModel: "keyed/voice-default" } } };
    mocks.resolveConfig.mockClear();
    const choice = await buildTalkTranscriptionConfig(config, undefined, requestedModel);
    const { providerConfig } = await resolveConfiguredRealtimeTranscriptionProvider({
      config,
      configuredProviderId: choice.provider,
      providerConfigs: choice.providers,
      requestedModel,
      defaultModel: choice.model,
    });
    const expected = requestedModel ?? "voice-default";
    expect(providerConfig.model).toBe(expected);
    expect(mocks.resolveConfig.mock.calls).toHaveLength(2);
    for (const [ctx] of mocks.resolveConfig.mock.calls) {
      expect(ctx.rawConfig.model).toBe(expected);
      expect(ctx.requestedModel).toBe(requestedModel);
    }
  },
);

const voiceCall = {
  plugins: { entries: { "voice-call": { config: { streaming: { provider: "keyed" } } } } },
};

it("keeps the Talk media path selected even when no media model is available", async () => {
  const config = { ...voiceCall, talk: { transcription: { provider: "media-understanding" } } };
  await expect(
    buildTalkTranscriptionConfig(
      config,
      undefined,
      undefined,
      undefined,
      Promise.resolve(undefined),
    ),
  ).resolves.toMatchObject({ source: "media-understanding", file: undefined });
  await expect(buildTalkTranscriptionConfig(config, "saved-only")).resolves.toMatchObject({
    source: "streaming",
    provider: "saved-only",
  });
});

it("uses the Talk streaming provider before the Voice Call provider", async () => {
  const config = { ...voiceCall, talk: { transcription: { provider: "saved-only" } } };
  await expect(buildTalkTranscriptionConfig(config)).resolves.toMatchObject({
    source: "talk",
    provider: "saved-only",
  });
  await expect(buildTalkTranscriptionConfig(voiceCall)).resolves.toMatchObject({
    source: "streaming",
    provider: "keyed",
  });
});

it("tells Talk to give a brief varied acknowledgment instead of announcing a check", () => {
  const instructions = buildRealtimeInstructions();
  expect(instructions).toContain(
    "When openclaw_agent_consult is in progress: For this acknowledgment only, confirm to the user that you heard the request; never imply checking or doing it.",
  );
  expect(instructions).toContain(
    "Reply in your own words and the user's language, under 8 words; vary naturally and avoid repeating recent acknowledgments.",
  );
  expect(instructions).toContain(
    "Wait for the final OpenClaw result before answering with the actual result.",
  );
  expect(instructions).not.toContain("Let me check");
});
