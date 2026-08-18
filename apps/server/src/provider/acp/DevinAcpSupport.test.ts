import { describe, expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as EffectAcpErrors from "effect-acp/errors";
import type * as EffectAcpSchema from "effect-acp/schema";

import {
  applyDevinAcpModelSelection,
  buildDevinAcpSpawnInput,
  resolveDevinAcpBaseModelId,
  resolveDevinRequestedModeId,
} from "./DevinAcpSupport.ts";

const DEVIN_SESSION_MODES = [
  { id: "accept-edits", name: "Code" },
  { id: "ask", name: "Ask" },
  { id: "plan", name: "Plan" },
  { id: "bypass", name: "Bypass Permissions" },
];

function makeModelConfigOption(
  currentValue: string,
  values: ReadonlyArray<string>,
): EffectAcpSchema.SessionConfigOption {
  return {
    id: "model",
    name: "Model",
    category: "model",
    type: "select",
    currentValue,
    options: values.map((value) => ({ value, name: value })),
  };
}

describe("buildDevinAcpSpawnInput", () => {
  it("spawns `devin acp` from the configured binary path", () => {
    const spawn = buildDevinAcpSpawnInput({ binaryPath: "/usr/local/bin/devin" }, "/tmp/project", {
      HOME: "/home/user",
    });

    expect(spawn).toEqual({
      command: "/usr/local/bin/devin",
      args: ["acp"],
      cwd: "/tmp/project",
      env: { HOME: "/home/user" },
    });
  });

  it("falls back to the bare `devin` command", () => {
    expect(buildDevinAcpSpawnInput(undefined, "/tmp/project")).toEqual({
      command: "devin",
      args: ["acp"],
      cwd: "/tmp/project",
    });
  });
});

describe("resolveDevinAcpBaseModelId", () => {
  it("trims model ids and drops empty ones", () => {
    expect(resolveDevinAcpBaseModelId(undefined)).toBeUndefined();
    expect(resolveDevinAcpBaseModelId("   ")).toBeUndefined();
    expect(resolveDevinAcpBaseModelId("  claude-sonnet-5-medium  ")).toBe("claude-sonnet-5-medium");
  });
});

describe("applyDevinAcpModelSelection", () => {
  const makeRecordingRuntime = (
    modelOption: EffectAcpSchema.SessionConfigOption | undefined,
    failure?: EffectAcpErrors.AcpError,
  ) => {
    const modelCalls: Array<string> = [];
    const runtime = {
      getConfigOptions: Effect.succeed(modelOption ? [modelOption] : []),
      setModel: (model: string) =>
        Effect.gen(function* () {
          modelCalls.push(model);
          if (failure) return yield* failure;
          return {};
        }),
    };
    return { runtime, modelCalls };
  };

  it.effect("switches through the model config option when the model is advertised", () =>
    Effect.gen(function* () {
      const { runtime, modelCalls } = makeRecordingRuntime(
        makeModelConfigOption("swe-1-7-medium", ["swe-1-7-medium", "claude-sonnet-5-medium"]),
      );
      const result = yield* applyDevinAcpModelSelection({
        runtime,
        model: "claude-sonnet-5-medium",
        mapError: (cause) => cause.message,
      });
      expect(modelCalls).toEqual(["claude-sonnet-5-medium"]);
      expect(result).toBe("claude-sonnet-5-medium");
    }),
  );

  it.effect("skips the switch and reports the current model when already selected", () =>
    Effect.gen(function* () {
      const { runtime, modelCalls } = makeRecordingRuntime(
        makeModelConfigOption("swe-1-7-medium", ["swe-1-7-medium"]),
      );
      const result = yield* applyDevinAcpModelSelection({
        runtime,
        model: "swe-1-7-medium",
        mapError: (cause) => cause.message,
      });
      expect(modelCalls).toEqual([]);
      expect(result).toBe("swe-1-7-medium");
    }),
  );

  it.effect("keeps the session default when the requested model is not advertised", () =>
    Effect.gen(function* () {
      const { runtime, modelCalls } = makeRecordingRuntime(
        makeModelConfigOption("swe-1-7-medium", ["swe-1-7-medium"]),
      );
      const result = yield* applyDevinAcpModelSelection({
        runtime,
        model: "adaptive",
        mapError: (cause) => cause.message,
      });
      expect(modelCalls).toEqual([]);
      expect(result).toBe("swe-1-7-medium");
    }),
  );

  it.effect("does nothing when no model config option is negotiated", () =>
    Effect.gen(function* () {
      const { runtime, modelCalls } = makeRecordingRuntime(undefined);
      const result = yield* applyDevinAcpModelSelection({
        runtime,
        model: "claude-sonnet-5-medium",
        mapError: (cause) => cause.message,
      });
      expect(modelCalls).toEqual([]);
      expect(result).toBeUndefined();
    }),
  );

  it.effect("propagates set_config_option failures via mapError", () =>
    Effect.gen(function* () {
      const failure = EffectAcpErrors.AcpRequestError.invalidParams("session id not known");
      const { runtime } = makeRecordingRuntime(
        makeModelConfigOption("swe-1-7-medium", ["swe-1-7-medium", "claude-sonnet-5-medium"]),
        failure,
      );
      const error = yield* Effect.flip(
        applyDevinAcpModelSelection({
          runtime,
          model: "claude-sonnet-5-medium",
          mapError: (cause) => cause.message,
        }),
      );
      expect(error).toBe(failure.message);
    }),
  );
});

describe("resolveDevinRequestedModeId", () => {
  const modeState = { currentModeId: "accept-edits", availableModes: DEVIN_SESSION_MODES };

  it("maps plan interaction mode onto Devin's plan mode", () => {
    expect(
      resolveDevinRequestedModeId({
        interactionMode: "plan",
        runtimeMode: "approval-required",
        modeState,
      }),
    ).toBe("plan");
  });

  it("maps approval-required onto Devin's Code mode, never Ask", () => {
    expect(
      resolveDevinRequestedModeId({
        interactionMode: undefined,
        runtimeMode: "approval-required",
        modeState,
      }),
    ).toBe("accept-edits");
  });

  it("maps full-access onto Devin's bypass mode", () => {
    expect(
      resolveDevinRequestedModeId({
        interactionMode: undefined,
        runtimeMode: "full-access",
        modeState,
      }),
    ).toBe("bypass");
  });

  it("falls back to an implement-like mode when no bypass mode exists", () => {
    expect(
      resolveDevinRequestedModeId({
        interactionMode: undefined,
        runtimeMode: "full-access",
        modeState: {
          currentModeId: "ask",
          availableModes: [
            { id: "ask", name: "Ask" },
            { id: "architect", name: "Architect" },
            { id: "code", name: "Code" },
          ],
        },
      }),
    ).toBe("code");
  });

  it("requests no switch without negotiated mode state", () => {
    expect(
      resolveDevinRequestedModeId({
        interactionMode: undefined,
        runtimeMode: "approval-required",
        modeState: undefined,
      }),
    ).toBeUndefined();
  });
});
