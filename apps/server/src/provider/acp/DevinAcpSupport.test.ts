import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import { DEVIN_DEFAULT_MODEL } from "@t3tools/contracts";
import { SpawnExecutableResolution } from "@t3tools/shared/shell";
import * as Effect from "effect/Effect";
import { ChildProcessSpawner } from "effect/unstable/process";
import type * as AcpSchema from "effect-acp/schema";

import { makeMockDevin } from "../../testUtils/mockDevin.ts";
import {
  applyDevinModelSelection,
  buildDevinAcpSpawnInput,
  devinElicitationQuestions,
  devinElicitationResponse,
  devinPermissionResponse,
  makeDevinAcpRuntime,
  resolveDevinBinaryPath,
} from "./DevinAcpSupport.ts";

it.effect("falls back to devin-insiders on the instance PATH when devin is absent", () =>
  Effect.gen(function* () {
    const calls: string[] = [];
    const environment = { PATH: "/instance/bin" };
    const binary = yield* resolveDevinBinaryPath("devin", environment).pipe(
      Effect.provideService(SpawnExecutableResolution, (command, _platform, env) => {
        expect(env).toBe(environment);
        calls.push(command);
        return command === "devin-insiders" ? "/instance/bin/devin-insiders" : undefined;
      }),
    );
    expect(binary).toBe("/instance/bin/devin-insiders");
    expect(calls).toEqual(["devin", "devin-insiders"]);
  }),
);

it.effect("prefers stable by default but never overrides an explicit insiders executable", () =>
  Effect.gen(function* () {
    const resolve = (command: string) => `/instance/bin/${command}`;
    expect(
      yield* resolveDevinBinaryPath(undefined).pipe(
        Effect.provideService(SpawnExecutableResolution, resolve),
      ),
    ).toBe("/instance/bin/devin");
    expect(
      yield* resolveDevinBinaryPath("devin-insiders").pipe(
        Effect.provideService(SpawnExecutableResolution, resolve),
      ),
    ).toBe("devin-insiders");
    expect(
      yield* resolveDevinBinaryPath("/missing/custom-devin").pipe(
        Effect.provideService(SpawnExecutableResolution, resolve),
      ),
    ).toBe("/missing/custom-devin");
  }),
);

it("launches the installed CLI with ACP and preserves per-instance environment", () => {
  expect(buildDevinAcpSpawnInput(undefined, "/workspace")).toEqual({
    command: "devin",
    args: ["acp"],
    cwd: "/workspace",
  });
  expect(
    buildDevinAcpSpawnInput({ binaryPath: "/custom/devin" }, "/workspace", {
      TEST_INSTANCE: "one",
    }),
  ).toEqual({
    command: "/custom/devin",
    args: ["acp"],
    cwd: "/workspace",
    env: { TEST_INSTANCE: "one" },
  });
});

it.effect(
  "selects models while the native catalog is still loading, without browser authentication",
  () =>
    Effect.gen(function* () {
      const cli = yield* makeMockDevin({ T3_DEVIN_EMPTY_MODELS: "1" });
      const childProcessSpawner = yield* ChildProcessSpawner.ChildProcessSpawner;
      const runtime = yield* makeDevinAcpRuntime({
        devinSettings: { binaryPath: cli.binaryPath },
        childProcessSpawner,
        cwd: cli.cwd,
        clientInfo: { name: "t3-test", version: "0.0.0" },
      });
      yield* runtime.start();
      yield* runtime.setModel("other-model");
      expect(
        (yield* runtime.getConfigOptions).find((option) => option.id === "model")?.currentValue,
      ).toBe("other-model");
      const requests = yield* cli.readRequests;
      expect(requests.some((request) => request.method === "authenticate")).toBe(false);
      expect(requests).toContainEqual({
        method: "session/set_config_option",
        params: {
          sessionId: "devin-native-session",
          configId: "model",
          value: "other-model",
        },
      });
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

it.effect("restores the original CLI model instead of sending the default placeholder", () =>
  Effect.gen(function* () {
    const models: string[] = [];
    const runtime = {
      setModel: (model: string) =>
        Effect.sync(() => {
          models.push(model);
        }),
    };
    yield* applyDevinModelSelection({ runtime, model: "other-model", defaultModel: "test-model" });
    yield* applyDevinModelSelection({
      runtime,
      model: DEVIN_DEFAULT_MODEL,
      defaultModel: "test-model",
    });
    yield* applyDevinModelSelection({
      runtime,
      model: DEVIN_DEFAULT_MODEL,
      defaultModel: undefined,
    });
    expect(models).toEqual(["other-model", "test-model"]);
  }),
);

const permission: AcpSchema.RequestPermissionRequest = {
  sessionId: "session",
  toolCall: { toolCallId: "tool", title: "Run command", kind: "execute", status: "pending" },
  options: [
    { optionId: "native-once", kind: "allow_once", name: "Once" },
    { optionId: "native-always", kind: "allow_always", name: "Always" },
    { optionId: "native-no", kind: "reject_once", name: "Reject" },
  ],
};

describe("Devin permission decisions", () => {
  it("uses the agent-supplied option IDs", () => {
    expect(devinPermissionResponse(permission, "accept")).toEqual({
      outcome: { outcome: "selected", optionId: "native-once" },
    });
    expect(devinPermissionResponse(permission, "acceptForSession")).toEqual({
      outcome: { outcome: "selected", optionId: "native-always" },
    });
    expect(devinPermissionResponse(permission, "acceptAlways")).toEqual({
      outcome: { outcome: "selected", optionId: "native-always" },
    });
    expect(devinPermissionResponse(permission, "decline")).toEqual({
      outcome: { outcome: "selected", optionId: "native-no" },
    });
  });

  it("cancels rather than inventing an option or broadening a one-time approval", () => {
    expect(devinPermissionResponse(permission, "cancel")).toEqual({
      outcome: { outcome: "cancelled" },
    });
    expect(
      devinPermissionResponse(
        {
          ...permission,
          options: permission.options.filter((option) => option.kind !== "allow_once"),
        },
        "accept",
      ),
    ).toEqual({ outcome: { outcome: "cancelled" } });
    expect(devinPermissionResponse({ ...permission, options: [] }, "decline")).toEqual({
      outcome: { outcome: "cancelled" },
    });
  });
});

const form: Extract<AcpSchema.ElicitationRequest, { mode: "form" }> = {
  mode: "form",
  sessionId: "session",
  message: "Choose how to proceed",
  requestedSchema: {
    type: "object",
    required: ["scope", "confirm", "count"],
    properties: {
      scope: {
        type: "string",
        title: "Scope",
        oneOf: [
          { const: "local", title: "Workspace only" },
          { const: "all", title: "All files" },
        ],
      },
      confirm: { type: "boolean", title: "Confirm" },
      count: { type: "integer", title: "Count", minimum: 1, maximum: 3 },
      targets: {
        type: "array",
        title: "Targets",
        items: { type: "string", enum: ["web", "mobile"] },
      },
    },
  },
};

describe("Devin form elicitation", () => {
  it("preserves option values and supports multi-select", () => {
    const questions = devinElicitationQuestions(form);
    expect(questions[0]).toMatchObject({
      id: "scope",
      allowCustomAnswer: false,
      options: [
        { label: "Workspace only", value: "local" },
        { label: "All files", value: "all" },
      ],
    });
    expect(questions[3]?.multiSelect).toBe(true);
  });

  it("converts UI answers to the typed ACP response", () => {
    expect(
      devinElicitationResponse(form, {
        scope: "local",
        confirm: "true",
        count: "2",
        targets: ["mobile"],
      }),
    ).toEqual({
      action: {
        action: "accept",
        content: { scope: "local", confirm: true, count: 2, targets: ["mobile"] },
      },
    });
  });

  it("rejects missing, out-of-range, and invalid answers", () => {
    const answers = { scope: "local", confirm: "true", count: "2" };
    expect(devinElicitationResponse(form, {})).toBeUndefined();
    expect(devinElicitationResponse(form, { ...answers, count: "4" })).toBeUndefined();
    expect(devinElicitationResponse(form, { ...answers, confirm: "maybe" })).toBeUndefined();
    expect(devinElicitationResponse(form, { ...answers, targets: ["unknown"] })).toBeUndefined();
  });
});
