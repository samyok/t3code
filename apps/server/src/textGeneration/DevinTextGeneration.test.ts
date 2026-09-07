import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { DEVIN_DEFAULT_MODEL, DevinSettings, ProviderInstanceId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

import { makeMockDevin } from "../testUtils/mockDevin.ts";
import { makeDevinTextGeneration } from "./DevinTextGeneration.ts";

const decodeSettings = Schema.decodeSync(DevinSettings);
const modelSelection = {
  instanceId: ProviderInstanceId.make("devin-test"),
  model: DEVIN_DEFAULT_MODEL,
};

it.effect("generates and sanitizes titles in read-only mode", () =>
  Effect.gen(function* () {
    const cli = yield* makeMockDevin({
      T3_DEVIN_RESPONSE: '{"title":"  Add Devin integration  "}',
    });
    const text = yield* makeDevinTextGeneration(
      decodeSettings({ enabled: true, binaryPath: cli.binaryPath }),
    );
    expect(
      yield* text.generateThreadTitle({ cwd: cli.cwd, message: "Add Devin", modelSelection }),
    ).toEqual({ title: "Add Devin integration" });
    const requests = yield* cli.readRequests;
    expect(requests.some((request) => request.method === "authenticate")).toBe(false);
    expect(requests).toContainEqual({
      method: "session/set_config_option",
      params: { sessionId: "devin-native-session", configId: "mode", value: "ask" },
    });
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

it.effect("generates commit messages and optional branch names", () =>
  Effect.gen(function* () {
    const cli = yield* makeMockDevin({
      T3_DEVIN_RESPONSE:
        '{"subject":"fix: add provider","body":"  Details  ","branch":"feat/devin"}',
    });
    const text = yield* makeDevinTextGeneration(
      decodeSettings({ enabled: true, binaryPath: cli.binaryPath }),
    );
    expect(
      yield* text.generateCommitMessage({
        cwd: cli.cwd,
        branch: "main",
        stagedSummary: "provider",
        stagedPatch: "diff",
        includeBranch: true,
        modelSelection,
      }),
    ).toEqual({ subject: "fix: add provider", body: "Details", branch: "feature/feat/devin" });
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

it.effect("generates pull-request content and branch names", () =>
  Effect.gen(function* () {
    const prCli = yield* makeMockDevin({
      T3_DEVIN_RESPONSE: '{"title":"Add provider","body":"  Summary  "}',
    });
    const prText = yield* makeDevinTextGeneration(
      decodeSettings({ enabled: true, binaryPath: prCli.binaryPath }),
    );
    expect(
      yield* prText.generatePrContent({
        cwd: prCli.cwd,
        baseBranch: "main",
        headBranch: "devin",
        commitSummary: "provider",
        diffSummary: "one change",
        diffPatch: "diff",
        modelSelection,
      }),
    ).toEqual({ title: "Add provider", body: "Summary" });
    const branchCli = yield* makeMockDevin({ T3_DEVIN_RESPONSE: '{"branch":"add-devin"}' });
    const branchText = yield* makeDevinTextGeneration(
      decodeSettings({ enabled: true, binaryPath: branchCli.binaryPath }),
    );
    expect(
      yield* branchText.generateBranchName({
        cwd: branchCli.cwd,
        message: "Add Devin",
        modelSelection,
      }),
    ).toEqual({ branch: "add-devin" });
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

it.effect("reports malformed structured output as a text-generation error", () =>
  Effect.gen(function* () {
    const cli = yield* makeMockDevin({ T3_DEVIN_RESPONSE: "not JSON" });
    const text = yield* makeDevinTextGeneration(
      decodeSettings({ enabled: true, binaryPath: cli.binaryPath }),
    );
    const error = yield* text
      .generateThreadTitle({ cwd: cli.cwd, message: "Title", modelSelection })
      .pipe(Effect.flip);
    expect(error._tag).toBe("TextGenerationError");
    expect(error.operation).toBe("generateThreadTitle");
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

it.effect("does not launch a disabled provider for text generation", () =>
  Effect.gen(function* () {
    const text = yield* makeDevinTextGeneration(
      decodeSettings({ binaryPath: "/not-installed/devin" }),
    );
    const error = yield* text
      .generateThreadTitle({ cwd: "/unused", message: "Title", modelSelection })
      .pipe(Effect.flip);
    expect(error.detail).toContain("disabled");
  }).pipe(Effect.provide(NodeServices.layer)),
);
