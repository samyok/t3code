import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import { DEVIN_DEFAULT_MODEL, DevinSettings } from "@t3tools/contracts";
import { HostProcessEnvironment } from "@t3tools/shared/hostProcess";
import { SpawnExecutableResolution } from "@t3tools/shared/shell";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

import { makeMockDevin } from "../../testUtils/mockDevin.ts";
import {
  buildInitialDevinProviderSnapshot,
  checkDevinProviderStatus,
  parseDevinAuthStatus,
  parseDevinModels,
} from "./DevinProvider.ts";

const decodeSettings = Schema.decodeSync(DevinSettings);

it.effect("does not spawn a disabled Devin provider", () =>
  Effect.gen(function* () {
    const settings = decodeSettings({ binaryPath: "/not-installed/devin" });
    const initial = yield* buildInitialDevinProviderSnapshot(settings);
    const checked = yield* checkDevinProviderStatus(settings);
    expect(initial.status).toBe("disabled");
    expect(checked.status).toBe("disabled");
    expect(checked.models[0]?.slug).toBe(DEVIN_DEFAULT_MODEL);
  }).pipe(Effect.provide(NodeServices.layer)),
);

it.effect("reports a missing executable without throwing", () =>
  Effect.gen(function* () {
    const snapshot = yield* checkDevinProviderStatus(
      decodeSettings({ enabled: true, binaryPath: "/not-installed/devin" }),
    );
    expect(snapshot.installed).toBe(false);
    expect(snapshot.status).toBe("error");
    expect(snapshot.message).toContain("not installed");
  }).pipe(Effect.provide(NodeServices.layer)),
);

it.effect("discovers models and authentication without opening a session or browser", () =>
  Effect.gen(function* () {
    const cli = yield* makeMockDevin();
    const snapshot = yield* checkDevinProviderStatus(
      decodeSettings({ enabled: true, binaryPath: cli.binaryPath, customModels: ["custom-model"] }),
      { ...(yield* HostProcessEnvironment), WINDSURF_API_KEY: undefined },
    );
    expect(snapshot.status).toBe("ready");
    expect(snapshot.version).toBe("2026.9.1");
    expect(snapshot.auth.status).toBe("authenticated");
    expect(snapshot.models.map((model) => model.slug)).toEqual([
      DEVIN_DEFAULT_MODEL,
      "test-model",
      "other-model",
      "custom-model",
    ]);
    const requests = yield* cli.readRequests;
    expect(requests.some((request) => request.method === "initialize")).toBe(true);
    expect(requests.some((request) => request.method === "authenticate")).toBe(false);
    expect(requests.some((request) => request.method === "session/new")).toBe(false);
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

it.effect(
  "uses an insiders-only installation for every probe and preserves its release version",
  () =>
    Effect.gen(function* () {
      const cli = yield* makeMockDevin(
        { T3_DEVIN_VERSION_OUTPUT: "devin-insiders 2026.9.6-123.insiders (test)" },
        "devin-insiders",
      );
      const snapshot = yield* checkDevinProviderStatus(decodeSettings({ enabled: true })).pipe(
        Effect.provideService(SpawnExecutableResolution, (command) =>
          command === "devin" ? undefined : command === "devin-insiders" ? cli.binaryPath : command,
        ),
      );
      expect(snapshot.status).toBe("ready");
      expect(snapshot.version).toBe("2026.9.6-123.insiders");
      expect((yield* cli.readRequests).filter((request) => request.method === "cli")).toEqual(
        expect.arrayContaining([
          { method: "cli", params: { args: ["--version"] } },
          { method: "cli", params: { args: ["auth", "status"] } },
          { method: "cli", params: { args: ["models", "list", "--format", "json"] } },
          { method: "cli", params: { args: ["acp"] } },
        ]),
      );
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

it.effect("uses the selected insiders command in login guidance", () =>
  Effect.gen(function* () {
    const cli = yield* makeMockDevin({ T3_DEVIN_AUTH_OUTPUT: "Not logged in." }, "devin-insiders");
    const snapshot = yield* checkDevinProviderStatus(
      decodeSettings({ enabled: true, binaryPath: cli.binaryPath }),
      { ...(yield* HostProcessEnvironment), WINDSURF_API_KEY: undefined },
    );
    expect(snapshot.message).toContain("devin-insiders auth login");
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

it.effect("gives login instructions for an unauthenticated CLI", () =>
  Effect.gen(function* () {
    const cli = yield* makeMockDevin({
      T3_DEVIN_AUTH_OUTPUT: "Not logged in. Run devin auth login.",
    });
    const snapshot = yield* checkDevinProviderStatus(
      decodeSettings({ enabled: true, binaryPath: cli.binaryPath }),
      { ...(yield* HostProcessEnvironment), WINDSURF_API_KEY: undefined },
    );
    expect(snapshot.auth.status).toBe("unauthenticated");
    expect(snapshot.status).toBe("error");
    expect(snapshot.message).toContain("devin auth login");
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

it.effect("retains the CLI default and custom models when discovery fails", () =>
  Effect.gen(function* () {
    const cli = yield* makeMockDevin({ T3_DEVIN_MODELS_OUTPUT: "not json" });
    const snapshot = yield* checkDevinProviderStatus(
      decodeSettings({ enabled: true, binaryPath: cli.binaryPath, customModels: ["custom"] }),
    );
    expect(snapshot.installed).toBe(true);
    expect(snapshot.status).toBe("ready");
    expect(snapshot.message).toContain("model discovery failed");
    expect(snapshot.models.map((model) => model.slug)).toEqual([DEVIN_DEFAULT_MODEL, "custom"]);
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

it.effect("does not treat a failed model command as a successful catalog", () =>
  Effect.gen(function* () {
    const cli = yield* makeMockDevin({ T3_DEVIN_MODELS_EXIT: "1" });
    const snapshot = yield* checkDevinProviderStatus(
      decodeSettings({ enabled: true, binaryPath: cli.binaryPath }),
    );
    expect(snapshot.status).toBe("ready");
    expect(snapshot.message).toContain("model discovery failed");
    expect(snapshot.models.map((model) => model.slug)).toEqual([DEVIN_DEFAULT_MODEL]);
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

describe("parseDevinAuthStatus", () => {
  it("distinguishes explicit login state from unrelated output", () => {
    expect(parseDevinAuthStatus("Logged in (via Devin).\n").status).toBe("authenticated");
    expect(parseDevinAuthStatus("Not logged in.\n").status).toBe("unauthenticated");
    expect(parseDevinAuthStatus("Network unavailable").status).toBe("unknown");
  });
});

describe("parseDevinModels", () => {
  it("uses native variant IDs and deduplicates across families", () => {
    const models = parseDevinModels(
      JSON.stringify({
        families: [
          {
            variants: [
              { model_uid: " model-a ", label: "Model A" },
              { model_uid: "model-b", label: "Model B High" },
            ],
          },
          {
            variants: [
              { model_uid: "model-a", label: "Duplicate" },
              { model_uid: "", label: "Empty" },
            ],
          },
        ],
      }),
    );
    expect(models?.map((model) => [model.slug, model.name])).toEqual([
      ["model-a", "Model A"],
      ["model-b", "Model B High"],
    ]);
  });

  it("rejects malformed catalogs instead of guessing IDs", () => {
    expect(parseDevinModels("not json")).toBeUndefined();
    expect(parseDevinModels('{"families":[{"variants":[{"name":"missing id"}]}]}')).toBeUndefined();
  });
});
