// @effect-diagnostics nodeBuiltinImport:off
import * as NodePath from "node:path";
import * as NodeURL from "node:url";

import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import type * as EffectAcpSchema from "effect-acp/schema";
import { DevinSettings } from "@t3tools/contracts";

import {
  buildDevinDiscoveredModelsFromConfigOptions,
  buildInitialDevinProviderSnapshot,
  checkDevinProviderStatus,
  parseDevinAuthStatusOutput,
} from "./DevinProvider.ts";

const decodeDevinSettings = Schema.decodeSync(DevinSettings);

const __dirname = NodePath.dirname(NodeURL.fileURLToPath(import.meta.url));
const mockAgentPath = NodePath.join(__dirname, "../../../scripts/acp-mock-agent.ts");

/**
 * Fake `devin` CLI: answers `--version` and `auth status` inline, and hands
 * `acp` over to the shared mock ACP agent (or fails when `acpExit` is set).
 */
function buildFakeDevinCliScript(input: {
  readonly authStatus: string;
  readonly acpExit?: number;
}): string {
  return [
    "#!/bin/sh",
    'if [ "$1" = "--version" ]; then printf "devin 3000.2.17 (abc123)\\n"; exit 0; fi',
    `if [ "$1" = "auth" ]; then printf "%s\\n" ${JSON.stringify(input.authStatus)}; exit 0; fi`,
    input.acpExit === undefined
      ? `exec ${JSON.stringify(process.execPath)} ${JSON.stringify(mockAgentPath)} "$@"`
      : `exit ${input.acpExit}`,
    "",
  ].join("\n");
}

const makeFakeDevinCli = (input: { readonly authStatus: string; readonly acpExit?: number }) =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const dir = yield* fs.makeTempDirectoryScoped({ prefix: "t3code-devin-provider-" });
    const devinPath = path.join(dir, "devin");
    yield* fs.writeFileString(devinPath, buildFakeDevinCliScript(input));
    yield* fs.chmod(devinPath, 0o755);
    return devinPath;
  });

describe("parseDevinAuthStatusOutput", () => {
  it("detects a logged-in session with its account email", () => {
    expect(
      parseDevinAuthStatusOutput(
        ["Logged in (via Devin).", "", "User:", "  Email:             dev@example.com"].join("\n"),
      ),
    ).toEqual({ status: "authenticated", email: "dev@example.com" });
  });

  it("detects a logged-out CLI", () => {
    expect(parseDevinAuthStatusOutput("Not logged in.")).toEqual({ status: "unauthenticated" });
  });

  it("treats unrecognized output as unknown", () => {
    expect(parseDevinAuthStatusOutput("some future output format")).toEqual({ status: "unknown" });
  });
});

describe("buildDevinDiscoveredModelsFromConfigOptions", () => {
  const makeConfigOptions = (
    modelOption: EffectAcpSchema.SessionConfigOption,
  ): ReadonlyArray<EffectAcpSchema.SessionConfigOption> => [
    {
      id: "mode",
      name: "Session Mode",
      category: "mode",
      type: "select",
      currentValue: "accept-edits",
      options: [{ value: "accept-edits", name: "Code" }],
    },
    modelOption,
  ];

  it("builds the catalog from the model config option and marks the current default", () => {
    const models = buildDevinDiscoveredModelsFromConfigOptions(
      makeConfigOptions({
        id: "model",
        name: "Model",
        category: "model",
        type: "select",
        currentValue: "swe-1-7-medium",
        options: [
          { value: "claude-sonnet-5-medium", name: "Claude Sonnet 5 Medium" },
          { value: "swe-1-7-medium", name: "SWE 1.7 Medium" },
          { value: "swe-1-7-medium", name: "Duplicate entry" },
          { value: "   ", name: "Blank" },
        ],
      }),
    );
    expect(models).toEqual([
      {
        slug: "claude-sonnet-5-medium",
        name: "Claude Sonnet 5 Medium",
        isCustom: false,
        capabilities: { optionDescriptors: [] },
      },
      {
        slug: "swe-1-7-medium",
        name: "SWE 1.7 Medium",
        isCustom: false,
        isDefault: true,
        capabilities: { optionDescriptors: [] },
      },
    ]);
  });

  it("flattens grouped select options", () => {
    const models = buildDevinDiscoveredModelsFromConfigOptions(
      makeConfigOptions({
        id: "model",
        name: "Model",
        category: "model",
        type: "select",
        currentValue: "swe-1-7-medium",
        options: [
          {
            group: "claude",
            name: "Claude",
            options: [{ value: "claude-opus-5-medium", name: "Claude Opus 5 Medium" }],
          },
          {
            group: "swe",
            name: "SWE",
            options: [{ value: "swe-1-7-medium", name: "SWE 1.7 Medium" }],
          },
        ],
      }),
    );
    expect(models.map((model) => model.slug)).toEqual(["claude-opus-5-medium", "swe-1-7-medium"]);
  });

  it("returns nothing without a model config option", () => {
    expect(buildDevinDiscoveredModelsFromConfigOptions([])).toEqual([]);
    expect(buildDevinDiscoveredModelsFromConfigOptions(undefined)).toEqual([]);
  });
});

describe("buildInitialDevinProviderSnapshot", () => {
  it.effect("returns a disabled snapshot when settings.enabled is false", () =>
    Effect.gen(function* () {
      const snapshot = yield* buildInitialDevinProviderSnapshot(
        decodeDevinSettings({ enabled: false }),
      );
      expect(snapshot.enabled).toBe(false);
      expect(snapshot.status).toBe("disabled");
      expect(snapshot.installed).toBe(false);
      expect(snapshot.message).toContain("disabled");
    }),
  );

  it.effect("returns a pending snapshot by default", () =>
    Effect.gen(function* () {
      const snapshot = yield* buildInitialDevinProviderSnapshot(decodeDevinSettings({}));
      expect(snapshot.enabled).toBe(true);
      expect(snapshot.installed).toBe(true);
      expect(snapshot.status).toBe("warning");
      expect(snapshot.version).toBeNull();
      expect(snapshot.message).toContain("Checking Devin");
      expect(snapshot.showInteractionModeToggle).toBe(false);
    }),
  );
});

it.layer(NodeServices.layer)("checkDevinProviderStatus", (it) => {
  it.effect("reports the binary as missing when the binary path does not resolve", () =>
    Effect.gen(function* () {
      const snapshot = yield* checkDevinProviderStatus(
        decodeDevinSettings({
          enabled: true,
          binaryPath: "/definitely/not/installed/devin-binary",
        }),
      );
      expect(snapshot.enabled).toBe(true);
      expect(snapshot.installed).toBe(false);
      expect(snapshot.status).toBe("error");
      expect(snapshot.message).toMatch(/not installed|not on PATH|Failed to execute/);
    }),
  );

  it.effect("reports an installed CLI as unhealthy when --version exits non-zero", () =>
    Effect.gen(function* () {
      const secretStderr = "broken devin install: secret-token-value";
      const snapshot = yield* Effect.scoped(
        Effect.gen(function* () {
          const fs = yield* FileSystem.FileSystem;
          const path = yield* Path.Path;
          const dir = yield* fs.makeTempDirectoryScoped({ prefix: "t3code-devin-version-" });
          const devinPath = path.join(dir, "devin");
          yield* fs.writeFileString(
            devinPath,
            ["#!/bin/sh", `printf "%s\\n" "${secretStderr}" >&2`, "exit 2", ""].join("\n"),
          );
          yield* fs.chmod(devinPath, 0o755);

          return yield* checkDevinProviderStatus(
            decodeDevinSettings({ enabled: true, binaryPath: devinPath }),
          );
        }),
      );

      expect(snapshot.enabled).toBe(true);
      expect(snapshot.installed).toBe(true);
      expect(snapshot.status).toBe("error");
      expect(snapshot.message).toBe("Devin CLI is installed but failed to run.");
      expect(snapshot.message).not.toContain(secretStderr);
    }),
  );

  it.effect("reports a logged-out CLI without probing ACP", () =>
    Effect.gen(function* () {
      const snapshot = yield* Effect.scoped(
        Effect.gen(function* () {
          const devinPath = yield* makeFakeDevinCli({
            authStatus: "Not logged in.",
            acpExit: 9,
          });
          return yield* checkDevinProviderStatus(
            decodeDevinSettings({ enabled: true, binaryPath: devinPath }),
          );
        }),
      );

      expect(snapshot.status).toBe("warning");
      expect(snapshot.auth).toEqual({ status: "unauthenticated" });
      expect(snapshot.message).toContain("devin auth login");
    }),
  );

  it.effect("reports an error when ACP model discovery is unavailable", () =>
    Effect.gen(function* () {
      const snapshot = yield* Effect.scoped(
        Effect.gen(function* () {
          const devinPath = yield* makeFakeDevinCli({
            authStatus: "Logged in (via Devin).",
            acpExit: 9,
          });
          return yield* checkDevinProviderStatus(
            decodeDevinSettings({ enabled: true, binaryPath: devinPath }),
          );
        }),
      );

      expect(snapshot.status).toBe("error");
      expect(snapshot.installed).toBe(true);
      expect(snapshot.message).toContain("ACP startup failed");
    }),
  );

  it.effect("discovers the model catalog from the ACP model config option", () =>
    Effect.gen(function* () {
      const snapshot = yield* Effect.scoped(
        Effect.gen(function* () {
          const devinPath = yield* makeFakeDevinCli({
            authStatus: "Logged in (via Devin).",
          });
          return yield* checkDevinProviderStatus(
            decodeDevinSettings({
              enabled: true,
              binaryPath: devinPath,
              customModels: ["my-custom-model"],
            }),
          );
        }),
      );

      expect(snapshot.status).toBe("ready");
      expect(snapshot.version).toBe("3000.2.17");
      expect(snapshot.auth.status).toBe("authenticated");
      // Discovered from the mock agent's model config option, plus the
      // user-configured custom model appended after the built-ins.
      expect(snapshot.models.map((model) => model.slug)).toEqual([
        "default",
        "composer-2",
        "composer-2[fast=true]",
        "gpt-5.3-codex[reasoning=medium,fast=false]",
        "my-custom-model",
      ]);
      expect(snapshot.models.find((model) => model.slug === "default")?.isDefault).toBe(true);
    }),
  );
});
