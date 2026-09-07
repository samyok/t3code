import {
  DEVIN_DEFAULT_MODEL,
  type DevinSettings,
  type ServerProviderAuth,
  type ServerProviderModel,
} from "@t3tools/contracts";
import { HostProcessEnvironment, HostProcessWorkingDirectory } from "@t3tools/shared/hostProcess";
import { resolveSpawnCommand } from "@t3tools/shared/shell";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import { ChildProcess, ChildProcessSpawner } from "effect/unstable/process";

import { makeDevinAcpRuntime, resolveDevinBinaryPath } from "../acp/DevinAcpSupport.ts";
import {
  AUTH_PROBE_TIMEOUT_MS,
  buildServerProvider,
  COMPACT_SLASH_COMMAND,
  DEFAULT_TIMEOUT_MS,
  isCommandMissingCause,
  providerModelsFromSettings,
  spawnAndCollect,
  type ProviderProbeResult,
} from "../providerSnapshot.ts";

const PRESENTATION = {
  displayName: "Devin",
  badgeLabel: "Early Access",
  showInteractionModeToggle: true,
  supportedRuntimeModes: ["auto-accept-edits", "auto", "full-access"],
} as const;
const CAPABILITIES = { optionDescriptors: [] };
const DEFAULT_MODELS: ReadonlyArray<ServerProviderModel> = [
  {
    slug: DEVIN_DEFAULT_MODEL,
    name: "CLI default",
    isDefault: true,
    isCustom: false,
    capabilities: CAPABILITIES,
  },
];
const decodeModels = Schema.decodeUnknownOption(
  Schema.fromJsonString(
    Schema.Struct({
      families: Schema.Array(
        Schema.Struct({
          variants: Schema.Array(Schema.Struct({ model_uid: Schema.String, label: Schema.String })),
        }),
      ),
    }),
  ),
);

export function parseDevinModels(output: string): ReadonlyArray<ServerProviderModel> | undefined {
  const decoded = decodeModels(output);
  if (Option.isNone(decoded)) return undefined;
  const seen = new Set([DEVIN_DEFAULT_MODEL]);
  return decoded.value.families.flatMap((family) =>
    family.variants.flatMap((variant) => {
      const slug = variant.model_uid.trim();
      if (!slug || seen.has(slug)) return [];
      seen.add(slug);
      return [
        { slug, name: variant.label.trim() || slug, isCustom: false, capabilities: CAPABILITIES },
      ];
    }),
  );
}

export function parseDevinAuthStatus(output: string): ServerProviderAuth {
  if (/^\s*(?:not logged in|not authenticated|logged out)\b/im.test(output)) {
    return { status: "unauthenticated" };
  }
  if (/^\s*logged in\b/im.test(output)) {
    return { status: "authenticated", type: "cli", label: "Devin account" };
  }
  return { status: "unknown" };
}

function snapshot(
  settings: DevinSettings,
  checkedAt: string,
  probe: ProviderProbeResult,
  models: ReadonlyArray<ServerProviderModel> = [],
) {
  return buildServerProvider({
    presentation: PRESENTATION,
    enabled: settings.enabled,
    checkedAt,
    models: providerModelsFromSettings(
      [...DEFAULT_MODELS, ...models],
      settings.customModels,
      CAPABILITIES,
    ),
    slashCommands: [
      COMPACT_SLASH_COMMAND,
      { name: "help", description: "List Devin commands and skills" },
      { name: "context", description: "Inspect the current context" },
    ],
    probe,
  });
}

export const buildInitialDevinProviderSnapshot = Effect.fn("buildInitialDevinProviderSnapshot")(
  function* (settings: DevinSettings) {
    return snapshot(settings, DateTime.formatIso(yield* DateTime.now), {
      installed: settings.enabled,
      version: null,
      status: "warning",
      auth: { status: "unknown" },
      message: settings.enabled
        ? "Checking Devin CLI availability..."
        : "Devin is disabled in T3 Code settings.",
    });
  },
);

const runDevinCommand = Effect.fn("runDevinCommand")(function* (
  settings: DevinSettings,
  args: ReadonlyArray<string>,
  environment: NodeJS.ProcessEnv,
) {
  const command = settings.binaryPath || "devin";
  const resolved = yield* resolveSpawnCommand(command, args, { env: environment });
  return yield* spawnAndCollect(
    command,
    ChildProcess.make(resolved.command, resolved.args, {
      env: environment,
      shell: resolved.shell,
    }),
  );
});

export const checkDevinProviderStatus = Effect.fn("checkDevinProviderStatus")(function* (
  settings: DevinSettings,
  environment?: NodeJS.ProcessEnv,
) {
  if (!settings.enabled) return yield* buildInitialDevinProviderSnapshot(settings);
  const checkedAt = DateTime.formatIso(yield* DateTime.now);
  const env = environment ?? (yield* HostProcessEnvironment);
  const cliSettings = {
    ...settings,
    binaryPath: yield* resolveDevinBinaryPath(settings.binaryPath, env),
  };
  const cliName = cliSettings.binaryPath.includes("devin-insiders") ? "devin-insiders" : "devin";
  const versionResult = yield* runDevinCommand(cliSettings, ["--version"], env).pipe(
    Effect.timeoutOption(DEFAULT_TIMEOUT_MS),
    Effect.result,
  );
  if (Result.isFailure(versionResult)) {
    const missing = isCommandMissingCause(versionResult.failure);
    return snapshot(settings, checkedAt, {
      installed: !missing,
      version: null,
      status: "error",
      auth: { status: "unknown" },
      message: missing
        ? "Devin CLI (`devin` or `devin-insiders`) is not installed or not on PATH."
        : "Failed to execute the Devin CLI health check.",
    });
  }
  if (Option.isNone(versionResult.success) || versionResult.success.value.code !== 0) {
    return snapshot(settings, checkedAt, {
      installed: true,
      version: null,
      status: "error",
      auth: { status: "unknown" },
      message: `Devin CLI failed or timed out while running \`${cliName} --version\`.`,
    });
  }
  const versionOutput = versionResult.success.value;
  const version =
    `${versionOutput.stdout}\n${versionOutput.stderr}`.match(
      /\b\d+\.\d+\.\d+(?:-[\w.-]+)?\b/,
    )?.[0] ?? null;
  const authResult = yield* runDevinCommand(cliSettings, ["auth", "status"], env).pipe(
    Effect.timeoutOption(AUTH_PROBE_TIMEOUT_MS),
    Effect.orElseSucceed(() => Option.none()),
  );
  const auth: ServerProviderAuth = env.WINDSURF_API_KEY?.trim()
    ? { status: "authenticated", type: "api_key", label: "Windsurf API key" }
    : Option.isSome(authResult)
      ? parseDevinAuthStatus(`${authResult.value.stdout}\n${authResult.value.stderr}`)
      : { status: "unknown" };
  if (auth.status === "unauthenticated") {
    return snapshot(settings, checkedAt, {
      installed: true,
      version,
      status: "error",
      auth,
      message: `Devin CLI is not logged in. Run \`${cliName} auth login\` on this environment.`,
    });
  }
  const cwd = yield* HostProcessWorkingDirectory;
  const childProcessSpawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const [modelResult, acpResult] = yield* Effect.all(
    [
      runDevinCommand(cliSettings, ["models", "list", "--format", "json"], env).pipe(
        Effect.timeoutOption(20_000),
        Effect.orElseSucceed(() => Option.none()),
      ),
      Effect.gen(function* () {
        const runtime = yield* makeDevinAcpRuntime({
          devinSettings: cliSettings,
          environment: env,
          childProcessSpawner,
          cwd,
          clientInfo: { name: "t3-code-provider-probe", version: "0.0.0" },
        });
        return yield* runtime.initialize();
      }).pipe(
        Effect.scoped,
        Effect.timeoutOption(8_000),
        Effect.orElseSucceed(() => Option.none()),
      ),
    ],
    { concurrency: "unbounded" },
  );
  const models =
    Option.isSome(modelResult) && modelResult.value.code === 0
      ? parseDevinModels(modelResult.value.stdout)
      : undefined;
  const message = Option.isNone(acpResult)
    ? `Devin CLI is installed but ACP initialization failed. Run \`${cliName} update\` and try again.`
    : auth.status === "unknown"
      ? `Could not verify Devin authentication. Run \`${cliName} auth status\` on this environment.`
      : !models?.length
        ? "Devin model discovery failed. The CLI default and custom models are still available."
        : undefined;
  return snapshot(
    settings,
    checkedAt,
    {
      installed: true,
      version,
      status: Option.isNone(acpResult) ? "error" : auth.status === "unknown" ? "warning" : "ready",
      auth,
      ...(message ? { message } : {}),
    },
    models,
  );
});
