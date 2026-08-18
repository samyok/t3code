/**
 * DevinAcpSupport — shared helpers for driving the Devin CLI (`devin acp`)
 * through the core ACP session runtime.
 *
 * Devin speaks standard ACP: models and modes are negotiated through session
 * config options (`category: "model"` / the `mode` option), so no
 * provider-specific extension runtime is needed. The one deliberate
 * difference from other ACP providers is authentication — calling ACP
 * `authenticate` makes the Devin CLI start an interactive browser PKCE flow
 * even when credentials already exist, so the runtime skips the request and
 * relies on the credentials stored by `devin auth login` (or env vars).
 *
 * @module provider/acp/DevinAcpSupport
 */
import {
  type DevinSettings,
  type ProviderInteractionMode,
  ProviderDriverKind,
  type RuntimeMode,
} from "@t3tools/contracts";
import * as Crypto from "effect/Crypto";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Scope from "effect/Scope";
import * as ChildProcessSpawner from "effect/unstable/process/ChildProcessSpawner";
import type * as EffectAcpErrors from "effect-acp/errors";
import type * as EffectAcpSchema from "effect-acp/schema";
import { normalizeModelSlug } from "@t3tools/shared/model";

import * as AcpSessionRuntime from "./AcpSessionRuntime.ts";
import {
  collectSessionConfigOptionValues,
  type AcpSessionMode,
  type AcpSessionModeState,
} from "./AcpRuntimeModel.ts";

const DEVIN_DRIVER_KIND = ProviderDriverKind.make("devin");

// Devin's ACP session modes are accept-edits ("Code"), ask, plan and bypass.
// "ask" deliberately never appears here: for Devin it means "answer without
// code changes", not "ask before acting", so mapping approval-required onto
// it would silence the agent instead of gating its tools.
const DEVIN_PLAN_MODE_ALIASES = ["plan", "architect"];
const DEVIN_IMPLEMENT_MODE_ALIASES = ["accept-edits", "code", "agent", "default", "implement"];
const DEVIN_BYPASS_MODE_ALIASES = ["bypass", "dangerous", "yolo"];

type DevinAcpRuntimeDevinSettings = Pick<DevinSettings, "binaryPath">;

interface DevinAcpRuntimeInput extends Omit<
  AcpSessionRuntime.AcpSessionRuntimeOptions,
  "authMethodId" | "clientCapabilities" | "spawn"
> {
  readonly childProcessSpawner: ChildProcessSpawner.ChildProcessSpawner["Service"];
  readonly devinSettings: DevinAcpRuntimeDevinSettings | null | undefined;
  readonly environment?: NodeJS.ProcessEnv;
}

export function buildDevinAcpSpawnInput(
  devinSettings: DevinAcpRuntimeDevinSettings | null | undefined,
  cwd: string,
  environment?: NodeJS.ProcessEnv,
): AcpSessionRuntime.AcpSpawnInput {
  return {
    command: devinSettings?.binaryPath || "devin",
    args: ["acp"],
    cwd,
    ...(environment ? { env: environment } : {}),
  };
}

export const makeDevinAcpRuntime = (
  input: DevinAcpRuntimeInput,
): Effect.Effect<
  AcpSessionRuntime.AcpSessionRuntime["Service"],
  EffectAcpErrors.AcpError,
  Crypto.Crypto | Scope.Scope
> =>
  Effect.gen(function* () {
    const acpContext = yield* Layer.build(
      AcpSessionRuntime.layer({
        ...input,
        spawn: buildDevinAcpSpawnInput(input.devinSettings, input.cwd, input.environment),
        authMethodId: null,
      }).pipe(
        Layer.provide(
          Layer.succeed(ChildProcessSpawner.ChildProcessSpawner, input.childProcessSpawner),
        ),
      ),
    );
    return yield* Effect.service(AcpSessionRuntime.AcpSessionRuntime).pipe(
      Effect.provide(acpContext),
    );
  });

export function resolveDevinAcpBaseModelId(model: string | null | undefined): string | undefined {
  return normalizeModelSlug(model, DEVIN_DRIVER_KIND) ?? undefined;
}

export function findDevinModelConfigOption(
  configOptions: ReadonlyArray<EffectAcpSchema.SessionConfigOption> | null | undefined,
): EffectAcpSchema.SessionConfigOption | undefined {
  return configOptions?.find(
    (option) => option.category === "model" && option.id.trim().length > 0,
  );
}

interface DevinAcpModelSelectionRuntime {
  readonly getConfigOptions: AcpSessionRuntime.AcpSessionRuntime["Service"]["getConfigOptions"];
  readonly setModel: (model: string) => Effect.Effect<unknown, EffectAcpErrors.AcpError>;
}

function currentDevinModelId(modelOption: EffectAcpSchema.SessionConfigOption): string | undefined {
  return modelOption.type === "select" ? modelOption.currentValue?.trim() || undefined : undefined;
}

/**
 * Selects the requested base model through Devin's negotiated model config
 * option. A model that Devin's account does not advertise is skipped rather
 * than failed — the static client-side default (`adaptive`) may not exist on
 * every plan, and keeping the session's own default is always safe.
 * Returns the model id the session actually runs on, or `undefined` when
 * nothing is known.
 */
export function applyDevinAcpModelSelection<E>(input: {
  readonly runtime: DevinAcpModelSelectionRuntime;
  readonly model: string | null | undefined;
  readonly mapError: (cause: EffectAcpErrors.AcpError) => E;
}): Effect.Effect<string | undefined, E> {
  return Effect.gen(function* () {
    const requestedModelId = resolveDevinAcpBaseModelId(input.model);
    const modelOption = findDevinModelConfigOption(yield* input.runtime.getConfigOptions);
    if (!modelOption) {
      return undefined;
    }
    if (requestedModelId === undefined || currentDevinModelId(modelOption) === requestedModelId) {
      return currentDevinModelId(modelOption);
    }
    if (!collectSessionConfigOptionValues(modelOption).includes(requestedModelId)) {
      return currentDevinModelId(modelOption);
    }
    yield* input.runtime.setModel(requestedModelId).pipe(Effect.mapError(input.mapError));
    return requestedModelId;
  });
}

function normalizeModeSearchText(mode: AcpSessionMode): string {
  return [mode.id, mode.name, mode.description]
    .filter((value): value is string => typeof value === "string" && value.length > 0)
    .join(" ")
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, " ")
    .trim();
}

function findDevinModeByAliases(
  modes: ReadonlyArray<AcpSessionMode>,
  aliases: ReadonlyArray<string>,
): AcpSessionMode | undefined {
  for (const alias of aliases) {
    const exact = modes.find(
      (mode) => mode.id.toLowerCase() === alias || mode.name.toLowerCase() === alias,
    );
    if (exact) {
      return exact;
    }
  }
  for (const alias of aliases) {
    const partial = modes.find((mode) => normalizeModeSearchText(mode).includes(alias));
    if (partial) {
      return partial;
    }
  }
  return undefined;
}

/**
 * Maps T3 Code's interaction and runtime modes onto Devin's ACP session
 * modes. Returns `undefined` when no switch should be attempted, leaving
 * the session in the mode Devin selected on its own.
 */
export function resolveDevinRequestedModeId(input: {
  readonly interactionMode: ProviderInteractionMode | undefined;
  readonly runtimeMode: RuntimeMode;
  readonly modeState: AcpSessionModeState | undefined;
}): string | undefined {
  const modeState = input.modeState;
  if (!modeState) {
    return undefined;
  }

  if (input.interactionMode === "plan") {
    return findDevinModeByAliases(modeState.availableModes, DEVIN_PLAN_MODE_ALIASES)?.id;
  }

  if (input.runtimeMode === "full-access") {
    return (
      findDevinModeByAliases(modeState.availableModes, DEVIN_BYPASS_MODE_ALIASES)?.id ??
      findDevinModeByAliases(modeState.availableModes, DEVIN_IMPLEMENT_MODE_ALIASES)?.id
    );
  }

  return findDevinModeByAliases(modeState.availableModes, DEVIN_IMPLEMENT_MODE_ALIASES)?.id;
}
