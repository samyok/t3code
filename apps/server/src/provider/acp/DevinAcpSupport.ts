import {
  DEVIN_DEFAULT_MODEL,
  type DevinSettings,
  type ProviderApprovalDecision,
  type ProviderUserInputAnswers,
  type UserInputQuestion,
} from "@t3tools/contracts";
import { HostProcessEnvironment, HostProcessPlatform } from "@t3tools/shared/hostProcess";
import { SpawnExecutableResolution } from "@t3tools/shared/shell";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as ChildProcessSpawner from "effect/unstable/process/ChildProcessSpawner";
import type * as AcpSchema from "effect-acp/schema";

import * as AcpSessionRuntime from "./AcpSessionRuntime.ts";

export interface DevinAcpRuntimeInput extends Omit<
  AcpSessionRuntime.AcpSessionRuntimeOptions,
  "authMethodId" | "clientCapabilities" | "spawn"
> {
  readonly childProcessSpawner: ChildProcessSpawner.ChildProcessSpawner["Service"];
  readonly devinSettings: Pick<DevinSettings, "binaryPath">;
  readonly environment?: NodeJS.ProcessEnv;
}

export const resolveDevinBinaryPath = Effect.fn("resolveDevinBinaryPath")(function* (
  binaryPath: string | undefined,
  environment?: NodeJS.ProcessEnv,
) {
  const command = binaryPath?.trim() || "devin";
  if (command !== "devin") return command;
  const resolve = yield* SpawnExecutableResolution;
  const platform = yield* HostProcessPlatform;
  const env = environment ?? (yield* HostProcessEnvironment);
  return resolve("devin", platform, env) ?? resolve("devin-insiders", platform, env) ?? command;
});

export function buildDevinAcpSpawnInput(
  settings: Pick<DevinSettings, "binaryPath"> | undefined,
  cwd: string,
  environment?: NodeJS.ProcessEnv,
): AcpSessionRuntime.AcpSpawnInput {
  return {
    command: settings?.binaryPath || "devin",
    args: ["acp"],
    cwd,
    ...(environment ? { env: environment } : {}),
  };
}

export const makeDevinAcpRuntime = Effect.fn("makeDevinAcpRuntime")(function* (
  input: DevinAcpRuntimeInput,
) {
  const binaryPath = yield* resolveDevinBinaryPath(
    input.devinSettings.binaryPath,
    input.environment,
  );
  const context = yield* Layer.build(
    AcpSessionRuntime.layer({
      ...input,
      spawn: buildDevinAcpSpawnInput({ binaryPath }, input.cwd, input.environment),
      clientCapabilities: { elicitation: { form: {} } },
      cancelBehavior: "wait-for-prompt",
    }).pipe(
      Layer.provide(
        Layer.succeed(ChildProcessSpawner.ChildProcessSpawner, input.childProcessSpawner),
      ),
    ),
  );
  return yield* Effect.service(AcpSessionRuntime.AcpSessionRuntime).pipe(Effect.provide(context));
});

export function currentDevinModel(
  configOptions: ReadonlyArray<AcpSchema.SessionConfigOption>,
): string | undefined {
  const option = configOptions.find((entry) => entry.category === "model" || entry.id === "model");
  return option?.type === "select" ? option.currentValue.trim() || undefined : undefined;
}

export const applyDevinModelSelection = Effect.fn("applyDevinModelSelection")(function* (input: {
  readonly runtime: Pick<AcpSessionRuntime.AcpSessionRuntime["Service"], "setModel">;
  readonly model: string | undefined;
  readonly defaultModel: string | undefined;
}) {
  const requested = input.model?.trim();
  const model = requested === DEVIN_DEFAULT_MODEL ? input.defaultModel : requested;
  if (model) yield* input.runtime.setModel(model);
});

export function devinPermissionResponse(
  request: AcpSchema.RequestPermissionRequest,
  decision: ProviderApprovalDecision,
): AcpSchema.RequestPermissionResponse {
  if (decision === "cancel") return { outcome: { outcome: "cancelled" } };
  const kinds: ReadonlyArray<AcpSchema.PermissionOption["kind"]> =
    decision === "acceptForSession" || decision === "acceptAlways"
      ? ["allow_always", "allow_once"]
      : decision === "accept"
        ? ["allow_once"]
        : ["reject_once", "reject_always"];
  const option = kinds.flatMap((kind) => request.options.filter((entry) => entry.kind === kind))[0];
  return {
    outcome: option ? { outcome: "selected", optionId: option.optionId } : { outcome: "cancelled" },
  };
}

type FormRequest = Extract<AcpSchema.ElicitationRequest, { mode: "form" }>;

function elicitationOptions(property: AcpSchema.ElicitationPropertySchema) {
  if (property.type === "boolean") {
    return [
      { label: "Yes", value: "true", description: "" },
      { label: "No", value: "false", description: "" },
    ];
  }
  const entries =
    property.type === "string"
      ? (property.oneOf ?? property.enum?.map((value) => ({ const: value, title: value })) ?? [])
      : property.type === "array"
        ? "anyOf" in property.items
          ? property.items.anyOf
          : property.items.enum.map((value) => ({ const: value, title: value }))
        : [];
  return entries.map((entry) => ({
    label: entry.title?.trim() || entry.const,
    value: entry.const,
    description: "",
  }));
}

export function devinElicitationQuestions(request: FormRequest): ReadonlyArray<UserInputQuestion> {
  return Object.entries(request.requestedSchema.properties ?? {}).map(([id, property]) => {
    const options = elicitationOptions(property);
    return {
      id,
      header: property.title?.trim() || id,
      question: [
        request.message.trim(),
        property.description?.trim() || property.title?.trim() || id,
      ]
        .filter(Boolean)
        .join("\n\n"),
      options,
      allowCustomAnswer: options.length === 0,
      multiSelect: property.type === "array",
    };
  });
}

export function devinElicitationResponse(
  request: FormRequest,
  answers: ProviderUserInputAnswers,
): AcpSchema.ElicitationResponse | undefined {
  const entries: Array<[string, AcpSchema.ElicitationContentValue]> = [];
  for (const [id, property] of Object.entries(request.requestedSchema.properties ?? {})) {
    const raw = answers[id] ?? property.default;
    if (raw === undefined || raw === null) {
      if (request.requestedSchema.required?.includes(id)) return undefined;
      continue;
    }
    const options = elicitationOptions(property);
    switch (property.type) {
      case "boolean": {
        const value =
          typeof raw === "boolean"
            ? raw
            : raw === "true"
              ? true
              : raw === "false"
                ? false
                : undefined;
        if (value === undefined) return undefined;
        entries.push([id, value]);
        break;
      }
      case "number":
      case "integer": {
        const value =
          typeof raw === "number" ? raw : typeof raw === "string" && raw.trim() ? Number(raw) : NaN;
        if (!Number.isFinite(value) || (property.type === "integer" && !Number.isInteger(value)))
          return undefined;
        if (property.minimum != null && value < property.minimum) return undefined;
        if (property.maximum != null && value > property.maximum) return undefined;
        entries.push([id, value]);
        break;
      }
      case "array": {
        if (
          !Array.isArray(raw) ||
          !raw.every(
            (value): value is string =>
              typeof value === "string" && options.some((option) => option.value === value),
          )
        )
          return undefined;
        if (property.minItems != null && raw.length < property.minItems) return undefined;
        if (property.maxItems != null && raw.length > property.maxItems) return undefined;
        entries.push([id, raw]);
        break;
      }
      case "string": {
        if (
          typeof raw !== "string" ||
          (options.length > 0 && !options.some((option) => option.value === raw))
        )
          return undefined;
        if (property.minLength != null && raw.length < property.minLength) return undefined;
        if (property.maxLength != null && raw.length > property.maxLength) return undefined;
        entries.push([id, raw]);
        break;
      }
    }
  }
  return { action: { action: "accept", content: Object.fromEntries(entries) } };
}
