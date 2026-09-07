import * as Crypto from "effect/Crypto";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import { ChildProcessSpawner } from "effect/unstable/process";
import { TextGenerationError, type DevinSettings, type ModelSelection } from "@t3tools/contracts";
import { sanitizeBranchFragment, sanitizeFeatureBranchName } from "@t3tools/shared/git";
import { extractJsonObject } from "@t3tools/shared/schemaJson";

import {
  applyDevinModelSelection,
  currentDevinModel,
  makeDevinAcpRuntime,
} from "../provider/acp/DevinAcpSupport.ts";
import type * as TextGeneration from "./TextGeneration.ts";
import {
  buildBranchNamePrompt,
  buildCommitMessagePrompt,
  buildPrContentPrompt,
  buildThreadTitlePrompt,
} from "./TextGenerationPrompts.ts";
import {
  sanitizeCommitSubject,
  sanitizePrTitle,
  sanitizeThreadTitle,
} from "./TextGenerationUtils.ts";

export const makeDevinTextGeneration = Effect.fn("makeDevinTextGeneration")(function* (
  settings: DevinSettings,
  environment?: NodeJS.ProcessEnv,
) {
  const crypto = yield* Crypto.Crypto;
  const childProcessSpawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const runJson = <S extends Schema.Top>(input: {
    readonly operation:
      | "generateCommitMessage"
      | "generatePrContent"
      | "generateBranchName"
      | "generateThreadTitle";
    readonly cwd: string;
    readonly prompt: string;
    readonly outputSchema: S;
    readonly modelSelection: ModelSelection;
  }): Effect.Effect<S["Type"], TextGenerationError, S["DecodingServices"]> =>
    Effect.gen(function* () {
      if (!settings.enabled)
        return yield* new TextGenerationError({
          operation: input.operation,
          detail: "Devin is disabled in T3 Code settings.",
        });
      const runtime = yield* makeDevinAcpRuntime({
        devinSettings: settings,
        ...(environment ? { environment } : {}),
        childProcessSpawner,
        cwd: input.cwd,
        clientInfo: { name: "t3-code-text-generation", version: "0.0.0" },
      }).pipe(Effect.provideService(Crypto.Crypto, crypto));
      yield* runtime.handleRequestPermission(() =>
        Effect.succeed({ outcome: { outcome: "cancelled" } }),
      );
      yield* runtime.handleElicitation(() => Effect.succeed({ action: { action: "cancel" } }));
      let output = "";
      yield* Stream.runForEach(runtime.getEvents(), (event) => {
        if (event._tag === "EventStreamBarrier")
          return Deferred.succeed(event.acknowledge, undefined).pipe(Effect.asVoid);
        if (event._tag === "ContentDelta") output += event.text;
        return Effect.void;
      }).pipe(Effect.forkScoped);
      yield* runtime.start();
      yield* runtime.setMode("ask");
      yield* applyDevinModelSelection({
        runtime,
        model: input.modelSelection.model,
        defaultModel: currentDevinModel(yield* runtime.getConfigOptions),
      });
      const result = yield* runtime.prompt({ prompt: [{ type: "text", text: input.prompt }] });
      yield* runtime.drainEvents;
      if (result.stopReason === "cancelled" || !output.trim())
        return yield* new TextGenerationError({
          operation: input.operation,
          detail:
            result.stopReason === "cancelled"
              ? "Devin text generation was cancelled."
              : "Devin returned empty output.",
        });
      const decodeOutput = Schema.decodeEffect(Schema.fromJsonString(input.outputSchema));
      return yield* decodeOutput(extractJsonObject(output));
    }).pipe(
      Effect.scoped,
      Effect.timeoutOption(180_000),
      Effect.flatMap((result) =>
        Option.isSome(result)
          ? Effect.succeed(result.value)
          : Effect.fail(
              new TextGenerationError({
                operation: input.operation,
                detail: "Devin text generation timed out.",
              }),
            ),
      ),
      Effect.mapError(
        (cause) =>
          new TextGenerationError({ operation: input.operation, detail: cause.message, cause }),
      ),
    );

  const generateCommitMessage: TextGeneration.TextGeneration["Service"]["generateCommitMessage"] =
    Effect.fn("DevinTextGeneration.generateCommitMessage")(function* (input) {
      const generated = yield* runJson({
        operation: "generateCommitMessage",
        cwd: input.cwd,
        modelSelection: input.modelSelection,
        ...buildCommitMessagePrompt({
          branch: input.branch,
          stagedSummary: input.stagedSummary,
          stagedPatch: input.stagedPatch,
          includeBranch: input.includeBranch === true,
          policy: input.policy,
        }),
      });
      return {
        subject: sanitizeCommitSubject(generated.subject),
        body: generated.body.trim(),
        ...("branch" in generated && typeof generated.branch === "string"
          ? { branch: sanitizeFeatureBranchName(generated.branch) }
          : {}),
      };
    });
  const generatePrContent: TextGeneration.TextGeneration["Service"]["generatePrContent"] =
    Effect.fn("DevinTextGeneration.generatePrContent")(function* (input) {
      const generated = yield* runJson({
        operation: "generatePrContent",
        cwd: input.cwd,
        modelSelection: input.modelSelection,
        ...buildPrContentPrompt({
          baseBranch: input.baseBranch,
          headBranch: input.headBranch,
          commitSummary: input.commitSummary,
          diffSummary: input.diffSummary,
          diffPatch: input.diffPatch,
          policy: input.policy,
          changeRequestTemplate: input.changeRequestTemplate,
        }),
      });
      return { title: sanitizePrTitle(generated.title), body: generated.body.trim() };
    });
  const generateBranchName: TextGeneration.TextGeneration["Service"]["generateBranchName"] =
    Effect.fn("DevinTextGeneration.generateBranchName")(function* (input) {
      const generated = yield* runJson({
        operation: "generateBranchName",
        cwd: input.cwd,
        modelSelection: input.modelSelection,
        ...buildBranchNamePrompt({ message: input.message, attachments: input.attachments }),
      });
      return { branch: sanitizeBranchFragment(generated.branch) };
    });
  const generateThreadTitle: TextGeneration.TextGeneration["Service"]["generateThreadTitle"] =
    Effect.fn("DevinTextGeneration.generateThreadTitle")(function* (input) {
      const generated = yield* runJson({
        operation: "generateThreadTitle",
        cwd: input.cwd,
        modelSelection: input.modelSelection,
        ...buildThreadTitlePrompt({
          message: input.message,
          previousTitle: input.previousTitle,
          attachments: input.attachments,
        }),
      });
      return { title: sanitizeThreadTitle(generated.title) };
    });
  return {
    generateCommitMessage,
    generatePrContent,
    generateBranchName,
    generateThreadTitle,
  } satisfies TextGeneration.TextGeneration["Service"];
});
