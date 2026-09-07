import {
  ApprovalRequestId,
  DEVIN_DEFAULT_MODEL,
  EventId,
  ProviderDriverKind,
  ProviderInstanceId,
  RuntimeRequestId,
  TurnId,
  type DevinSettings,
  type ProviderApprovalDecision,
  type ProviderRuntimeEvent,
  type ProviderSession,
  type ProviderUserInputAnswers,
  type RuntimeMode,
  type ThreadId,
  type TurnCompletedPayload,
} from "@t3tools/contracts";
import * as Crypto from "effect/Crypto";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as PubSub from "effect/PubSub";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";
import * as SynchronizedRef from "effect/SynchronizedRef";
import * as ChildProcessSpawner from "effect/unstable/process/ChildProcessSpawner";
import * as AcpErrors from "effect-acp/errors";
import type * as AcpSchema from "effect-acp/schema";

import { resolveAttachmentPath } from "../../attachmentStore.ts";
import { ServerConfig } from "../../config.ts";
import {
  ProviderAdapterRequestError,
  ProviderAdapterSessionClosedError,
  ProviderAdapterSessionNotFoundError,
  ProviderAdapterValidationError,
  type ProviderAdapterError,
} from "../Errors.ts";
import { buildRuntimeInstructions } from "../RuntimeInstructions.ts";
import { mapAcpToAdapterError } from "../acp/AcpAdapterSupport.ts";
import {
  makeAcpAssistantItemEvent,
  makeAcpContentDeltaEvent,
  makeAcpPlanUpdatedEvent,
  makeAcpRequestOpenedEvent,
  makeAcpRequestResolvedEvent,
  makeAcpToolCallEvent,
} from "../acp/AcpCoreRuntimeEvents.ts";
import { makeAcpNativeLoggerFactory } from "../acp/AcpNativeLogging.ts";
import { parsePermissionRequest } from "../acp/AcpRuntimeModel.ts";
import type { AcpSessionRuntime } from "../acp/AcpSessionRuntime.ts";
import {
  applyDevinModelSelection,
  currentDevinModel,
  devinElicitationQuestions,
  devinElicitationResponse,
  devinPermissionResponse,
  makeDevinAcpRuntime,
} from "../acp/DevinAcpSupport.ts";
import type { ProviderAdapterShape } from "../Services/ProviderAdapter.ts";
import type { EventNdjsonLogger } from "./EventNdjsonLogger.ts";

const PROVIDER = ProviderDriverKind.make("devin");
const isAcpError = Schema.is(AcpErrors.AcpError);
const decodeResume = Schema.decodeUnknownOption(
  Schema.Struct({
    schemaVersion: Schema.Literal(1),
    sessionId: Schema.String.check(Schema.isMinLength(1)),
    defaultModel: Schema.optional(Schema.String.check(Schema.isMinLength(1))),
  }),
);
type Adapter = ProviderAdapterShape<ProviderAdapterError>;
type Runtime = AcpSessionRuntime["Service"];
type FormRequest = Extract<AcpSchema.ElicitationRequest, { mode: "form" }>;

interface SessionContext {
  readonly threadId: ThreadId;
  readonly nativeSessionId: string;
  readonly scope: Scope.Closeable;
  readonly runtime: Runtime;
  readonly promptLock: Semaphore.Semaphore;
  readonly approvals: Map<ApprovalRequestId, Deferred.Deferred<ProviderApprovalDecision>>;
  readonly questions: Map<
    ApprovalRequestId,
    {
      readonly request: FormRequest;
      readonly answers: Deferred.Deferred<ProviderUserInputAnswers | undefined>;
    }
  >;
  readonly turns: Array<{ id: TurnId; items: Array<unknown> }>;
  readonly defaultModel: string | undefined;
  session: ProviderSession;
  activeTurnId: TurnId | undefined;
  promptFiber: Fiber.Fiber<AcpSchema.PromptResponse, AcpErrors.AcpError> | undefined;
  generation: number;
  cancelledGeneration: number | undefined;
  planMode: boolean;
  planText: string;
  stopped: boolean;
  disconnected: boolean;
}

export interface DevinAdapterOptions {
  readonly instanceId?: ProviderInstanceId;
  readonly environment?: NodeJS.ProcessEnv;
  readonly nativeEventLogger?: EventNdjsonLogger;
  readonly onAvailableCommands?: (
    commands: ReadonlyArray<AcpSchema.AvailableCommand>,
    cwd: string,
  ) => Effect.Effect<void>;
}

function nativeMode(runtimeMode: RuntimeMode): string {
  return runtimeMode === "full-access"
    ? "bypass"
    : runtimeMode === "auto"
      ? "smart"
      : "accept-edits";
}

export const makeDevinAdapter = Effect.fn("makeDevinAdapter")(function* (
  settings: DevinSettings,
  options: DevinAdapterOptions = {},
) {
  const instanceId = options.instanceId ?? ProviderInstanceId.make("devin");
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const crypto = yield* Crypto.Crypto;
  const childProcessSpawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const config = yield* ServerConfig;
  const nativeLoggers = yield* makeAcpNativeLoggerFactory();
  const sessions = new Map<ThreadId, SessionContext>();
  const locks = yield* SynchronizedRef.make(new Map<ThreadId, Semaphore.Semaphore>());
  const events = yield* PubSub.unbounded<ProviderRuntimeEvent>();
  const now = DateTime.now.pipe(Effect.map(DateTime.formatIso));
  const randomId = crypto.randomUUIDv4.pipe(
    Effect.mapError(
      (cause) =>
        new ProviderAdapterRequestError({
          provider: PROVIDER,
          method: "crypto/randomUUIDv4",
          detail: "Failed to generate a Devin runtime identifier.",
          cause,
        }),
    ),
  );
  const stamp = Effect.all({ eventId: randomId.pipe(Effect.map(EventId.make)), createdAt: now });
  const emit = (event: ProviderRuntimeEvent) => PubSub.publish(events, event).pipe(Effect.asVoid);
  const mapError = (threadId: ThreadId, method: string, cause: AcpErrors.AcpError) =>
    mapAcpToAdapterError(PROVIDER, threadId, method, cause);
  const callbackError = (cause: ProviderAdapterError) =>
    new AcpErrors.AcpTransportError({
      detail: "Failed to handle a Devin ACP request.",
      cause,
    });
  const withThreadLock = <A, E, R>(threadId: ThreadId, effect: Effect.Effect<A, E, R>) =>
    SynchronizedRef.modifyEffect(locks, (current) => {
      const existing = current.get(threadId);
      if (existing) return Effect.succeed([existing, current] as const);
      return Semaphore.make(1).pipe(
        Effect.map((lock) => [lock, new Map(current).set(threadId, lock)] as const),
      );
    }).pipe(Effect.flatMap((lock) => lock.withPermit(effect)));
  const requireSession = Effect.fn("DevinAdapter.requireSession")(function* (threadId: ThreadId) {
    const context = sessions.get(threadId);
    if (!context || context.stopped) {
      return yield* new ProviderAdapterSessionNotFoundError({ provider: PROVIDER, threadId });
    }
    if (context.disconnected) {
      return yield* new ProviderAdapterSessionClosedError({ provider: PROVIDER, threadId });
    }
    return context;
  });
  const cancelRequests = (context: SessionContext) =>
    Effect.gen(function* () {
      yield* Effect.forEach(
        context.approvals.values(),
        (decision) => Deferred.succeed(decision, "cancel"),
        { discard: true },
      );
      yield* Effect.forEach(
        context.questions.values(),
        ({ answers }) => Deferred.succeed(answers, undefined),
        { discard: true },
      );
    });
  const stop = (context: SessionContext) =>
    context.promptLock.withPermit(
      Effect.gen(function* () {
        if (context.stopped) return;
        context.stopped = true;
        yield* cancelRequests(context);
        if (context.promptFiber && !context.disconnected)
          yield* context.runtime.cancel.pipe(Effect.ignore);
        yield* Scope.close(context.scope, Exit.void);
        sessions.delete(context.threadId);
        if (!context.disconnected)
          yield* emit({
            type: "session.exited",
            ...(yield* stamp),
            provider: PROVIDER,
            threadId: context.threadId,
            payload: { exitKind: "graceful" },
          });
      }),
    );

  const startSession: Adapter["startSession"] = (input) =>
    withThreadLock(
      input.threadId,
      Effect.gen(function* () {
        const issue = !settings.enabled
          ? "Devin is disabled in T3 Code settings."
          : input.provider !== undefined && input.provider !== PROVIDER
            ? "Expected the Devin provider."
            : input.modelSelection && input.modelSelection.instanceId !== instanceId
              ? "The selected model belongs to another provider instance."
              : !input.cwd?.trim()
                ? "cwd is required and must be non-empty."
                : input.runtimeMode === "approval-required"
                  ? "Devin ACP does not support Supervised mode. Choose Auto-accept edits, Auto, or Full access."
                  : undefined;
        if (issue)
          return yield* new ProviderAdapterValidationError({
            provider: PROVIDER,
            operation: "startSession",
            issue,
          });
        const resume = decodeResume(input.resumeCursor);
        if (input.resumeCursor !== undefined && Option.isNone(resume)) {
          return yield* new ProviderAdapterValidationError({
            provider: PROVIDER,
            operation: "startSession",
            issue: "Invalid Devin session resume cursor.",
          });
        }
        const previous = sessions.get(input.threadId);
        if (previous) yield* stop(previous);
        const cwd = path.resolve(input.cwd!);
        const scope = yield* Scope.make("sequential");
        let transferred = false;
        yield* Effect.addFinalizer(() =>
          transferred ? Effect.void : Scope.close(scope, Exit.void),
        );
        const runtime = yield* makeDevinAcpRuntime({
          devinSettings: settings,
          ...(options.environment ? { environment: options.environment } : {}),
          childProcessSpawner,
          cwd,
          ...(Option.isSome(resume) ? { resumeSessionId: resume.value.sessionId } : {}),
          clientInfo: { name: "t3-code", version: "0.0.0" },
          ...nativeLoggers({
            nativeEventLogger: options.nativeEventLogger,
            provider: PROVIDER,
            threadId: input.threadId,
          }),
        }).pipe(
          Effect.provideService(Crypto.Crypto, crypto),
          Effect.provideService(Scope.Scope, scope),
          Effect.mapError((cause) => mapError(input.threadId, "session/start", cause)),
        );
        let context: SessionContext | undefined;
        yield* runtime.handleRequestPermission((request) =>
          Effect.gen(function* () {
            const ctx = context;
            if (!ctx || ctx.stopped || request.sessionId !== ctx.nativeSessionId)
              return { outcome: { outcome: "cancelled" } } as const;
            if (ctx.session.runtimeMode === "full-access")
              return devinPermissionResponse(request, "acceptForSession");
            const turnId = ctx.activeTurnId;
            const requestId = ApprovalRequestId.make(yield* randomId);
            const decision = yield* Deferred.make<ProviderApprovalDecision>();
            const permission = parsePermissionRequest(request);
            ctx.approvals.set(requestId, decision);
            yield* emit(
              makeAcpRequestOpenedEvent({
                stamp: yield* stamp,
                provider: PROVIDER,
                threadId: ctx.threadId,
                turnId,
                requestId: RuntimeRequestId.make(requestId),
                permissionRequest: permission,
                detail: permission.detail ?? request.toolCall.title ?? "Devin requests permission.",
                args: request,
                source: "acp.jsonrpc",
                method: "session/request_permission",
                rawPayload: request,
                approvalOptions: request.options.flatMap((option) => {
                  const mapped =
                    option.kind === "allow_once"
                      ? "accept"
                      : option.kind === "allow_always"
                        ? "acceptForSession"
                        : option.kind === "reject_once"
                          ? "decline"
                          : undefined;
                  return mapped ? [{ decision: mapped, label: option.name }] : [];
                }),
              }),
            );
            const resolved = yield* Deferred.await(decision).pipe(
              Effect.ensuring(
                Effect.sync(() => {
                  ctx.approvals.delete(requestId);
                }),
              ),
            );
            yield* emit(
              makeAcpRequestResolvedEvent({
                stamp: yield* stamp,
                provider: PROVIDER,
                threadId: ctx.threadId,
                turnId,
                requestId: RuntimeRequestId.make(requestId),
                permissionRequest: permission,
                decision: resolved,
              }),
            );
            return devinPermissionResponse(request, resolved);
          }).pipe(Effect.mapError(callbackError)),
        );
        yield* runtime.handleElicitation((request) =>
          Effect.gen(function* () {
            const ctx = context;
            if (
              request.mode !== "form" ||
              !ctx ||
              ctx.stopped ||
              request.sessionId !== ctx.nativeSessionId
            )
              return { action: { action: "cancel" } } as const;
            const questions = devinElicitationQuestions(request);
            if (questions.length === 0)
              return { action: { action: "accept", content: {} } } as const;
            const turnId = ctx.activeTurnId;
            const requestId = ApprovalRequestId.make(yield* randomId);
            const answers = yield* Deferred.make<ProviderUserInputAnswers | undefined>();
            ctx.questions.set(requestId, { request, answers });
            yield* emit({
              type: "user-input.requested",
              ...(yield* stamp),
              provider: PROVIDER,
              threadId: ctx.threadId,
              turnId,
              requestId: RuntimeRequestId.make(requestId),
              payload: { questions },
              raw: { source: "acp.jsonrpc", method: "session/elicitation", payload: request },
            });
            const resolved = yield* Deferred.await(answers).pipe(
              Effect.ensuring(
                Effect.sync(() => {
                  ctx.questions.delete(requestId);
                }),
              ),
            );
            yield* emit({
              type: "user-input.resolved",
              ...(yield* stamp),
              provider: PROVIDER,
              threadId: ctx.threadId,
              turnId,
              requestId: RuntimeRequestId.make(requestId),
              payload: { answers: resolved ?? {} },
            });
            return resolved === undefined
              ? ({ action: { action: "cancel" } } as const)
              : (devinElicitationResponse(request, resolved) ??
                  ({ action: { action: "cancel" } } as const));
          }).pipe(Effect.mapError(callbackError)),
        );
        const started = yield* runtime
          .start()
          .pipe(Effect.mapError((cause) => mapError(input.threadId, "session/start", cause)));
        const defaultModel =
          (Option.isSome(resume) ? resume.value.defaultModel : undefined) ??
          currentDevinModel(yield* runtime.getConfigOptions);
        yield* applyDevinModelSelection({
          runtime,
          model: input.modelSelection?.model,
          defaultModel,
        }).pipe(
          Effect.mapError((cause) => mapError(input.threadId, "session/set_config_option", cause)),
        );
        yield* runtime
          .setMode(nativeMode(input.runtimeMode))
          .pipe(
            Effect.mapError((cause) =>
              mapError(input.threadId, "session/set_config_option", cause),
            ),
          );
        const timestamp = yield* now;
        const session: ProviderSession = {
          provider: PROVIDER,
          providerInstanceId: instanceId,
          threadId: input.threadId,
          status: "ready",
          runtimeMode: input.runtimeMode,
          cwd,
          model: input.modelSelection?.model ?? DEVIN_DEFAULT_MODEL,
          resumeCursor: {
            schemaVersion: 1,
            sessionId: started.sessionId,
            ...(defaultModel ? { defaultModel } : {}),
          },
          createdAt: timestamp,
          updatedAt: timestamp,
        };
        const ctx: SessionContext = {
          threadId: input.threadId,
          nativeSessionId: started.sessionId,
          scope,
          runtime,
          promptLock: yield* Semaphore.make(1),
          approvals: new Map(),
          questions: new Map(),
          turns: [],
          defaultModel,
          session,
          activeTurnId: undefined,
          promptFiber: undefined,
          generation: 0,
          cancelledGeneration: undefined,
          planMode: false,
          planText: "",
          stopped: false,
          disconnected: false,
        };
        context = ctx;
        yield* Stream.runForEach(runtime.getEvents(), (event) =>
          Effect.gen(function* () {
            if (event._tag === "EventStreamBarrier") {
              yield* Deferred.succeed(event.acknowledge, undefined);
              return;
            }
            if (ctx.stopped) return;
            if (event._tag === "AvailableCommandsUpdated") {
              yield* options.onAvailableCommands?.(event.availableCommands, cwd) ?? Effect.void;
              return;
            }
            const base = {
              stamp: yield* stamp,
              provider: PROVIDER,
              threadId: ctx.threadId,
              turnId: ctx.activeTurnId,
            };
            switch (event._tag) {
              case "AssistantItemStarted":
              case "AssistantItemCompleted":
                yield* emit(
                  makeAcpAssistantItemEvent({
                    ...base,
                    itemId: event.itemId,
                    lifecycle:
                      event._tag === "AssistantItemStarted" ? "item.started" : "item.completed",
                  }),
                );
                break;
              case "ContentDelta":
              case "ThoughtDelta":
                if (ctx.planMode && event._tag === "ContentDelta") ctx.planText += event.text;
                yield* emit(
                  makeAcpContentDeltaEvent({
                    ...base,
                    ...(event._tag === "ContentDelta" && event.itemId
                      ? { itemId: event.itemId }
                      : {}),
                    text: event.text,
                    streamKind: event._tag === "ThoughtDelta" ? "reasoning_text" : "assistant_text",
                    rawPayload: event.rawPayload,
                  }),
                );
                break;
              case "PlanUpdated":
                yield* emit(
                  makeAcpPlanUpdatedEvent({
                    ...base,
                    payload: event.payload,
                    source: "acp.jsonrpc",
                    method: "session/update",
                    rawPayload: event.rawPayload,
                  }),
                );
                break;
              case "ToolCallUpdated":
                yield* emit(
                  makeAcpToolCallEvent({
                    ...base,
                    toolCall: event.toolCall,
                    rawPayload: event.rawPayload,
                  }),
                );
                break;
              case "ConnectionTerminated":
                ctx.disconnected = true;
                ctx.session = {
                  ...ctx.session,
                  status: "error",
                  lastError: event.error.message,
                  updatedAt: yield* now,
                };
                yield* cancelRequests(ctx);
                yield* emit({
                  type: "session.state.changed",
                  ...base.stamp,
                  provider: PROVIDER,
                  threadId: ctx.threadId,
                  payload: { state: "error", reason: event.error.message },
                });
                yield* emit({
                  type: "session.exited",
                  ...(yield* stamp),
                  provider: PROVIDER,
                  threadId: ctx.threadId,
                  payload: { exitKind: "error", reason: event.error.message },
                });
                break;
              default:
                break;
            }
          }),
        ).pipe(
          Effect.catch((cause) =>
            Effect.logError("Failed to process Devin runtime events.", { cause }),
          ),
          Effect.forkIn(scope),
        );
        yield* runtime.drainEvents;
        sessions.set(input.threadId, ctx);
        transferred = true;
        yield* emit({
          type: "session.started",
          ...(yield* stamp),
          provider: PROVIDER,
          threadId: input.threadId,
          payload: { resume: session.resumeCursor },
        });
        yield* emit({
          type: "session.state.changed",
          ...(yield* stamp),
          provider: PROVIDER,
          threadId: input.threadId,
          payload: { state: "ready", reason: "Devin ACP session ready" },
        });
        yield* emit({
          type: "thread.started",
          ...(yield* stamp),
          provider: PROVIDER,
          threadId: input.threadId,
          payload: { providerThreadId: started.sessionId },
        });
        return session;
      }).pipe(Effect.scoped),
    );

  const sendTurn: Adapter["sendTurn"] = Effect.fn("DevinAdapter.sendTurn")(function* (input) {
    const ctx = yield* requireSession(input.threadId);
    if (input.modelSelection && input.modelSelection.instanceId !== instanceId)
      return yield* new ProviderAdapterValidationError({
        provider: PROVIDER,
        operation: "sendTurn",
        issue: "The selected model belongs to another provider instance.",
      });
    const prompt: Array<AcpSchema.ContentBlock> = [];
    if (input.input?.trim()) prompt.push({ type: "text", text: input.input.trim() });
    for (const attachment of input.attachments ?? []) {
      if (attachment.type !== "image") continue;
      const filePath = resolveAttachmentPath({ attachmentsDir: config.attachmentsDir, attachment });
      if (!filePath)
        return yield* new ProviderAdapterValidationError({
          provider: PROVIDER,
          operation: "sendTurn",
          issue: "Invalid image attachment.",
        });
      const bytes = yield* fs.readFile(filePath).pipe(
        Effect.mapError(
          (cause) =>
            new ProviderAdapterRequestError({
              provider: PROVIDER,
              method: "session/prompt",
              detail: "Could not read image attachment.",
              cause,
            }),
        ),
      );
      prompt.push({
        type: "image",
        data: Buffer.from(bytes).toString("base64"),
        mimeType: attachment.mimeType,
      });
    }
    if (prompt.length === 0)
      return yield* new ProviderAdapterValidationError({
        provider: PROVIDER,
        operation: "sendTurn",
        issue: "Turn requires non-empty text or attachments.",
      });
    let intent: { turnId: TurnId; generation: number; settled: boolean } | undefined;
    const finish = (turn: NonNullable<typeof intent>, payload: TurnCompletedPayload) =>
      Effect.gen(function* () {
        if (turn.settled || ctx.stopped || ctx.generation !== turn.generation) return;
        if (ctx.cancelledGeneration === turn.generation) {
          payload = { state: "cancelled", stopReason: "cancelled" };
        }
        turn.settled = true;
        ctx.activeTurnId = undefined;
        ctx.promptFiber = undefined;
        ctx.session = {
          ...ctx.session,
          status: ctx.disconnected || payload.state === "failed" ? "error" : "ready",
          activeTurnId: undefined,
          updatedAt: yield* now,
          lastError: payload.errorMessage ?? (ctx.disconnected ? ctx.session.lastError : undefined),
        };
        if (ctx.planMode && ctx.planText.trim() && payload.state === "completed")
          yield* emit({
            type: "turn.proposed.completed",
            ...(yield* stamp),
            provider: PROVIDER,
            threadId: ctx.threadId,
            turnId: turn.turnId,
            payload: { planMarkdown: ctx.planText.trim() },
          });
        yield* emit({
          type: "turn.completed",
          ...(yield* stamp),
          provider: PROVIDER,
          threadId: ctx.threadId,
          turnId: turn.turnId,
          payload,
        });
      }).pipe(Effect.uninterruptible);
    return yield* Effect.gen(function* () {
      const launched = yield* ctx.promptLock.withPermit(
        Effect.gen(function* () {
          yield* requireSession(input.threadId);
          const steering = ctx.activeTurnId !== undefined;
          const turn = {
            turnId: ctx.activeTurnId ?? TurnId.make(yield* randomId),
            generation: ++ctx.generation,
            settled: false,
          };
          intent = turn;
          ctx.activeTurnId = turn.turnId;
          if (!steering)
            yield* emit({
              type: "turn.started",
              ...(yield* stamp),
              provider: PROVIDER,
              threadId: ctx.threadId,
              turnId: turn.turnId,
              payload: {},
            });
          if (ctx.promptFiber) {
            yield* cancelRequests(ctx);
            yield* ctx.runtime.cancel;
            yield* Fiber.await(ctx.promptFiber);
          }
          const model = input.modelSelection?.model ?? ctx.session.model;
          yield* applyDevinModelSelection({
            runtime: ctx.runtime,
            model,
            defaultModel: ctx.defaultModel,
          });
          ctx.planMode = input.interactionMode === "plan";
          ctx.planText = "";
          yield* ctx.runtime.setMode(ctx.planMode ? "plan" : nativeMode(ctx.session.runtimeMode));
          ctx.session = {
            ...ctx.session,
            status: "running",
            activeTurnId: turn.turnId,
            model,
            updatedAt: yield* now,
          };
          const dispatched = yield* Deferred.make<void>();
          const fiber = yield* ctx.runtime
            .prompt(
              {
                prompt: [
                  ...prompt,
                  {
                    type: "text",
                    text: buildRuntimeInstructions({
                      harness: "Devin",
                      model: currentDevinModel(yield* ctx.runtime.getConfigOptions),
                    }),
                  },
                ],
              },
              { dispatched },
            )
            .pipe(Effect.forkIn(ctx.scope));
          ctx.promptFiber = fiber;
          yield* Effect.raceFirst(
            Deferred.await(dispatched),
            Fiber.await(fiber).pipe(
              Effect.flatMap((exit) => exit),
              Effect.asVoid,
            ),
          );
          return { turn, fiber };
        }),
      );
      const result = yield* Fiber.await(launched.fiber).pipe(Effect.flatMap((exit) => exit));
      yield* ctx.runtime.drainEvents;
      if (ctx.stopped)
        return yield* new ProviderAdapterSessionClosedError({
          provider: PROVIDER,
          threadId: ctx.threadId,
        });
      const record = ctx.turns.find((turn) => turn.id === launched.turn.turnId);
      if (record) record.items.push(result);
      else ctx.turns.push({ id: launched.turn.turnId, items: [result] });
      yield* ctx.promptLock.withPermit(
        finish(launched.turn, {
          state: result.stopReason === "cancelled" ? "cancelled" : "completed",
          stopReason: result.stopReason,
        }),
      );
      return {
        threadId: ctx.threadId,
        turnId: launched.turn.turnId,
        resumeCursor: ctx.session.resumeCursor,
      };
    }).pipe(
      Effect.mapError((cause) =>
        isAcpError(cause) ? mapError(ctx.threadId, "session/prompt", cause) : cause,
      ),
      Effect.tapError((cause) =>
        Effect.suspend(() =>
          intent
            ? ctx.promptLock.withPermit(
                finish(intent, { state: "failed", errorMessage: cause.message }),
              )
            : Effect.void,
        ),
      ),
      Effect.onInterrupt(() =>
        ctx.promptLock.withPermit(
          Effect.gen(function* () {
            if (!intent || intent.settled || ctx.stopped || intent.generation !== ctx.generation)
              return;
            yield* cancelRequests(ctx);
            yield* ctx.runtime.cancel.pipe(Effect.ignore);
            if (ctx.promptFiber) yield* Fiber.interrupt(ctx.promptFiber);
            yield* finish(intent, { state: "cancelled", stopReason: "cancelled" });
          }),
        ),
      ),
    );
  });

  const interruptTurn: Adapter["interruptTurn"] = (threadId) =>
    Effect.gen(function* () {
      const ctx = yield* requireSession(threadId);
      yield* ctx.promptLock.withPermit(
        Effect.gen(function* () {
          ctx.cancelledGeneration = ctx.generation;
          yield* cancelRequests(ctx);
          yield* ctx.runtime.cancel.pipe(
            Effect.mapError((cause) => mapError(threadId, "session/cancel", cause)),
          );
        }),
      );
    });
  const respondToRequest: Adapter["respondToRequest"] = (threadId, requestId, decision) =>
    Effect.gen(function* () {
      const ctx = yield* requireSession(threadId);
      const pending = ctx.approvals.get(requestId);
      if (!pending)
        return yield* new ProviderAdapterRequestError({
          provider: PROVIDER,
          method: "session/request_permission",
          detail: "This approval request is no longer pending.",
        });
      yield* Deferred.succeed(pending, decision);
    });
  const respondToUserInput: Adapter["respondToUserInput"] = (threadId, requestId, answers) =>
    Effect.gen(function* () {
      const ctx = yield* requireSession(threadId);
      const pending = ctx.questions.get(requestId);
      if (!pending)
        return yield* new ProviderAdapterRequestError({
          provider: PROVIDER,
          method: "session/elicitation",
          detail: "This user-input request is no longer pending.",
        });
      if (!devinElicitationResponse(pending.request, answers))
        return yield* new ProviderAdapterValidationError({
          provider: PROVIDER,
          operation: "respondToUserInput",
          issue: "Answers do not match the requested form.",
        });
      yield* Deferred.succeed(pending.answers, answers);
    });
  const stopAll = () => Effect.forEach(Array.from(sessions.values()), stop, { discard: true });
  yield* Effect.addFinalizer(() =>
    stopAll().pipe(
      Effect.catch((cause) => Effect.logError("Failed to stop Devin sessions.", { cause })),
      Effect.ensuring(PubSub.shutdown(events)),
    ),
  );
  return {
    provider: PROVIDER,
    capabilities: { sessionModelSwitch: "in-session", supportsConversationRollback: false },
    compaction: { type: "slash-command", command: "/compact" },
    startSession,
    sendTurn,
    interruptTurn,
    respondToRequest,
    respondToUserInput,
    stopAll,
    stopSession: (threadId) =>
      withThreadLock(
        threadId,
        Effect.gen(function* () {
          const ctx = sessions.get(threadId);
          if (ctx) yield* stop(ctx);
        }),
      ),
    listSessions: () =>
      Effect.sync(() => Array.from(sessions.values(), (ctx) => ({ ...ctx.session }))),
    hasSession: (threadId) =>
      Effect.sync(() => {
        const ctx = sessions.get(threadId);
        return ctx !== undefined && !ctx.stopped && !ctx.disconnected;
      }),
    readThread: (threadId) =>
      requireSession(threadId).pipe(Effect.map((ctx) => ({ threadId, turns: [...ctx.turns] }))),
    rollbackThread: () =>
      Effect.fail(
        new ProviderAdapterValidationError({
          provider: PROVIDER,
          operation: "rollbackThread",
          issue: "Devin ACP does not support conversation rollback.",
        }),
      ),
    streamEvents: Stream.fromPubSub(events),
  } satisfies Adapter;
});
