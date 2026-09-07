import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import {
  ApprovalRequestId,
  DEVIN_DEFAULT_MODEL,
  DevinSettings,
  ProviderInstanceId,
  ThreadId,
  type ProviderRuntimeEvent,
} from "@t3tools/contracts";
import { HostProcessEnvironment, HostProcessWorkingDirectory } from "@t3tools/shared/hostProcess";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";

import { ServerConfig } from "../../config.ts";
import { makeMockDevin } from "../../testUtils/mockDevin.ts";
import { makeDevinAdapter } from "./DevinAdapter.ts";

const decodeSettings = Schema.decodeSync(DevinSettings);
const instanceId = ProviderInstanceId.make("devin-test");
const threadId = ThreadId.make("devin-thread");
const testLayer = ServerConfig.layerTest(HostProcessWorkingDirectory.defaultValue(), {
  prefix: "t3-devin-adapter-",
}).pipe(Layer.provideMerge(NodeServices.layer));

const makeHarness = Effect.fn("makeDevinHarness")(function* (
  environment: Readonly<Record<string, string>> = {},
) {
  const cli = yield* makeMockDevin(environment);
  const adapter = yield* makeDevinAdapter(
    decodeSettings({ enabled: true, binaryPath: cli.binaryPath }),
    { instanceId },
  );
  const queue = yield* Queue.unbounded<ProviderRuntimeEvent>();
  const seen: ProviderRuntimeEvent[] = [];
  yield* Stream.runForEach(adapter.streamEvents, (event) => {
    seen.push(event);
    return Queue.offer(queue, event);
  }).pipe(Effect.forkScoped);
  const take = <K extends ProviderRuntimeEvent["type"]>(type: K) =>
    Effect.gen(function* () {
      while (true) {
        const event = yield* Queue.take(queue);
        if (event.type === type) return event as Extract<ProviderRuntimeEvent, { type: K }>;
      }
    });
  return {
    ...cli,
    adapter,
    take,
    seen,
    start: () => adapter.startSession({ threadId, cwd: cli.cwd, runtimeMode: "auto-accept-edits" }),
  };
});

it.layer(testLayer)("DevinAdapter", (it) => {
  it.effect("streams text, reasoning, plans and tools before settling a turn", () =>
    Effect.gen(function* () {
      const h = yield* makeHarness();
      const session = yield* h.start();
      expect(session.providerInstanceId).toBe(instanceId);
      const result = yield* h.adapter.sendTurn({ threadId, input: "Hello", attachments: [] });
      const completed = yield* h.take("turn.completed");
      expect(completed.turnId).toBe(result.turnId);
      expect(completed.payload.state).toBe("completed");
      expect(h.seen).toEqual(
        expect.arrayContaining([
          expect.objectContaining({
            type: "content.delta",
            payload: { streamKind: "assistant_text", delta: "Hello from Devin." },
          }),
          expect.objectContaining({
            type: "content.delta",
            payload: { streamKind: "reasoning_text", delta: "Thinking" },
          }),
          expect.objectContaining({ type: "turn.plan.updated" }),
          expect.objectContaining({ type: "item.completed", itemId: "tool-1" }),
        ]),
      );
      expect((yield* h.adapter.listSessions())[0]).toMatchObject({
        status: "ready",
        activeTurnId: undefined,
      });
      expect((yield* h.adapter.readThread(threadId)).turns).toHaveLength(1);
      yield* h.adapter.stopSession(threadId);
      expect(yield* h.adapter.hasSession(threadId)).toBe(false);
    }),
  );

  it.effect("resumes the native session and suppresses replayed assistant output", () =>
    Effect.gen(function* () {
      const h = yield* makeHarness();
      const session = yield* h.start();
      yield* h.adapter.stopSession(threadId);
      yield* h.adapter.startSession({
        threadId,
        cwd: h.cwd,
        runtimeMode: "auto-accept-edits",
        resumeCursor: session.resumeCursor,
      });
      yield* h.adapter.sendTurn({ threadId, input: "Continue" });
      yield* h.take("turn.completed");
      expect(
        h.seen.some(
          (event) => event.type === "content.delta" && event.payload.delta === "Old replay",
        ),
      ).toBe(false);
      expect(yield* h.readRequests).toContainEqual({
        method: "session/load",
        params: { sessionId: "devin-native-session", cwd: h.cwd, mcpServers: [] },
      });
    }),
  );

  it.effect("switches models in-session and restores the CLI default", () =>
    Effect.gen(function* () {
      const h = yield* makeHarness();
      yield* h.start();
      for (const model of ["other-model", DEVIN_DEFAULT_MODEL]) {
        yield* h.adapter.sendTurn({
          threadId,
          input: "Continue",
          modelSelection: { instanceId, model },
        });
        yield* h.take("turn.completed");
      }
      const requests = yield* h.readRequests;
      expect(requests).toContainEqual({
        method: "session/set_config_option",
        params: { sessionId: "devin-native-session", configId: "model", value: "other-model" },
      });
      expect(requests).toContainEqual({
        method: "session/set_config_option",
        params: { sessionId: "devin-native-session", configId: "model", value: "test-model" },
      });
      expect(requests.filter((request) => request.method === "session/new")).toHaveLength(1);
    }),
  );

  it.effect("retains the original default model across session resume", () =>
    Effect.gen(function* () {
      const h = yield* makeHarness({ T3_DEVIN_LOADED_MODEL: "other-model" });
      const session = yield* h.start();
      yield* h.adapter.stopSession(threadId);
      yield* h.adapter.startSession({
        threadId,
        cwd: h.cwd,
        runtimeMode: "auto-accept-edits",
        resumeCursor: session.resumeCursor,
      });
      yield* h.adapter.sendTurn({
        threadId,
        input: "Use the default",
        modelSelection: { instanceId, model: DEVIN_DEFAULT_MODEL },
      });
      yield* h.take("turn.completed");
      expect(yield* h.readRequests).toContainEqual({
        method: "session/set_config_option",
        params: { sessionId: "devin-native-session", configId: "model", value: "test-model" },
      });
    }),
  );

  it.effect("enters and leaves plan mode without leaving implementation read-only", () =>
    Effect.gen(function* () {
      const h = yield* makeHarness();
      yield* h.start();
      yield* h.adapter.sendTurn({ threadId, input: "Plan it", interactionMode: "plan" });
      const plan = yield* h.take("turn.proposed.completed");
      expect(plan.payload.planMarkdown).toBe("Hello from Devin.");
      yield* h.take("turn.completed");
      yield* h.adapter.sendTurn({ threadId, input: "Implement", interactionMode: "default" });
      yield* h.take("turn.completed");
      expect(yield* h.readRequests).toEqual(
        expect.arrayContaining([
          {
            method: "session/set_config_option",
            params: { sessionId: "devin-native-session", configId: "mode", value: "plan" },
          },
          {
            method: "session/set_config_option",
            params: { sessionId: "devin-native-session", configId: "mode", value: "accept-edits" },
          },
        ]),
      );
    }),
  );

  it.effect("waits for approval and returns the native permission option ID", () =>
    Effect.gen(function* () {
      const h = yield* makeHarness({ T3_DEVIN_REQUEST_PERMISSION: "1" });
      yield* h.start();
      const turn = yield* h.adapter
        .sendTurn({ threadId, input: "Run tests" })
        .pipe(Effect.forkChild);
      const opened = yield* h.take("request.opened");
      expect(turn.pollUnsafe()).toBeUndefined();
      yield* h.adapter.respondToRequest(
        threadId,
        ApprovalRequestId.make(opened.requestId!),
        "acceptForSession",
      );
      yield* Fiber.join(turn);
      yield* h.take("turn.completed");
      expect(yield* h.readRequests).toContainEqual({
        result: { outcome: { outcome: "selected", optionId: "approve-session" } },
      });
    }),
  );

  it.effect("uses native full-access mode without leaving approval requests stuck", () =>
    Effect.gen(function* () {
      const h = yield* makeHarness({ T3_DEVIN_REQUEST_PERMISSION: "1" });
      yield* h.adapter.startSession({ threadId, cwd: h.cwd, runtimeMode: "full-access" });
      yield* h.adapter.sendTurn({ threadId, input: "Run tests" });
      yield* h.take("turn.completed");
      expect(h.seen.some((event) => event.type === "request.opened")).toBe(false);
      expect(yield* h.readRequests).toContainEqual({
        result: { outcome: { outcome: "selected", optionId: "approve-session" } },
      });
    }),
  );

  it.effect("round-trips structured user input and keeps invalid answers pending", () =>
    Effect.gen(function* () {
      const h = yield* makeHarness({ T3_DEVIN_REQUEST_INPUT: "1" });
      yield* h.start();
      const turn = yield* h.adapter.sendTurn({ threadId, input: "Ask me" }).pipe(Effect.forkChild);
      const requested = yield* h.take("user-input.requested");
      const requestId = ApprovalRequestId.make(requested.requestId!);
      expect(requested.payload.questions[0]?.id).toBe("scope");
      const invalid = yield* h.adapter
        .respondToUserInput(threadId, requestId, { scope: "Unknown" })
        .pipe(Effect.flip);
      expect(invalid._tag).toBe("ProviderAdapterValidationError");
      expect(turn.pollUnsafe()).toBeUndefined();
      yield* h.adapter.respondToUserInput(threadId, requestId, { scope: "Workspace" });
      yield* Fiber.join(turn);
      yield* h.take("turn.completed");
      expect(yield* h.readRequests).toContainEqual({
        result: { action: { action: "accept", content: { scope: "Workspace" } } },
      });
    }),
  );

  it.effect("cancels a running prompt and accepts a subsequent turn", () =>
    Effect.gen(function* () {
      const h = yield* makeHarness({ T3_DEVIN_HANG_FIRST: "1" });
      yield* h.start();
      const turn = yield* h.adapter.sendTurn({ threadId, input: "Wait" }).pipe(Effect.forkChild);
      yield* h.take("item.completed");
      yield* h.adapter.interruptTurn(threadId);
      yield* Fiber.join(turn);
      expect((yield* h.take("turn.completed")).payload.state).toBe("cancelled");
      yield* h.adapter.sendTurn({ threadId, input: "Continue" });
      expect((yield* h.take("turn.completed")).payload.state).toBe("completed");
    }),
  );

  for (const request of [
    {
      name: "approval",
      environment: { T3_DEVIN_REQUEST_PERMISSION: "1" },
      event: "request.opened",
    },
    {
      name: "question",
      environment: { T3_DEVIN_REQUEST_INPUT: "1" },
      event: "user-input.requested",
    },
  ] as const) {
    it.effect(`cancels pending ${request.name} turns even when the agent reports end_turn`, () =>
      Effect.gen(function* () {
        const h = yield* makeHarness(request.environment);
        yield* h.start();
        const turn = yield* h.adapter
          .sendTurn({ threadId, input: "Ask first" })
          .pipe(Effect.forkChild);
        yield* h.take(request.event);
        yield* h.adapter.interruptTurn(threadId);
        yield* Fiber.join(turn);
        expect((yield* h.take("turn.completed")).payload.state).toBe("cancelled");
        expect((yield* h.adapter.listSessions())[0]).toMatchObject({
          status: "ready",
          activeTurnId: undefined,
        });
      }),
    );
  }

  it.effect("steers by cancelling the native prompt without settling the replacement early", () =>
    Effect.gen(function* () {
      const h = yield* makeHarness({ T3_DEVIN_HANG_FIRST: "1" });
      yield* h.start();
      const first = yield* h.adapter.sendTurn({ threadId, input: "Wait" }).pipe(Effect.forkChild);
      yield* h.take("item.completed");
      const replacement = yield* h.adapter.sendTurn({ threadId, input: "Do this instead" });
      const original = yield* Fiber.join(first);
      yield* h.take("turn.completed");
      expect(original.turnId).toBe(replacement.turnId);
      expect(h.seen.filter((event) => event.type === "turn.started")).toHaveLength(1);
      expect(h.seen.filter((event) => event.type === "turn.completed")).toHaveLength(1);
    }),
  );

  it.effect("settles failed prompts without leaving a running session", () =>
    Effect.gen(function* () {
      const h = yield* makeHarness({ T3_DEVIN_FAIL_PROMPT: "1" });
      yield* h.start();
      const error = yield* h.adapter.sendTurn({ threadId, input: "Fail" }).pipe(Effect.flip);
      expect(error.message).toContain("Prompt failed");
      expect((yield* h.take("turn.completed")).payload.state).toBe("failed");
      expect((yield* h.adapter.listSessions())[0]).toMatchObject({
        status: "error",
        activeTurnId: undefined,
      });
    }),
  );

  it.effect("rejects unsupported supervision, invalid resume data and cross-instance models", () =>
    Effect.gen(function* () {
      const h = yield* makeHarness();
      const supervised = yield* h.adapter
        .startSession({ threadId, cwd: h.cwd, runtimeMode: "approval-required" })
        .pipe(Effect.flip);
      expect(supervised.message).toContain("does not support Supervised");
      const resume = yield* h.adapter
        .startSession({
          threadId,
          cwd: h.cwd,
          runtimeMode: "auto-accept-edits",
          resumeCursor: { sessionId: "invalid" },
        })
        .pipe(Effect.flip);
      expect(resume._tag).toBe("ProviderAdapterValidationError");
      yield* h.start();
      const foreign = yield* h.adapter
        .sendTurn({
          threadId,
          input: "Hello",
          modelSelection: { instanceId: ProviderInstanceId.make("other"), model: "other-model" },
        })
        .pipe(Effect.flip);
      expect(foreign._tag).toBe("ProviderAdapterValidationError");
      expect(h.adapter.capabilities.supportsConversationRollback).toBe(false);
    }),
  );

  it.effect("keeps provider instances and their environments independent", () =>
    Effect.gen(function* () {
      const cli = yield* makeMockDevin();
      const environment = yield* HostProcessEnvironment;
      const first = yield* makeDevinAdapter(
        decodeSettings({ enabled: true, binaryPath: cli.binaryPath }),
        { instanceId, environment: { ...environment, T3_DEVIN_INSTANCE_MARKER: "first" } },
      );
      const secondId = ProviderInstanceId.make("devin-second");
      const second = yield* makeDevinAdapter(
        decodeSettings({ enabled: true, binaryPath: cli.binaryPath }),
        {
          instanceId: secondId,
          environment: { ...environment, T3_DEVIN_INSTANCE_MARKER: "second" },
        },
      );
      yield* first.startSession({ threadId, cwd: cli.cwd, runtimeMode: "auto-accept-edits" });
      const other = yield* second.startSession({
        threadId,
        cwd: cli.cwd,
        runtimeMode: "auto-accept-edits",
      });
      yield* first.stopAll();
      expect(yield* first.hasSession(threadId)).toBe(false);
      expect(yield* second.hasSession(threadId)).toBe(true);
      expect(other.providerInstanceId).toBe(secondId);
      expect((yield* cli.readRequests).filter((request) => request.method === "cli")).toEqual([
        { method: "cli", params: { args: ["acp"], marker: "first" } },
        { method: "cli", params: { args: ["acp"], marker: "second" } },
      ]);
    }),
  );
});
