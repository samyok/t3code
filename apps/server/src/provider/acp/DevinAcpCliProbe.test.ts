import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import {
  DevinSettings,
  ProviderInstanceId,
  ThreadId,
  type ProviderRuntimeEvent,
} from "@t3tools/contracts";
import { HostProcessEnvironment, HostProcessWorkingDirectory } from "@t3tools/shared/hostProcess";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";

import { ServerConfig } from "../../config.ts";
import { makeDevinAdapter } from "../Layers/DevinAdapter.ts";

const decodeSettings = Schema.decodeSync(DevinSettings);
const enabled = HostProcessEnvironment.defaultValue().T3_DEVIN_ACP_PROBE === "1";
const layer = ServerConfig.layerTest(HostProcessWorkingDirectory.defaultValue(), {
  prefix: "t3-devin-live-probe-",
}).pipe(Layer.provideMerge(NodeServices.layer));

describe.runIf(enabled)("Live Devin ACP", () => {
  it.effect("streams a real turn and resumes the saved native session", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const cwd = yield* fs.makeTempDirectoryScoped({ prefix: "t3-devin-workspace-" });
      const environment = yield* HostProcessEnvironment;
      const instanceId = ProviderInstanceId.make("devin-probe");
      const threadId = ThreadId.make("devin-probe-thread");
      const adapter = yield* makeDevinAdapter(
        decodeSettings({ enabled: true, binaryPath: environment.T3_DEVIN_BINARY_PATH ?? "devin" }),
        { instanceId },
      );
      const completions = yield* Queue.unbounded<ProviderRuntimeEvent>();
      let output = "";
      yield* Stream.runForEach(adapter.streamEvents, (event) => {
        if (event.type === "content.delta" && event.payload.streamKind === "assistant_text")
          output += event.payload.delta;
        return event.type === "turn.completed" ? Queue.offer(completions, event) : Effect.void;
      }).pipe(Effect.forkScoped);
      const start = {
        threadId,
        cwd,
        runtimeMode: "auto-accept-edits" as const,
        modelSelection: { instanceId, model: "swe-1-6-fast" },
      };
      yield* adapter.startSession(start);
      const first = yield* adapter.sendTurn({
        threadId,
        input: "Reply exactly DEVIN_T3_OK. Do not use any tools.",
      });
      const completed = yield* Queue.take(completions);
      expect(completed).toMatchObject({ type: "turn.completed", payload: { state: "completed" } });
      expect(output).toContain("DEVIN_T3_OK");
      yield* adapter.stopSession(threadId);
      const resumed = yield* adapter.startSession({ ...start, resumeCursor: first.resumeCursor });
      expect(resumed.resumeCursor).toEqual(first.resumeCursor);
      yield* adapter.stopAll();
    }).pipe(Effect.scoped, Effect.provide(layer)),
  );
});
