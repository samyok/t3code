/**
 * Optional integration check against a real `devin acp` install.
 * Enable with: T3_DEVIN_ACP_PROBE=1 bun run test DevinAcpCliProbe
 *
 * The probe assumes the user has previously run `devin auth login`
 * (the runtime never sends ACP `authenticate` — it relies on stored
 * credentials). Without credentials, session startup will surface the
 * agent's error.
 */
import * as NodeServices from "@effect/platform-node/NodeServices";
import { it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import { ChildProcessSpawner } from "effect/unstable/process";
import { describe, expect } from "vite-plus/test";

import { findDevinModelConfigOption, makeDevinAcpRuntime } from "./DevinAcpSupport.ts";

const makeProbeRuntime = Effect.gen(function* () {
  const childProcessSpawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  return yield* makeDevinAcpRuntime({
    devinSettings: { binaryPath: "devin" },
    environment: process.env,
    childProcessSpawner,
    cwd: process.cwd(),
    clientInfo: { name: "t3-devin-probe", version: "0.0.0" },
  });
});

describe.runIf(process.env.T3_DEVIN_ACP_PROBE === "1")("Devin ACP CLI probe", () => {
  it.effect("initializes against real devin acp without an authenticate round trip", () =>
    Effect.gen(function* () {
      const runtime = yield* makeProbeRuntime;
      const started = yield* runtime.start();
      expect(started.initializeResult).toBeDefined();
      expect(typeof started.sessionId).toBe("string");
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  );

  it.effect("session/new advertises a model config option with at least one model", () =>
    Effect.gen(function* () {
      const runtime = yield* makeProbeRuntime;
      const started = yield* runtime.start();

      // Devin advertises models through a `category: "model"` config
      // option, not the typed `SessionModelState` field. If this assertion
      // fails the upstream surface has changed shape.
      expect(started.modelConfigId).toBe("model");
      const modelOption = findDevinModelConfigOption(yield* runtime.getConfigOptions);
      expect(modelOption).toBeDefined();
      expect(modelOption?.type).toBe("select");
      if (modelOption?.type === "select") {
        expect(modelOption.options.length).toBeGreaterThan(0);
        expect(modelOption.currentValue.trim().length).toBeGreaterThan(0);
      }
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  );
});
