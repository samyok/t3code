import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts";
import { HostProcessWorkingDirectory } from "@t3tools/shared/hostProcess";
import { SpawnExecutableResolution } from "@t3tools/shared/shell";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as BackgroundPolicy from "../../background/BackgroundPolicy.ts";
import { ServerConfig } from "../../config.ts";
import { ServerSettingsService } from "../../serverSettings.ts";
import { makeMockDevin } from "../../testUtils/mockDevin.ts";
import { BUILT_IN_DRIVERS } from "../builtInDrivers.ts";
import { NoOpProviderEventLoggers, ProviderEventLoggers } from "../Layers/ProviderEventLoggers.ts";
import { DevinDriver } from "./DevinDriver.ts";

const layer = ServerConfig.layerTest(HostProcessWorkingDirectory.defaultValue(), {
  prefix: "t3-devin-driver-",
}).pipe(
  Layer.provideMerge(NodeServices.layer),
  Layer.provideMerge(ServerSettingsService.layerTest()),
  Layer.provideMerge(
    Layer.mock(BackgroundPolicy.BackgroundPolicy)({
      shouldRunScopeWork: () => Effect.succeed(false),
    }),
  ),
  Layer.provideMerge(Layer.succeed(ProviderEventLoggers, NoOpProviderEventLoggers)),
);

it("registers Devin as an opt-in first-party driver", () => {
  expect(BUILT_IN_DRIVERS).toContain(DevinDriver);
  expect(DevinDriver.defaultConfig()).toMatchObject({
    enabled: false,
    binaryPath: "devin",
    customModels: [],
  });
});

it.effect("targets the detected insiders executable for updates", () =>
  Effect.gen(function* () {
    const cli = yield* makeMockDevin({}, "devin-insiders");
    const instance = yield* DevinDriver.create({
      instanceId: ProviderInstanceId.make("devin-insiders"),
      displayName: "Insiders",
      enabled: false,
      environment: [],
      config: DevinDriver.defaultConfig(),
    });
    const maintenance = yield* instance.snapshot
      .resolveMaintenance()
      .pipe(
        Effect.provideService(SpawnExecutableResolution, (command) =>
          command === "devin" ? undefined : command === "devin-insiders" ? cli.binaryPath : command,
        ),
      );
    expect(maintenance.update).toMatchObject({ executable: cli.binaryPath, args: ["update"] });
  }).pipe(Effect.scoped, Effect.provide(layer)),
);

it.effect("owns separate instance identities and exposes disabled snapshots without a CLI", () =>
  Effect.gen(function* () {
    const instances = yield* Effect.forEach(["devin-one", "devin-two"], (id) =>
      DevinDriver.create({
        instanceId: ProviderInstanceId.make(id),
        displayName: id,
        enabled: false,
        environment: [],
        config: { ...DevinDriver.defaultConfig(), binaryPath: "/not-installed/devin" },
      }),
    );
    for (const instance of instances) {
      const snapshot = yield* instance.snapshot.refresh;
      expect(snapshot.driver).toBe(ProviderDriverKind.make("devin"));
      expect(snapshot.instanceId).toBe(instance.instanceId);
      expect(snapshot.displayName).toBe(instance.displayName);
      expect(snapshot.status).toBe("disabled");
      expect((yield* instance.snapshot.resolveMaintenance()).update).toBeNull();
    }
    expect(instances[0]?.continuationIdentity).not.toEqual(instances[1]?.continuationIdentity);
  }).pipe(Effect.scoped, Effect.provide(layer)),
);
