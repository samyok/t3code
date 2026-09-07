import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { ProviderDriverKind, ProviderInstanceId, ThreadId } from "@t3tools/contracts";
import { HostProcessWorkingDirectory } from "@t3tools/shared/hostProcess";
import { SpawnExecutableResolution } from "@t3tools/shared/shell";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as AcpSchema from "effect-acp/schema";

import * as BackgroundPolicy from "../../background/BackgroundPolicy.ts";
import { ServerConfig } from "../../config.ts";
import { ServerSettingsService } from "../../serverSettings.ts";
import { makeMockDevin } from "../../testUtils/mockDevin.ts";
import { BUILT_IN_DRIVERS } from "../builtInDrivers.ts";
import { NoOpProviderEventLoggers, ProviderEventLoggers } from "../Layers/ProviderEventLoggers.ts";
import { DevinDriver } from "./DevinDriver.ts";

const encodeCommands = Schema.encodeSync(
  Schema.fromJsonString(Schema.Array(AcpSchema.AvailableCommand)),
);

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

it.effect("discovers workspace slash commands before a turn without opening ACP sessions", () =>
  Effect.gen(function* () {
    const cli = yield* makeMockDevin();
    const instance = yield* DevinDriver.create({
      instanceId: ProviderInstanceId.make("devin-commands"),
      displayName: undefined,
      enabled: true,
      environment: [],
      config: { ...DevinDriver.defaultConfig(), binaryPath: cli.binaryPath },
    });
    yield* instance.snapshot.refresh;
    expect(instance.snapshotForCwd).toBeDefined();
    const scoped = yield* instance.snapshotForCwd!(cli.cwd);
    expect(scoped.slashCommands.map((command) => command.name)).toContain("workspace-review");
    yield* instance.snapshotForCwd!(cli.cwd);
    const requests = yield* cli.readRequests;
    const fileSystem = yield* FileSystem.FileSystem;
    const cwd = yield* fileSystem.realPath(cli.cwd);
    expect(requests.filter((request) => request.method === "skills/cwd")).toEqual([
      { method: "skills/cwd", params: { cwd } },
    ]);
    expect(requests.some((request) => request.method === "session/new")).toBe(false);
  }).pipe(Effect.scoped, Effect.provide(layer)),
);

it.effect("publishes native startup and live command updates to workspace snapshots", () =>
  Effect.gen(function* () {
    const commands = [
      { name: "repo-review", description: "Review this repository", input: { hint: "path" } },
    ];
    const updated = [
      { name: "btw", description: "Ask a side question", input: { hint: "question" } },
    ];
    const cli = yield* makeMockDevin({
      T3_DEVIN_COMMANDS: encodeCommands(commands),
      T3_DEVIN_UPDATED_COMMANDS: encodeCommands(updated),
    });
    const instance = yield* DevinDriver.create({
      instanceId: ProviderInstanceId.make("devin-commands"),
      displayName: undefined,
      enabled: true,
      environment: [],
      config: { ...DevinDriver.defaultConfig(), binaryPath: cli.binaryPath },
    });
    yield* instance.snapshot.refresh;
    const threadId = ThreadId.make("native-command-thread");
    yield* instance.adapter.startSession({
      threadId,
      cwd: cli.cwd,
      runtimeMode: "auto-accept-edits",
    });
    expect(
      (yield* instance.snapshot.getSnapshot).workspaceSnapshots?.find(
        (workspace) => workspace.cwd === cli.cwd,
      )?.slashCommands,
    ).toEqual(commands);
    const updates = yield* Stream.toPull(
      instance.snapshot.streamChanges.pipe(
        Stream.filter(
          (snapshot) =>
            snapshot.workspaceSnapshots?.some((workspace) =>
              workspace.slashCommands.some((command) => command.name === "btw"),
            ) ?? false,
        ),
      ),
    );
    yield* instance.adapter.sendTurn({ threadId, input: "Update commands" });
    const [published] = yield* updates;
    expect(
      published?.workspaceSnapshots?.find((workspace) => workspace.cwd === cli.cwd)?.slashCommands,
    ).toEqual(updated);
    expect(
      (yield* instance.snapshot.refresh).workspaceSnapshots?.find(
        (workspace) => workspace.cwd === cli.cwd,
      )?.slashCommands,
    ).toEqual(updated);
  }).pipe(Effect.scoped, Effect.provide(layer)),
);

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
