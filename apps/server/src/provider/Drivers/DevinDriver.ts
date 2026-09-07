import { DevinSettings, ProviderDriverKind } from "@t3tools/contracts";
import * as Crypto from "effect/Crypto";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import { ChildProcessSpawner } from "effect/unstable/process";

import * as BackgroundPolicy from "../../background/BackgroundPolicy.ts";
import { ServerConfig } from "../../config.ts";
import { ServerSettingsService } from "../../serverSettings.ts";
import { makeDevinTextGeneration } from "../../textGeneration/DevinTextGeneration.ts";
import { ProviderDriverError } from "../Errors.ts";
import { resolveDevinBinaryPath } from "../acp/DevinAcpSupport.ts";
import { makeDevinAdapter } from "../Layers/DevinAdapter.ts";
import {
  buildInitialDevinProviderSnapshot,
  checkDevinProviderStatus,
  makeDevinCommandCatalog,
} from "../Layers/DevinProvider.ts";
import { ProviderEventLoggers } from "../Layers/ProviderEventLoggers.ts";
import { makeManagedServerProvider } from "../makeManagedServerProvider.ts";
import {
  defaultProviderContinuationIdentity,
  type ProviderDriver,
  type ProviderInstance,
} from "../ProviderDriver.ts";
import { mergeProviderInstanceEnvironment } from "../ProviderInstanceEnvironment.ts";
import {
  makeCachedProviderMaintenanceResolution,
  makeManualOnlyProviderMaintenanceCapabilities,
  makeProviderMaintenanceCapabilities,
  resolveProviderMaintenanceCapabilitiesEffect,
  type ProviderMaintenanceCapabilitiesResolver,
} from "../providerMaintenance.ts";
import {
  haveProviderSnapshotSettingsChanged,
  makeProviderSnapshotSettingsSource,
  type ProviderSnapshotSettings,
} from "../providerUpdateSettings.ts";
import { withInstanceIdentity } from "./instanceIdentity.ts";

const DRIVER = ProviderDriverKind.make("devin");
const decodeSettings = Schema.decodeSync(DevinSettings);
const UPDATE: ProviderMaintenanceCapabilitiesResolver = {
  resolve: (context) =>
    Effect.succeed(
      context
        ? makeProviderMaintenanceCapabilities({
            provider: DRIVER,
            packageName: null,
            updateExecutable: context.resolvedCommandPath,
            updateArgs: ["update"],
            updateLockKey: "devin",
            platform: context.platform,
          })
        : makeManualOnlyProviderMaintenanceCapabilities({ provider: DRIVER, packageName: null }),
    ),
};

export type DevinDriverEnv =
  | BackgroundPolicy.BackgroundPolicy
  | ChildProcessSpawner.ChildProcessSpawner
  | Crypto.Crypto
  | FileSystem.FileSystem
  | Path.Path
  | ProviderEventLoggers
  | ServerConfig
  | ServerSettingsService;

export const DevinDriver: ProviderDriver<DevinSettings, DevinDriverEnv> = {
  driverKind: DRIVER,
  metadata: { displayName: "Devin", supportsMultipleInstances: true },
  configSchema: DevinSettings,
  defaultConfig: () => decodeSettings({}),
  create: ({ instanceId, displayName, accentColor, environment, enabled, config }) =>
    Effect.gen(function* () {
      const crypto = yield* Crypto.Crypto;
      const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const serverSettings = yield* ServerSettingsService;
      const loggers = yield* ProviderEventLoggers;
      const processEnv = mergeProviderInstanceEnvironment(environment);
      const settings = { ...config, enabled };
      const continuationIdentity = defaultProviderContinuationIdentity({
        driverKind: DRIVER,
        instanceId,
      });
      const stampIdentity = withInstanceIdentity({
        instanceId,
        driverKind: DRIVER,
        displayName,
        accentColor,
        continuationGroupKey: continuationIdentity.continuationKey,
      });
      const resolveMaintenance = yield* makeCachedProviderMaintenanceResolution(
        resolveDevinBinaryPath(settings.binaryPath, processEnv).pipe(
          Effect.flatMap((binaryPath) =>
            resolveProviderMaintenanceCapabilitiesEffect(UPDATE, {
              binaryPath,
              env: processEnv,
            }),
          ),
          Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner),
          Effect.provideService(FileSystem.FileSystem, fs),
          Effect.provideService(Path.Path, path),
        ),
      );
      const commands = yield* makeDevinCommandCatalog({
        settings,
        instanceId,
        environment: processEnv,
      });
      const textGeneration = yield* makeDevinTextGeneration(settings, processEnv);
      const snapshotSettings = makeProviderSnapshotSettingsSource(settings, serverSettings);
      const snapshot = yield* makeManagedServerProvider<ProviderSnapshotSettings<DevinSettings>>({
        resolveMaintenance,
        getSettings: snapshotSettings.getSettings,
        streamSettings: snapshotSettings.streamSettings,
        haveSettingsChanged: haveProviderSnapshotSettingsChanged,
        initialSnapshot: (value) =>
          buildInitialDevinProviderSnapshot(value.provider).pipe(Effect.map(stampIdentity)),
        checkProvider: checkDevinProviderStatus(settings, processEnv).pipe(
          Effect.tap((provider) =>
            !provider.enabled || !provider.installed || provider.auth.status === "unauthenticated"
              ? commands.clear
              : Effect.void,
          ),
          Effect.map(stampIdentity),
          Effect.provideService(Crypto.Crypto, crypto),
          Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner),
        ),
        enrichSnapshot: ({ getSnapshot, publishSnapshot }) =>
          Stream.runForEach(commands.changes, () =>
            getSnapshot.pipe(
              Effect.flatMap(commands.withSnapshot),
              Effect.flatMap(publishSnapshot),
            ),
          ),
      }).pipe(
        Effect.mapError(
          (cause) =>
            new ProviderDriverError({
              driver: DRIVER,
              instanceId,
              detail: "Failed to build the Devin provider snapshot.",
              cause,
            }),
        ),
      );
      const getSnapshot = snapshot.getSnapshot.pipe(Effect.flatMap(commands.withSnapshot));
      const adapter = yield* makeDevinAdapter(settings, {
        instanceId,
        environment: processEnv,
        onAvailableCommands: (available, cwd) =>
          getSnapshot.pipe(
            Effect.flatMap((provider) =>
              provider.enabled && provider.auth.status !== "unauthenticated"
                ? commands.onAvailableCommands(available, cwd)
                : Effect.void,
            ),
          ),
        ...(loggers.native ? { nativeEventLogger: loggers.native } : {}),
      });
      return {
        instanceId,
        driverKind: DRIVER,
        continuationIdentity,
        displayName,
        accentColor,
        enabled,
        snapshot: {
          ...snapshot,
          getSnapshot,
          refresh: snapshot.refresh.pipe(Effect.flatMap(commands.withSnapshot)),
        },
        snapshotForCwd: (cwd) =>
          getSnapshot.pipe(
            Effect.flatMap((provider) => commands.snapshotForCwd(path.resolve(cwd), provider)),
          ),
        adapter,
        textGeneration,
      } satisfies ProviderInstance;
    }),
};
