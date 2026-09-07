import { HostProcessPlatform } from "@t3tools/shared/hostProcess";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";

import { writeFakeCli } from "./fakeCli.ts";

const encodeString = Schema.encodeSync(Schema.fromJsonString(Schema.String));
const decodeRequests = Schema.decodeEffect(
  Schema.Array(
    Schema.fromJsonString(
      Schema.Struct({
        method: Schema.optional(Schema.String),
        params: Schema.optional(Schema.Unknown),
        result: Schema.optional(Schema.Unknown),
      }),
    ),
  ),
);

export const makeMockDevin = Effect.fn("makeMockDevin")(function* (
  environment: Readonly<Record<string, string>> = {},
  name = "devin",
) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const platform = yield* HostProcessPlatform;
  const directory = yield* fs.makeTempDirectoryScoped({ prefix: "t3-devin-test-" });
  const requestLog = path.join(directory, "requests.ndjson");
  const source = `
import * as fs from "node:fs";
import * as readline from "node:readline";
const log = (message) => fs.appendFileSync(${encodeString(requestLog)}, JSON.stringify(message) + "\\n");
const args = process.argv.slice(2);
log({ method: "cli", params: { args, marker: process.env.T3_DEVIN_INSTANCE_MARKER } });
if (args[0] === "--version") {
  console.log(process.env.T3_DEVIN_VERSION_OUTPUT ?? "devin 2026.9.1 (test)");
  process.exit(Number(process.env.T3_DEVIN_VERSION_EXIT ?? "0"));
}
if (args[0] === "auth" && args[1] === "status") {
  console.log(process.env.T3_DEVIN_AUTH_OUTPUT ?? "Logged in (via Devin).");
  process.exit(0);
}
if (args[0] === "models") {
  console.log(process.env.T3_DEVIN_MODELS_OUTPUT ?? JSON.stringify({
    families: [{ family_label: "Test model", variants: [
      { model_uid: "test-model", label: "Test model" },
      { model_uid: "other-model", label: "Other model" }
    ] }]
  }));
  process.exit(Number(process.env.T3_DEVIN_MODELS_EXIT ?? "0"));
}
if (args[0] === "skills" && args[1] === "list") {
  log({ method: "skills/cwd", params: { cwd: process.cwd() } });
  console.log(process.env.T3_DEVIN_SKILLS_OUTPUT ?? JSON.stringify([
    { name: "workspace-review", description: "Review this workspace", triggers: ["user"], errors: [] }
  ]));
  process.exit(Number(process.env.T3_DEVIN_SKILLS_EXIT ?? "0"));
}
if (args[0] !== "acp") process.exit(1);
const send = (message) => process.stdout.write(JSON.stringify({ jsonrpc: "2.0", ...message }) + "\\n");
const reply = (id, result) => send({ id, result });
const fail = (id, message) => send({ id, error: { code: -32602, message } });
let sessionId = "devin-native-session";
let currentModel = "test-model";
let currentMode = "accept-edits";
let activePrompt;
let promptCount = 0;
let pending;
const modes = ["accept-edits", "smart", "ask", "plan", "bypass"];
const configOptions = () => [
  { id: "mode", name: "Session Mode", category: "mode", type: "select", currentValue: currentMode,
    options: modes.map(value => ({ value, name: value })) },
  { id: "model", name: "Model", category: "model", type: "select", currentValue: currentModel,
    options: process.env.T3_DEVIN_EMPTY_MODELS === "1" ? [] : [
      { value: "test-model", name: "Test model" }, { value: "other-model", name: "Other model" }
    ] }
];
const update = (value) => send({ method: "session/update", params: { sessionId, update: value } });
const finishPrompt = (stopReason = "end_turn") => {
  if (activePrompt === undefined) return;
  const id = activePrompt;
  activePrompt = undefined;
  update({ sessionUpdate: "agent_message_chunk", content: { type: "text",
    text: stopReason === "cancelled" ? "Cancelled." : (process.env.T3_DEVIN_RESPONSE ?? "Hello from Devin.") } });
  reply(id, { stopReason });
};
const lines = readline.createInterface({ input: process.stdin });
lines.on("line", line => {
  const message = JSON.parse(line);
  log(message);
  const { id, method, params } = message;
  if (method === "initialize") {
    reply(id, { protocolVersion: 1, agentCapabilities: {
      loadSession: true, promptCapabilities: { image: true }, mcpCapabilities: { http: false }
    }, authMethods: [{ id: "devin-browser", name: "Log in with browser" }] });
  } else if (method === "authenticate") {
    fail(id, "Interactive authentication must not be invoked");
  } else if (method === "session/new" || method === "session/load") {
    if (params.sessionId) sessionId = params.sessionId;
    if (method === "session/load" && process.env.T3_DEVIN_LOADED_MODEL) currentModel = process.env.T3_DEVIN_LOADED_MODEL;
    if (method === "session/load") update({ sessionUpdate: "agent_message_chunk", content: { type: "text", text: "Old replay" } });
    update({ sessionUpdate: "available_commands_update", availableCommands: JSON.parse(process.env.T3_DEVIN_COMMANDS ?? '[{"name":"compact","description":"Compact context"}]') });
    reply(id, { ...(method === "session/new" ? { sessionId } : {}),
      modes: { currentModeId: currentMode, availableModes: modes.map(value => ({ id: value, name: value })) }, configOptions: configOptions() });
  } else if (method === "session/set_config_option") {
    if (process.env.T3_DEVIN_FAIL_MODEL === "1" && params.configId === "model") return fail(id, "Model unavailable");
    if (params.configId === "model") currentModel = params.value;
    if (params.configId === "mode") currentMode = params.value;
    reply(id, { configOptions: configOptions() });
  } else if (method === "session/prompt") {
    if (process.env.T3_DEVIN_FAIL_PROMPT === "1") return fail(id, "Prompt failed");
    activePrompt = id;
    promptCount += 1;
    if (process.env.T3_DEVIN_UPDATED_COMMANDS) update({ sessionUpdate: "available_commands_update", availableCommands: JSON.parse(process.env.T3_DEVIN_UPDATED_COMMANDS) });
    update({ sessionUpdate: "agent_thought_chunk", content: { type: "text", text: "Thinking" } });
    update({ sessionUpdate: "plan", entries: [{ content: "Implement feature", priority: "medium", status: "in_progress" }] });
    update({ sessionUpdate: "tool_call", toolCallId: "tool-1", title: "Read project", kind: "read", status: "completed" });
    if (process.env.T3_DEVIN_REQUEST_PERMISSION === "1") {
      pending = "permission";
      send({ id: pending, method: "session/request_permission", params: { sessionId,
        toolCall: { toolCallId: "tool-approval", title: "Run tests", kind: "execute", status: "pending" },
        options: [
          { optionId: "approve-run", name: "Allow once", kind: "allow_once" },
          { optionId: "approve-session", name: "Allow for session", kind: "allow_always" },
          { optionId: "deny-run", name: "Reject", kind: "reject_once" }
        ] } });
    } else if (process.env.T3_DEVIN_REQUEST_INPUT === "1") {
      pending = "input";
      send({ id: pending, method: "session/elicitation", params: { sessionId, mode: "form", message: "Choose a scope",
        requestedSchema: { type: "object", required: ["scope"], properties: {
          scope: { type: "string", title: "Scope", enum: ["Workspace", "Repository"] }
        } } } });
    } else if (process.env.T3_DEVIN_HANG !== "1" && !(process.env.T3_DEVIN_HANG_FIRST === "1" && promptCount === 1)) finishPrompt();
  } else if (method === "session/cancel") {
    pending = undefined;
    finishPrompt("cancelled");
  } else if (id === pending && message.result) {
    pending = undefined;
    finishPrompt();
  } else if (method) fail(id, "Unsupported method: " + method);
});
`;
  const binaryPath = writeFakeCli({
    directory,
    name,
    source,
    env: environment,
    platform,
  });
  return {
    binaryPath,
    cwd: directory,
    readRequests: fs
      .readFileString(requestLog)
      .pipe(Effect.flatMap((text) => decodeRequests(text.trim().split("\n").filter(Boolean)))),
  };
});
