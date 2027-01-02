// @ts-nocheck
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import { CommandId, MessageId, ProjectId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import { checkpointWorkspace } from "@t3tools/provider-testing/replayWorkspace";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import { OpenCode2OrchestratorReplayHarness } from "../src/orchestration-v2/Adapters/OpenCode2Adapter.testkit.ts";
import { provideDeterministicTestRuntime } from "../testkit/DeterministicRuntime.ts";
import { runOrchestratorV2ProviderReplayScenario } from "../testkit/ProviderReplayHarness.ts";

const P = "ses_parent000000000000000000";
const C = "ses_child0000000000000000000";
const N = "ses_nested000000000000000000";
const M = "ses_deeper000000000000000000";

const model = { id: "big-pickle", providerID: "opencode", variant: "default" };
const bigPickle = {
  id: "big-pickle",
  modelID: "big-pickle",
  providerID: "opencode",
  family: "big-pickle",
  name: "Big Pickle",
  compatibility: { reasoningField: "reasoning_content" },
  package: "@opencode/ai/providers/openai-compatible",
  settings: { apiKey: "public", baseURL: "https://opencode.ai/zen/v1", provider: "opencode" },
  capabilities: { tools: true, input: ["text"], output: ["text"] },
  variants: [],
  time: { released: 1760659200000 },
  cost: [{ input: 0, output: 0, cache: { read: 0, write: 0 } }],
  status: "active",
  enabled: true,
  limit: { context: 200000, input: 160000, output: 32000 },
};

const out = (type, input) => ({
  type: "expect_outbound",
  frame: input === undefined ? { type } : { type, input },
});
const reply = (operation, data) => ({
  type: "emit_inbound",
  frame: { type: "sdk.response", operation, data },
});
let seq = 0;
const ev = (type, data, version = 1) => ({
  type: "emit_inbound",
  frame: {
    type: "sdk.event",
    event: {
      id: `evt_${++seq}`,
      created: 1,
      type,
      data,
      ...(type.startsWith("shell.")
        ? { location: { directory: "<work>" } }
        : { durable: { aggregateID: data.sessionID ?? P, seq, version } }),
    },
  },
});
const gate = (label, [first, ...rest]) => [{ ...first, label }, ...rest];
const start = (s) => ev("session.execution.started", { sessionID: s });
const ok = (s) => ev("session.execution.succeeded", { sessionID: s });
const say = (s, text) =>
  ev("session.text.ended", { sessionID: s, assistantMessageID: `msg_${text}`, ordinal: 0, text });
const instructions = () => [
  out("session.instructions.entry.put", "<any>"),
  reply("session.instructions.entry.put", null),
];
const prompt = (id) => [
  out("session.prompt", "<any>"),
  reply("session.prompt", {
    data: {
      id,
      sessionID: P,
      time: { created: 1 },
      type: "user",
      payload: { text: "x" },
      delivery: "steer",
    },
  }),
];
const call = (from, to, id, again = false) => {
  const t = { sessionID: from, assistantMessageID: `msg_${id}`, id };
  return [
    ev("session.tool.input.started", { ...t, name: "subagent" }),
    ev("session.tool.called", {
      ...t,
      name: "subagent",
      executed: false,
      input: {
        agent: "general",
        description: id,
        prompt: `do ${id}`,
        ...(again ? { sessionID: to } : {}),
      },
    }),
    ...(again
      ? []
      : [
          ev("session.created", {
            sessionID: to,
            slug: "s",
            version: "2.6.7",
            projectID: "global",
            parentID: from,
            location: { directory: "<work>" },
            subpath: "",
            title: id,
            agent: "general",
            model,
          }),
          ...instructions(),
        ]),
    ev("session.tool.progress", { ...t, metadata: { sessionID: to, status: "running" } }),
    ...(again ? [out("session.update", "<any>"), reply("session.update", null)] : []),
    ev(
      "session.tool.success",
      {
        ...t,
        content: [{ type: "text", text: "working" }],
        metadata: { sessionID: to, status: "running" },
        executed: false,
      },
      2,
    ),
  ];
};
const shellOutput = [
  out("shell.output", "<any>"),
  reply("shell.output", {
    location: { directory: "<work>" },
    data: { output: "", cursor: 0, size: 0, truncated: false },
  }),
];
const shell = (s, id) => {
  const t = { sessionID: s, assistantMessageID: `msg_${id}`, id: `call_${id}` };
  return [
    ev("session.tool.input.started", { ...t, name: "shell" }),
    ev("session.tool.called", {
      ...t,
      name: "shell",
      executed: false,
      input: { command: "sleep 90", background: true },
    }),
    ev("shell.created", {
      info: {
        id,
        status: "running",
        command: "sleep 90",
        cwd: "<work>",
        shell: "/bin/bash",
        file: "/x",
        metadata: { sessionID: s },
        time: { started: 1 },
      },
    }),
    ev(
      "session.tool.success",
      {
        ...t,
        content: [{ type: "text", text: "started" }],
        metadata: { shellID: id, status: "running" },
        executed: false,
      },
      2,
    ),
    ...shellOutput,
  ];
};
const shellExit = (id) => [ev("shell.exited", { id, exit: 0, status: "exited" }), ...shellOutput];
const inbox = (to, id, text, metadata) =>
  ev("session.inbox.enqueued", {
    inboxID: id,
    sessionID: to,
    item: {
      type: "synthetic",
      payload: { text, description: "d", metadata },
      delivery: "steer",
    },
  });
const got = (s, id) => ev("session.inbox.delivered", { sessionID: s, inboxID: id });
const shellReport = (s, id) =>
  inbox(s, `msg_r_${id}`, "shell done", { source: "shell", shellID: id, state: "completed" });
// OpenCode marks a report "running" only in its tag; the metadata says completed.
const report = (to, child, id, text, tag = "completed") =>
  inbox(
    to,
    id,
    `<background-result kind="subagent" sessionID="${child}" state="${tag}" description="d">\n${text}${tag === "running" ? "\n\nBackground work still running:\n- shell (sh): sleep 90" : ""}\n</background-result>`,
    { source: "subagent", childID: child, agent: "general", state: "completed" },
  );
const wake = (s, id, ...body) => [start(s), got(s, id), ...body.flat(), ok(s)];

const opening = [
  out("event.subscribe"),
  out("model.list", "<any>"),
  reply("model.list", { location: { directory: "<work>" }, data: [bigPickle] }),
  {
    type: "emit_inbound",
    frame: {
      type: "sdk.event",
      event: { id: "evt_connected", type: "server.connected", data: {} },
    },
  },
  out("session.create", "<any>"),
  reply("session.create", {
    data: {
      id: P,
      projectID: "global",
      model,
      cost: 0,
      tokens: { input: 0, output: 0, reasoning: 0, cache: { read: 0, write: 0 } },
      time: { created: 1, updated: 1 },
      title: "t",
      location: { directory: "<work>" },
    },
  }),
  ...instructions(),
];

const transcript = (calledAgain) => [
  // Run 1: P calls C, C calls N, and N leaves a shell running.
  prompt("msg_1"), start(P), call(P, C, "c1"), start(C), say(P, "P1"), ok(P),
  call(C, N, "n1"), start(N), shell(N, "sh_n"), say(N, "N_FIRST"), ok(N),
  report(C, N, "msg_rn1", "N_FIRST", "running"), got(C, "msg_rn1"),
  say(C, "C_FIRST"), ok(C), report(P, C, "msg_r1", "C_FIRST", "running"),
  // Run 2: P calls C again.
  gate("again", wake(P, "msg_r1", ...(calledAgain ? [call(P, C, "c2", true), start(C)] : []), say(P, "P2"))),
  ...(calledAgain
    ? [say(C, "C_SECOND"), ok(C), report(P, C, "msg_r2", "C_SECOND", "running"), wake(P, "msg_r2", say(P, "P3"))]
    : []),
  // The shell ends and wakes N, which calls M.
  gate("exit", shellExit("sh_n")), shellReport(N, "sh_n"), start(N), call(N, M, "m1"), start(M), say(N, "N_WOKE"), ok(N),
  report(C, N, "msg_rn2", "N_WOKE", "running"), start(C), got(C, "msg_rn2"), say(C, "C_THIRD"), ok(C),
  report(P, C, "msg_r3", "C_THIRD", "running"), wake(P, "msg_r3", say(P, "P4")),
  // M replies.
  gate("reply", [say(M, "M_DONE")]), ok(M), report(N, M, "msg_rm", "M_DONE"), start(N), got(N, "msg_rm"), say(N, "N_LAST"), ok(N),
  report(C, N, "msg_rn3", "N_LAST"), start(C), got(C, "msg_rn3"), say(C, "C_LAST"), ok(C),
  report(P, C, "msg_r4", "C_LAST"), wake(P, "msg_r4", say(P, "P5")),
].flat(4);

const play = (calledAgain) =>
  Effect.gen(function* () {
    const key = calledAgain ? "nested-called-again" : "nested-called-once";
    const cwd = yield* checkpointWorkspace(key);
    const decoded = yield* OpenCode2OrchestratorReplayHarness.decodeTranscript(
      JSON.parse(
        JSON.stringify({
          provider: "opencode",
          protocol: "opencode2-http.sse",
          version: "2.0.18",
          scenario: key,
          entries: [...opening, ...transcript(calledAgain)],
        }).replaceAll("<work>", cwd),
      ),
    );
    const ids = yield* IdAllocator.IdAllocatorV2;
    const threadId = ThreadId.make(`thread:${key}`);
    const modelSelection = {
      instanceId: ProviderInstanceId.make("opencode"),
      model: "opencode/big-pickle",
    };
    const tick = { type: "advance_clock", duration: "1 millis" };
    const by = { createdBy: "user", creationSource: "web", threadId, modelSelection };
    const create = {
      ...by,
      type: "thread.create",
      commandId: CommandId.make(`${key}:create`),
      projectId: ProjectId.make(`project:${key}`),
      title: key,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: cwd,
    };
    const send = {
      ...by,
      type: "message.dispatch",
      commandId: CommandId.make(`${key}:send`),
      messageId: MessageId.make(`message:${key}`),
      text: "one",
      attachments: [],
      dispatchMode: { type: "start_immediately" },
    };
    const release = (label) => [{ type: "release_replay_gate", label }, tick];
    const completed = (ordinal) => [
      {
        type: "await_run_status",
        threadId,
        runId: ids.derive.run({ threadId, ordinal }),
        status: "completed",
      },
      tick,
    ];
    const last = calledAgain ? 3 : 2;
    const steps = [
      { type: "dispatch", command: create },
      tick,
      { type: "dispatch", command: send, await: false },
      tick,
      ...completed(1),
      ...release("again"),
      ...completed(last),
      ...release("exit"),
      ...completed(last + 1),
      ...release("reply"),
      ...completed(last + 2),
      { type: "await_thread_idle", threadId },
      tick,
    ];
    const result = yield* runOrchestratorV2ProviderReplayScenario(
      { name: key, transcript: decoded, commands: [create, send], steps },
      OpenCode2OrchestratorReplayHarness,
      { settings: { providerInstances: { opencode: { driver: "opencode", enabled: true } } } },
    ).pipe(provideDeterministicTestRuntime);
    const replies = result.domainEvents.flatMap((e) =>
      e.type === "turn-item.updated" && e.payload.type === "assistant_message"
        ? [e.payload.text]
        : [],
    );
    for (const text of ["N_FIRST", "N_WOKE", "N_LAST", "C_LAST", "M_DONE"])
      assert.include(replies, text);
  }).pipe(
    Effect.scoped,
    Effect.provide(
      IdAllocator.layer.pipe(
        Layer.provideMerge(Layer.merge(NodeServices.layer, NodeCrypto.layerSecureRandom)),
      ),
    ),
  );

describe("a nested subagent that wakes and calls one of its own", () => {
  it.effect("stores the reply of the one it calls", () => play(false), 30_000);
  it.effect("stores it after its parent was called again in a later run", () => play(true), 30_000);
});
