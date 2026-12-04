// `env` and `user` on `exec` and `execAttached`, and `user` on `openSession`: each reaches the wire
// args, and the real daemon runs the process with the variables and checks the user, so an
// attached exec (paced by its output window) can stand in for a raw `exec` request that names
// them, and `openSession` for a raw one that names a user.

import { test } from "node:test";
import assert from "node:assert/strict";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { rmSync } from "node:fs";
import { Duplex } from "node:stream";
import { Buffer } from "node:buffer";
import { setTimeout as delay } from "node:timers/promises";

import { fromBinary } from "@bufbuild/protobuf";

import { CHANNEL_OUTPUT_WINDOW_CAPABILITY, SealantClient } from "@sealant/runtime-client";
import {
  ClientMessageSchema,
  ServerMessageSchema,
  create,
  encodeFrame,
  encodeServer,
  type ControlRequest,
} from "@sealant/runtime-protocol";

const env = [
  { key: "GREETING", value: "hello" },
  { key: "TERM", value: "xterm-256color" },
];

/** A daemon stand-in that accepts every exec, attached ones on channel `ch_1`. */
class FakeDaemon extends Duplex {
  readonly requests: ControlRequest[] = [];
  _read(): void {}
  _write(chunk: Buffer, _enc: BufferEncoding, cb: (e?: Error | null) => void): void {
    const msg = fromBinary(ClientMessageSchema, chunk.subarray(4, 4 + chunk.readUInt32BE(0)));
    if (msg.message.case === "request") {
      const request = msg.message.value;
      this.requests.push(request);
      const command = request.command?.command;
      const result =
        command?.case === "exec" && command.value.attach
          ? ({ case: "processAttached", value: { processId: "proc_1", pid: 7, pgid: 7, channelId: "ch_1" } } as const)
          : command?.case === "exec"
            ? ({ case: "execAccepted", value: { processId: "proc_1" } } as const)
            : command?.case === "openSession"
              ? ({ case: "sessionOpened", value: { sessionId: "sess_1" } } as const)
              : ({ case: "capabilities", value: { supports: [] } } as const);
      const response = create(ServerMessageSchema, {
        message: {
          case: "response",
          value: {
            schemaVersion: request.schemaVersion,
            requestId: request.requestId,
            outcome: { outcome: { case: "ok", value: { result } } },
          },
        },
      });
      queueMicrotask(() => this.push(encodeFrame(encodeServer(response))));
    }
    cb();
  }
  /** The env and user of each `exec` sent, in order. */
  execs(): Array<{ attach: boolean; env: Array<[string, string]>; user: string | undefined }> {
    return this.requests.flatMap((r) =>
      r.command?.command.case === "exec"
        ? [
            {
              attach: r.command.command.value.attach,
              env: r.command.command.value.env.map((v): [string, string] => [v.key, v.value]),
              user: r.command.command.value.user,
            },
          ]
        : [],
    );
  }
}

test("exec and execAttached send env and user, and nothing when not given", async () => {
  const daemon = new FakeDaemon();
  const client = SealantClient.fromStream(daemon);
  try {
    await client.exec({ executable: "/bin/true", env, user: "dev" });
    await client.execAttached({ executable: "/bin/true", env, user: "1000" });
    await client.exec({ executable: "/bin/true" });
    await client.execAttached({ executable: "/bin/true" });
    const sent: Array<[string, string]> = [
      ["GREETING", "hello"],
      ["TERM", "xterm-256color"],
    ];
    assert.deepEqual(daemon.execs(), [
      { attach: false, env: sent, user: "dev" },
      { attach: true, env: sent, user: "1000" },
      { attach: false, env: [], user: undefined },
      { attach: true, env: [], user: undefined },
    ]);
  } finally {
    client.close();
  }
});

test("openSession sends user, and nothing when not given", async () => {
  const daemon = new FakeDaemon();
  const client = SealantClient.fromStream(daemon);
  try {
    await client.openSession({ cols: 80, rows: 24, user: "dev" });
    await client.openSession({ cols: 80, rows: 24 });
    const users = daemon.requests.flatMap((r) =>
      r.command?.command.case === "openSession" ? [r.command.command.value.user] : [],
    );
    assert.deepEqual(users, ["dev", undefined]);
  } finally {
    client.close();
  }
});

const here = dirname(fileURLToPath(import.meta.url));
const binPath = join(resolve(here, "../../.."), "target", "debug", "sealantd");

async function withDaemon(body: (client: SealantClient) => Promise<void>): Promise<void> {
  const socketPath = join(tmpdir(), `sealantd-exec-options-${process.pid}-${Date.now()}.sock`);
  const { client, child } = await SealantClient.spawn({
    binPath,
    socketPath,
    workspace: tmpdir(),
    muteEvents: true,
  });
  try {
    await body(client);
    await client.shutdown(200);
  } finally {
    client.close();
    child.kill("SIGKILL");
    rmSync(socketPath, { force: true });
  }
}

test("the daemon checks the user an exec, an attached exec and a session name", { timeout: 60000 }, () =>
  withDaemon(async (client) => {
    // The daemon refuses root by name: proof the user reached it, without running as root.
    await assert.rejects(client.exec({ executable: "/bin/true", user: "root" }), /root/);
    await assert.rejects(client.execAttached({ executable: "/bin/true", user: "root" }), /root/);
    await assert.rejects(client.openSession({ cols: 80, rows: 24, user: "root" }), /root/);
    // Without a user the same exec runs.
    const plain = await client.execAttached({ executable: "/bin/true" });
    const exit = await plain.channel.closed;
    assert.ok(exit.kind === "remote" && exit.end.exitCode === 0, JSON.stringify(exit));
  }),
);

const TOTAL = 16 * 1024 * 1024;
const WINDOW = 1024 * 1024;
const PATTERN = Buffer.from("0123456789abcdef");

test("an attached exec with env and its own output window waits for its reader", { timeout: 120000 }, () =>
  // No window on the client: only the call's own `outputWindowBytes` paces the channel.
  withDaemon(async (client) => {
    assert.ok((await client.getCapabilities()).supports.includes(CHANNEL_OUTPUT_WINDOW_CAPABILITY));
    // The pattern comes only from the environment: without it the process writes nothing.
    const script = `[ -n "$PATTERN" ] || exit 3; yes "$PATTERN" | tr -d '\\n' | head -c ${TOTAL}`;
    const exec = await client.execAttached({
      executable: "/bin/sh",
      args: ["-c", script],
      env: [{ key: "PATTERN", value: PATTERN.toString() }],
      outputWindowBytes: WINDOW,
    });
    // Read nothing until the channel stops filling. Paced, it holds the window and a frame;
    // unpaced, it takes in the whole output.
    let held = -1;
    while (held !== exec.channel.queuedBytes || (held === 0 && exec.channel.closeCause === undefined)) {
      held = exec.channel.queuedBytes;
      await delay(500);
    }
    assert.ok(held > 0 && held <= 2 * WINDOW, `held ${held} bytes unread`);
    let bytes = 0;
    for await (const chunk of exec.channel) {
      for (let i = 0; i < chunk.byteLength; i++) {
        if (chunk[i] !== PATTERN[(bytes + i) % PATTERN.length]) {
          assert.fail(`byte ${bytes + i} is ${chunk[i]}, not the pattern's`);
        }
      }
      bytes += chunk.byteLength;
    }
    const exit = await exec.channel.closed;
    assert.ok(exit.kind === "remote" && exit.end.exitCode === 0, JSON.stringify(exit));
    assert.equal(bytes, TOTAL, "every byte arrives");
  }),
);
