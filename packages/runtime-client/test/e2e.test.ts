// Acceptance over the Protobuf wire (ADR-0012) with the Buf-generated typed SDK: the client starts
// the daemon, execs, streams typed events (discriminated `payload.case`), gets the typed result, and
// shuts down — including binary-safe (NUL / non-UTF-8) output that rides native protobuf `bytes`.

import { test } from "node:test";
import assert from "node:assert/strict";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { mkdtempSync, rmSync } from "node:fs";
import { Buffer } from "node:buffer";
import net from "node:net";
import type { AddressInfo } from "node:net";
import type { ChildProcess } from "node:child_process";
import { setTimeout as delay } from "node:timers/promises";

import { toJson } from "@bufbuild/protobuf";

import {
  EXEC_ATTACH_STDERR_CAPABILITY,
  EXEC_ATTACH_STDIN_WINDOW_CAPABILITY,
  LIVE_ACK_CAPABILITY,
  SPOOL_ACK_CAPABILITY,
  SealantClient,
  SealantError,
  openForwardConnection,
} from "@sealant/runtime-client";
import {
  ControlErrorCode,
  EventEnvelopeSchema,
  RuntimeState,
  SessionMode,
  StreamKind,
  type EventEnvelope,
  type ProcessStarted,
} from "@sealant/runtime-protocol";

const here = dirname(fileURLToPath(import.meta.url));
const repoRoot = resolve(here, "../../..");
const binPath = join(repoRoot, "target", "debug", "sealantd");

let socketCounter = 0;
function uniqueSocket(): string {
  socketCounter += 1;
  return join(tmpdir(), `sealantd-e2e-${process.pid}-${Date.now()}-${socketCounter}.sock`);
}

function waitExit(child: ChildProcess, ms = 5000): Promise<void> {
  return new Promise((resolveExit) => {
    if (child.exitCode !== null || child.signalCode !== null) {
      resolveExit();
      return;
    }
    const timer = setTimeout(() => {
      child.kill("SIGKILL");
      resolveExit();
    }, ms);
    child.once("exit", () => {
      clearTimeout(timer);
      resolveExit();
    });
  });
}

test("starts daemon, execs, streams typed events, gets the result, and shuts down", async () => {
  const socketPath = uniqueSocket();
  const { client, child } = await SealantClient.spawn({
    binPath,
    socketPath,
    workspace: tmpdir(),
    workspaceId: "ws-e2e",
    executionId: "run-e2e",
  });
  try {
    const health = await client.health();
    assert.equal(health.state, RuntimeState.HEALTHY);

    const caps = await client.getCapabilities();
    assert.equal(caps.features?.ioCapture, true);
    assert.equal(caps.features?.pty, true);
    // Mend's per-person layout runs only on a daemon that names what it needs.
    for (const name of ["exec.user", "dotfiles.user", "restore.owner_map"]) {
      assert.ok(caps.supports.includes(name), name);
    }

    const events = client.events();
    const accepted = await client.exec({ executable: "/bin/echo", args: ["hello"] });
    assert.ok(accepted.processId.startsWith("proc_"));
    assert.equal(typeof accepted.pid, "number");

    let stdout = Buffer.alloc(0);
    let exitCode: number | undefined;
    for await (const event of events) {
      if (event.payload.case === "ioChunk" && event.payload.value.stream === StreamKind.STDOUT) {
        const content = event.payload.value.content;
        if (content) stdout = Buffer.concat([stdout, Buffer.from(content)]);
      }
      if (event.payload.case === "processExited") {
        exitCode = event.payload.value.exitCode;
        break;
      }
    }
    assert.equal(stdout.toString("utf8"), "hello\n");
    assert.equal(exitCode, 0);

    await client.shutdown(200);
  } finally {
    client.close();
    await waitExit(child);
    rmSync(socketPath, { force: true });
  }
});

test("process.started describes the arguments and never carries their text", async () => {
  const socketPath = uniqueSocket();
  const { client, child } = await SealantClient.spawn({ binPath, socketPath, workspace: tmpdir() });
  try {
    const marker = "withheld-marker-7f3a";
    const args = ["-c", "exit 0", "sh", marker, "", "  whitespace-led", "multi\nline é"];
    const events = client.events();
    await client.exec({ executable: "/bin/sh", args });

    let started: ProcessStarted | undefined;
    for await (const event of events) {
      const json = JSON.stringify(toJson(EventEnvelopeSchema, event));
      assert.ok(!json.includes(marker), `an event carried argument text: ${json}`);
      if (event.payload.case === "processStarted") started = event.payload.value;
      if (event.payload.case === "processExited") break;
    }
    assert.ok(started, "process.started arrived");
    assert.deepEqual(started.args, []);
    assert.equal(started.argCount, args.length);
    assert.deepEqual(
      started.argLengths,
      args.map((a) => Buffer.byteLength(a, "utf8")),
    );
    assert.deepEqual(started.argLengths, [2, 6, 2, 20, 0, 16, 13]);

    await client.shutdown(200);
  } finally {
    client.close();
    await waitExit(child);
    rmSync(socketPath, { force: true });
  }
});

test("captures binary-unsafe output exactly (NUL and high bytes, native protobuf bytes)", async () => {
  const socketPath = uniqueSocket();
  const { client, child } = await SealantClient.spawn({ binPath, socketPath, workspace: tmpdir() });
  try {
    const events = client.events();
    await client.exec({ executable: "/bin/sh", args: ["-c", "printf 'x\\000y\\377z'"] });

    let stdout = Buffer.alloc(0);
    let exited = false;
    for await (const event of events) {
      if (event.payload.case === "ioChunk" && event.payload.value.stream === StreamKind.STDOUT) {
        const content = event.payload.value.content;
        if (content) stdout = Buffer.concat([stdout, Buffer.from(content)]);
      }
      if (event.payload.case === "processExited") {
        exited = true;
        break;
      }
    }
    assert.ok(exited);
    assert.deepEqual([...stdout], [0x78, 0x00, 0x79, 0xff, 0x7a]);

    await client.shutdown(200);
  } finally {
    client.close();
    await waitExit(child);
    rmSync(socketPath, { force: true });
  }
});

test("an attached exec with stdin reads what the client writes on its channel", async () => {
  const socketPath = uniqueSocket();
  const { client, child } = await SealantClient.spawn({ binPath, socketPath, workspace: tmpdir() });
  try {
    const { channel } = await client.execAttached({ executable: "/bin/cat", stdin: true });
    channel.write(Buffer.from("typed into cat\n"));
    // The End closes cat's stdin, so it exits.
    channel.end();
    const chunks: Buffer[] = [];
    for await (const chunk of channel) chunks.push(Buffer.from(chunk));
    assert.equal(Buffer.concat(chunks).toString(), "typed into cat\n");
    const cause = await channel.closed;
    assert.ok(cause.kind === "remote" && cause.end.exitCode === 0, JSON.stringify(cause));

    // Without stdin there is nothing to write to.
    const { channel: quiet } = await client.execAttached({ executable: "/bin/true" });
    assert.throws(() => quiet.write(Buffer.from("x")), /takes no input/);
    await quiet.closed;

    await client.shutdown(200);
  } finally {
    client.close();
    await waitExit(child);
    rmSync(socketPath, { force: true });
  }
});

async function readAll(channel: AsyncIterable<Uint8Array>): Promise<string> {
  const chunks: Buffer[] = [];
  for await (const chunk of channel) chunks.push(Buffer.from(chunk));
  return Buffer.concat(chunks).toString();
}

test("separateStderr streams stderr on a channel of its own; without it the two stay mixed", async () => {
  const socketPath = uniqueSocket();
  const { client, child } = await SealantClient.spawn({ binPath, socketPath, workspace: tmpdir() });
  try {
    assert.ok((await client.getCapabilities()).supports.includes(EXEC_ATTACH_STDERR_CAPABILITY));
    const script = "echo out1; echo err1 >&2; echo out2";
    const split = await client.execAttached({
      executable: "/bin/sh",
      args: ["-c", script],
      separateStderr: true,
    });
    assert.ok(split.stderrChannel, "a stderr channel");
    assert.throws(() => split.stderrChannel?.write(Buffer.from("x")), /takes no input/);
    const [out, err] = await Promise.all([readAll(split.channel), readAll(split.stderrChannel)]);
    assert.equal(out, "out1\nout2\n");
    assert.equal(err, "err1\n");
    const exit = await split.channel.closed;
    assert.ok(exit.kind === "remote" && exit.end.exitCode === 0, JSON.stringify(exit));
    const errEnd = await split.stderrChannel.closed;
    assert.equal(errEnd.kind, "remote");

    const mixed = await client.execAttached({ executable: "/bin/sh", args: ["-c", script] });
    assert.equal(mixed.stderrChannel, undefined);
    const all = await readAll(mixed.channel);
    assert.deepEqual(all.split("\n").filter(Boolean).sort(), ["err1", "out1", "out2"]);

    await client.shutdown(200);
  } finally {
    client.close();
    await waitExit(child);
    rmSync(socketPath, { force: true });
  }
});

test(
  "an exec that leaves its input unread for longer than the stall survives, and the connection keeps answering",
  { timeout: 60000 },
  async () => {
    const socketPath = uniqueSocket();
    const { client, child } = await SealantClient.spawn({ binPath, socketPath, workspace: tmpdir() });
    try {
      assert.ok(
        (await client.getCapabilities()).supports.includes(EXEC_ATTACH_STDIN_WINDOW_CAPABILITY),
      );
      // Reads nothing for 11 s, past sealantd's 10 s stall, then everything.
      const { channel } = await client.execAttached({
        executable: "/bin/sh",
        args: ["-c", "sleep 11; wc -c"],
        stdin: true,
      });
      const output = readAll(channel);
      const input = Buffer.alloc(16 << 20, 7);
      const started = Date.now();
      let slowest = 0;
      const answering = (async () => {
        while (Date.now() - started < 12000) {
          const asked = Date.now();
          await client.health();
          slowest = Math.max(slowest, Date.now() - asked);
          await delay(500);
        }
      })();
      for (let at = 0; at < input.length; at += 64 * 1024) {
        if (!channel.write(input.subarray(at, at + 64 * 1024))) await channel.drained();
      }
      channel.end();
      await answering;
      assert.equal((await output).trim(), String(input.length));
      const exit = await channel.closed;
      assert.ok(exit.kind === "remote" && exit.end.exitCode === 0, JSON.stringify(exit));
      assert.ok(slowest < 2000, `a health check waited ${slowest} ms behind the unread input`);
      await client.shutdown(200);
    } finally {
      client.close();
      await waitExit(child);
      rmSync(socketPath, { force: true });
    }
  },
);

test("returns a typed control error for an unknown executable", async () => {
  const socketPath = uniqueSocket();
  const { client, child } = await SealantClient.spawn({ binPath, socketPath, workspace: tmpdir() });
  try {
    await assert.rejects(
      () => client.exec({ executable: "/no/such/binary-xyz", args: [] }),
      (error: unknown) => {
        assert.ok(error instanceof SealantError);
        assert.equal(error.code, ControlErrorCode.PROCESS_START_FAILED);
        return true;
      },
    );
    await client.shutdown(200);
  } finally {
    client.close();
    await waitExit(child);
    rmSync(socketPath, { force: true });
  }
});

async function producer(): Promise<{
  port: number;
  written: () => number;
  closed: Promise<void>;
  server: net.Server;
}> {
  let written = 0;
  let onClosed!: () => void;
  const closed = new Promise<void>((resolveClosed) => {
    onClosed = resolveClosed;
  });
  const block = Buffer.alloc(64 * 1024, 0x5a);
  const server = net.createServer((socket) => {
    socket.on("error", () => {});
    socket.on("close", onClosed);
    const pump = () => {
      let room = true;
      while (room && !socket.destroyed) {
        room = socket.write(block);
        written += block.length;
      }
    };
    socket.on("drain", pump);
    pump();
  });
  await new Promise<void>((resolveListen) => server.listen(0, "127.0.0.1", resolveListen));
  return {
    port: (server.address() as AddressInfo).port,
    written: () => written,
    closed,
    server,
  };
}

async function plateau(read: () => number): Promise<number> {
  let last = -1;
  for (let steady = 0; steady < 4; ) {
    await delay(250);
    const now = read();
    steady = now === last ? steady + 1 : 0;
    last = now;
  }
  return last;
}

test("a forward connection holds back the target, and closes while paused", { timeout: 60000 }, async () => {
  const socketPath = uniqueSocket();
  const { client, child } = await SealantClient.spawn({ binPath, socketPath, workspace: tmpdir() });
  const target = await producer();
  const conn = net.createConnection(socketPath);
  try {
    const { channel } = await openForwardConnection(conn, {
      host: "127.0.0.1",
      port: target.port,
      protocol: "tcp",
      highWaterMarkBytes: 256 * 1024,
    });

    const stalled = await plateau(target.written);
    assert.ok(stalled < 64 * 1024 * 1024, `the target wrote ${stalled} bytes with nothing read`);

    let read = 0;
    const iterator = channel[Symbol.asyncIterator]();
    while (read < 8 * 1024 * 1024) {
      const { value, done } = await iterator.next();
      assert.equal(done, false);
      read += value.byteLength;
    }
    const resumed = await plateau(target.written);
    assert.ok(resumed > stalled, `the target wrote on once read (${stalled} then ${resumed})`);

    channel.destroy();
    assert.deepEqual(await channel.closed, { kind: "local" });
    await Promise.race([
      target.closed,
      delay(5000).then(() => assert.fail("sealantd closed the target once the connection closed")),
    ]);
    assert.ok(conn.destroyed, "the connection is closed");

    await client.shutdown(200);
  } finally {
    conn.destroy();
    target.server.close();
    client.close();
    await waitExit(child);
    rmSync(socketPath, { force: true });
  }
});

test("a forward connection to nothing rejects with the daemon's error", { timeout: 20000 }, async () => {
  const socketPath = uniqueSocket();
  const { client, child } = await SealantClient.spawn({ binPath, socketPath, workspace: tmpdir() });
  const reserved = net.createServer();
  await new Promise<void>((resolveListen) => reserved.listen(0, "127.0.0.1", resolveListen));
  const port = (reserved.address() as AddressInfo).port;
  await new Promise<void>((resolveClose) => reserved.close(() => resolveClose()));
  const conn = net.createConnection(socketPath);
  try {
    await assert.rejects(
      openForwardConnection(conn, {
        host: "127.0.0.1",
        port,
        protocol: "tcp",
        highWaterMarkBytes: 64 * 1024,
      }),
      SealantError,
    );
    assert.ok(conn.destroyed, "the connection is closed");
    await client.shutdown(200);
  } finally {
    conn.destroy();
    client.close();
    await waitExit(child);
    rmSync(socketPath, { force: true });
  }
});

test("an exit while no client is connected reaches the next client that claims it, until one acknowledges it", async () => {
  const spoolDir = mkdtempSync(join(tmpdir(), "sealantd-e2e-claim-"));
  const socketPath = uniqueSocket();
  const { client: first, child } = await SealantClient.spawn({
    binPath,
    socketPath,
    workspace: tmpdir(),
    spoolDir,
  });
  try {
    assert.ok((await first.getCapabilities()).supports.includes(SPOOL_ACK_CAPABILITY));
    // The process outlives the connection: it exits while the control plane is away.
    const { processId } = await first.exec({
      executable: "/bin/sh",
      args: ["-c", "sleep 0.3"],
      background: true,
    });
    first.close();
    await delay(800);

    /** Claim on a fresh connection; return whether the exit came, and the client. */
    const claim = async (): Promise<{ client: SealantClient; exited: boolean; sent: number }> => {
      const client = await SealantClient.connect(socketPath);
      let exited = false;
      const reading = (async () => {
        for await (const event of client.events()) {
          if (event.payload.case === "processExited" && event.processId === processId) {
            exited = true;
          }
        }
      })();
      const sent = await client.claimSpooledEvents();
      // Each arrives before the answer; let the reader take the ones it has.
      await delay(50);
      void reading;
      return { client, exited, sent };
    };

    // Written to this connection, never stored: it closes without acknowledging.
    const dropped = await claim();
    assert.ok(dropped.exited, "the exit no client received is sent");
    dropped.client.close();
    await delay(100);

    const next = await claim();
    assert.ok(next.exited, "and sent again, since nobody acknowledged it");
    await next.client.ackSpooledEvents();
    const after = await claim();
    assert.equal(after.exited, false, "acknowledged, it is not sent again");
    assert.equal(after.sent, 0);
    after.client.close();
    await next.client.shutdown(1000);
    next.client.close();
  } finally {
    first.close();
    await waitExit(child);
    rmSync(spoolDir, { recursive: true, force: true });
    rmSync(socketPath, { force: true });
  }
});

test("a live event the ingester never acknowledged goes to the next claim; one it acknowledged does not", async () => {
  const spoolDir = mkdtempSync(join(tmpdir(), "sealantd-e2e-live-"));
  const socketPath = uniqueSocket();
  const { client: first, child } = await SealantClient.spawn({
    binPath,
    socketPath,
    workspace: tmpdir(),
    spoolDir,
  });
  /** Claim as a live sink on a fresh connection, reading its events from before the claim. */
  const claim = async () => {
    const client = await SealantClient.connect(socketPath);
    const seen: EventEnvelope[] = [];
    const reading = (async () => {
      for await (const event of client.events()) seen.push(event);
    })();
    const sent = await client.claimSpooledEvents({ liveAck: true });
    await client.ackSpooledEvents();
    void reading;
    return { client, seen, sent };
  };
  /** Run a process and wait for its exit on `seen`. */
  const exitOf = async (client: SealantClient, seen: EventEnvelope[]) => {
    const { processId } = await client.exec({ executable: "/bin/sh", args: ["-c", "true"] });
    for (;;) {
      const exit = seen.find(
        (e) => e.payload.case === "processExited" && e.processId === processId,
      );
      if (exit) return exit;
      await delay(10);
    }
  };
  try {
    assert.ok((await first.getCapabilities()).supports.includes(LIVE_ACK_CAPABILITY));
    first.close();

    // The ingester is sent an exit and goes away (a deploy) before it stored it.
    const ingester = await claim();
    const unstored = await exitOf(ingester.client, ingester.seen);
    ingester.client.close();
    await delay(100);

    const next = await claim();
    assert.ok(
      next.seen.some((e) => e.eventId === unstored.eventId),
      "the exit it never acknowledged is sent again",
    );
    // Stored this time: the ack lets it go, and the next one stored too.
    const stored = await exitOf(next.client, next.seen);
    await next.client.ackLiveEvents(stored.sequence);
    next.client.close();
    await delay(100);

    const after = await claim();
    assert.equal(after.sent, 0, "acknowledged, nothing is sent again");
    await after.client.shutdown(1000);
    after.client.close();
  } finally {
    first.close();
    await waitExit(child);
    rmSync(spoolDir, { recursive: true, force: true });
    rmSync(socketPath, { force: true });
  }
});

test("a session's recorded output names the journal record its bytes are in", async () => {
  const socketPath = uniqueSocket();
  const { client, child } = await SealantClient.spawn({ binPath, socketPath, workspace: tmpdir() });
  try {
    const events = client.events();
    const session = await client.openSession({
      shell: "/bin/sh",
      args: ["-c", "printf one; sleep 0.2; printf two"],
      cols: 0,
      rows: 0,
      mode: SessionMode.PIPE,
    });
    const recorded: Array<[bigint | undefined, string]> = [];
    for await (const event of events) {
      if (event.processId !== session.processId) continue;
      if (event.payload.case === "ioChunk" && event.payload.value.stream === StreamKind.STDOUT) {
        const chunk = event.payload.value;
        recorded.push([chunk.journalSequence, Buffer.from(chunk.content ?? []).toString()]);
      }
      if (event.payload.case === "processExited") break;
    }
    const journal = await client.readSessionOutput(session.sessionId, 0);
    assert.deepEqual(
      recorded,
      journal.chunks.map((c) => [c.sequence, Buffer.from(c.data).toString()]),
    );
    assert.equal(recorded.map(([, text]) => text).join(""), "onetwo");
    await client.shutdown(200);
  } finally {
    client.close();
    await waitExit(child);
    rmSync(socketPath, { force: true });
  }
});

test("a restarted daemon sends what its earlier run spooled to the client that asks, once", async () => {
  const spoolDir = mkdtempSync(join(tmpdir(), "sealantd-e2e-spool-"));
  try {
    // The earlier run: a process exits, and its events are spooled.
    const first = await SealantClient.spawn({
      binPath,
      socketPath: uniqueSocket(),
      workspace: tmpdir(),
      spoolDir,
    });
    let earlierRuntime: string;
    let exitedProcess: string;
    try {
      earlierRuntime = (await first.client.getCapabilities()).runtimeId;
      const events = first.client.events();
      exitedProcess = (await first.client.exec({ executable: "/bin/sh", args: ["-c", "true"] }))
        .processId;
      for await (const event of events) {
        if (event.payload.case === "processExited" && event.processId === exitedProcess) break;
      }
      await first.client.shutdown(1000);
    } finally {
      first.client.close();
      await waitExit(first.child);
    }

    const second = await SealantClient.spawn({
      binPath,
      socketPath: uniqueSocket(),
      workspace: tmpdir(),
      spoolDir,
    });
    try {
      const caps = await second.client.getCapabilities();
      assert.ok(caps.supports.includes("events.spool-replay.v1"));
      assert.notEqual(caps.runtimeId, earlierRuntime);
      const replayed: string[] = [];
      const reading = (async () => {
        for await (const event of second.client.events()) {
          if (event.runtimeId !== earlierRuntime) continue;
          if (event.payload.case === "processExited") replayed.push(event.processId ?? "");
        }
      })();
      // The delivery task reads the spool as it starts: ask until it has.
      let sent = 0;
      for (let attempt = 0; attempt < 100 && sent === 0; attempt++) {
        sent = await second.client.replaySpooledEvents();
        if (sent === 0) await delay(20);
      }
      assert.ok(sent > 0, "the earlier run's events were sent");
      assert.equal(await second.client.replaySpooledEvents(), 0, "and only once");
      await second.client.shutdown(1000);
      await reading;
      assert.ok(replayed.includes(exitedProcess), "the earlier run's process exit arrived");
    } finally {
      second.client.close();
      await waitExit(second.child);
    }
  } finally {
    rmSync(spoolDir, { recursive: true, force: true });
  }
});
