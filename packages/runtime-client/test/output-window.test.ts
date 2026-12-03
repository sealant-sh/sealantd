// A real daemon paces each output channel by its reader when the channel is opened with an output
// window (`channel.output-window.v1`), a paced session (`session.pace-output.v1`) holds its
// terminal to its reader, and a muted connection (`events.mute.v1`) carries no events.

import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { rmSync } from "node:fs";
import { Buffer } from "node:buffer";
import { createHash } from "node:crypto";
import net from "node:net";
import type { AddressInfo } from "node:net";
import type { ChildProcess } from "node:child_process";
import { setTimeout as delay } from "node:timers/promises";

import {
  CHANNEL_OUTPUT_WINDOW_CAPABILITY,
  EVENTS_MUTE_CAPABILITY,
  SESSION_PACE_OUTPUT_CAPABILITY,
  SealantClient,
  SessionState,
  type Channel,
  type SessionSummary,
} from "@sealant/runtime-client";
import { FrameDecoder } from "@sealant/runtime-protocol";

const here = dirname(fileURLToPath(import.meta.url));
const binPath = join(resolve(here, "../../.."), "target", "debug", "sealantd");

let socketCounter = 0;
function uniqueSocket(): string {
  socketCounter += 1;
  return join(tmpdir(), `sealantd-window-${process.pid}-${Date.now()}-${socketCounter}.sock`);
}

function waitExit(child: ChildProcess, ms = 5000): Promise<void> {
  return new Promise((resolveExit) => {
    if (child.exitCode !== null || child.signalCode !== null) return resolveExit();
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

/** More than a channel held unread before it overflowed (64 MiB). */
const TOTAL = 80 * 1024 * 1024;
const WINDOW = 2 * 1024 * 1024;
/** The pattern every stream repeats, from its first byte. */
const PATTERN = Buffer.from("0123456789abcdef");
/** The shell pipeline that writes `bytes` of the pattern. */
const pattern = (bytes: number) => `yes 0123456789abcdef | tr -d '\\n' | head -c ${bytes}`;

/**
 * Read `channel` to its end as a slow consumer does, 5 ms after each 256 KiB, checking every
 * byte against the pattern, while health requests on the same connection are timed.
 */
async function readSlowly(
  client: SealantClient,
  channel: Channel,
): Promise<{ bytes: number; maxQueued: number; health: number[] }> {
  let bytes = 0;
  let maxQueued = 0;
  let sinceRest = 0;
  const health: number[] = [];
  let reading = true;
  const probe = (async () => {
    while (reading) {
      const started = performance.now();
      await client.health();
      health.push(performance.now() - started);
      await delay(100);
    }
  })();
  try {
    for await (const chunk of channel) {
      for (let i = 0; i < chunk.byteLength; i++) {
        if (chunk[i] !== PATTERN[(bytes + i) % PATTERN.length]) {
          assert.fail(`byte ${bytes + i} is ${chunk[i]}, not the pattern's`);
        }
      }
      bytes += chunk.byteLength;
      maxQueued = Math.max(maxQueued, channel.queuedBytes);
      sinceRest += chunk.byteLength;
      if (sinceRest >= 256 * 1024) {
        sinceRest = 0;
        await delay(5);
      }
    }
  } finally {
    reading = false;
    await probe;
  }
  return { bytes, maxQueued, health };
}

function median(values: number[]): number {
  const sorted = [...values].sort((a, b) => a - b);
  return sorted[Math.floor(sorted.length / 2)] ?? Infinity;
}

/** What a slow reader got: every byte, in order, with the channel never holding much. */
function assertPaced(
  name: string,
  read: { bytes: number; maxQueued: number; health: number[] },
  expected = TOTAL,
): void {
  assert.equal(read.bytes, expected, `${name}: every byte arrives`);
  // The window plus a frame or two in flight, nowhere near the 64 MiB a channel used to hold.
  assert.ok(read.maxQueued <= 4 * 1024 * 1024, `${name}: held ${read.maxQueued} bytes unread`);
  assert.ok(read.health.length > 0, `${name}: health was asked while it streamed`);
  assert.ok(median(read.health) < 50, `${name}: health took ${read.health.map(Math.round)} ms`);
  assert.ok(Math.max(...read.health) < 1000, `${name}: health took ${read.health.map(Math.round)} ms`);
}

/** Run `body` against a daemon of its own, whose client opens every channel with the window. */
async function withPacedDaemon(body: (client: SealantClient) => Promise<void>): Promise<void> {
  const socketPath = uniqueSocket();
  const { client, child } = await SealantClient.spawn({
    binPath,
    socketPath,
    workspace: tmpdir(),
    outputWindowBytes: WINDOW,
    // As an SSH gateway does: what it streams is also recorded as events nobody here reads.
    muteEvents: true,
  });
  try {
    assert.ok((await client.getCapabilities()).supports.includes(CHANNEL_OUTPUT_WINDOW_CAPABILITY));
    await body(client);
    await client.shutdown(200);
  } finally {
    client.close();
    await waitExit(child);
    rmSync(socketPath, { force: true });
  }
}

// Each against its own daemon, at once: a debug daemon records an exec's and a session's output
// slowly.
describe("80 MiB reach a slow reader whole, paced by its window", { concurrency: true }, () => {
  test("through an attached exec", { timeout: 300000 }, () =>
    withPacedDaemon(async (client) => {
      const exec = await client.execAttached({ executable: "/bin/sh", args: ["-c", pattern(TOTAL)] });
      assertPaced("exec", await readSlowly(client, exec.channel));
      const exit = await exec.channel.closed;
      assert.ok(exit.kind === "remote" && exit.end.exitCode === 0, JSON.stringify(exit));
    }),
  );

  test("through a forward", { timeout: 300000 }, async () => {
    // The target writes the pattern as fast as the forward takes it.
    const server = net.createServer((socket) => {
      let sent = 0;
      const block = Buffer.alloc(64 * 1024);
      for (let i = 0; i < block.length; i++) block[i] = PATTERN[i % PATTERN.length]!;
      const pump = () => {
        while (sent < TOTAL) {
          const part = block.subarray(0, Math.min(block.length, TOTAL - sent));
          sent += part.length;
          if (!socket.write(part)) return void socket.once("drain", pump);
        }
        socket.end();
      };
      pump();
    });
    await new Promise<void>((ok) => server.listen(0, "127.0.0.1", ok));
    try {
      await withPacedDaemon(async (client) => {
        const { port } = server.address() as AddressInfo;
        const forward = await client.openForward({ host: "127.0.0.1", port, protocol: "tcp" });
        assertPaced("forward", await readSlowly(client, forward.channel));
        assert.equal((await forward.channel.closed).kind, "remote");
      });
    } finally {
      server.close();
    }
  });

  test("through an attached session", { timeout: 300000 }, () =>
    withPacedDaemon(async (client) => {
      // A session's PTY never waits for its readers: it writes bursts of 8 MiB, each faster than
      // the reader takes it, with a rest between them, so the reader stays within the journal's
      // retention (two segments of 16 MiB) while the window holds back what it sends.
      const burst = 8 * 1024 * 1024;
      const script = `stty raw -echo; for i in $(seq ${TOTAL / burst}); do ${pattern(burst)}; sleep 0.3; done`;
      const session = await client.openSession({ shell: "/bin/sh", args: ["-c", script], cols: 80, rows: 24 });
      const attached = await client.attachSession(session.sessionId, { fromSequence: 0 });
      // Each burst restarts the pattern, which is 16 bytes and divides a burst.
      assertPaced("session", await readSlowly(client, attached.channel));
      const ended = await attached.channel.closed;
      assert.ok(ended.kind === "remote" && ended.end.error === undefined, JSON.stringify(ended));
    }),
  );
});

async function sessionSummary(client: SealantClient, sessionId: string): Promise<SessionSummary> {
  const summary = (await client.listSessions()).sessions.find((s) => s.sessionId === sessionId);
  assert.ok(summary, `session ${sessionId} is listed`);
  return summary;
}

test(
  "a paced session holds its terminal to a reader that pauses, past the journal's 32 MiB",
  { timeout: 300000 },
  () =>
    withPacedDaemon(async (client) => {
      assert.ok((await client.getCapabilities()).supports.includes(SESSION_PACE_OUTPUT_CAPABILITY));
      // As an SSH terminal: `ssh -t host cmd` writing 40 MiB at once to a client that attaches
      // late and then stops reading for a while.
      const total = 40 * 1024 * 1024;
      const session = await client.openSession({
        shell: "/bin/sh",
        args: ["-c", `stty raw -echo; ${pattern(total)}`],
        cols: 80,
        rows: 24,
        paceOutput: true,
      });
      await delay(2000);
      const attached = await client.attachSession(session.sessionId, { fromSequence: 0 });
      const hash = createHash("sha256");
      let bytes = 0;
      let paused = false;
      let sinceRest = 0;
      for await (const chunk of attached.channel) {
        hash.update(chunk);
        bytes += chunk.byteLength;
        sinceRest += chunk.byteLength;
        if (!paused && bytes >= 1024 * 1024) {
          paused = true;
          // Stop reading until the command could have finished unpaced, at most 10 s.
          const until = performance.now() + 10000;
          let summary = await sessionSummary(client, session.sessionId);
          while (summary.state === SessionState.RUNNING && performance.now() < until) {
            await delay(250);
            summary = await sessionSummary(client, session.sessionId);
          }
          // The command waits in its writes, and the journal never dropped what this reader has
          // still to read.
          assert.equal(summary.state, SessionState.RUNNING, "the command waits for its reader");
          assert.equal(summary.firstJournalSequence, 0n, "the journal kept everything unread");
        } else if (sinceRest >= 256 * 1024) {
          sinceRest = 0;
          await delay(5);
        }
      }
      const expected = createHash("sha256");
      const block = Buffer.alloc(1024 * 1024);
      for (let i = 0; i < block.length; i++) block[i] = PATTERN[i % PATTERN.length]!;
      for (let sent = 0; sent < total; sent += block.length) expected.update(block);
      assert.equal(bytes, total, "every byte arrives");
      assert.equal(hash.digest("hex"), expected.digest("hex"), "in order, as written");
      const ended = await attached.channel.closed;
      assert.ok(
        ended.kind === "remote" && ended.end.exitCode === 0 && ended.end.error === undefined,
        JSON.stringify(ended),
      );
    }),
);

/** Count the events that arrive on `socket` from the moment this is called. */
function countEvents(socket: net.Socket): { count: () => number } {
  const decoder = new FrameDecoder();
  let events = 0;
  socket.on("data", (chunk: Buffer) => {
    for (const message of decoder.push(chunk)) {
      if (message.message.case === "event" || message.message.case === "eventsLagged") events += 1;
    }
  });
  return { count: () => events };
}

function connect(socketPath: string): Promise<net.Socket> {
  return new Promise((ok, fail) => {
    const socket = net.createConnection(socketPath);
    socket.once("connect", () => ok(socket));
    socket.once("error", fail);
  });
}

test("a muted connection is sent no events while another gets every one", { timeout: 60000 }, async () => {
  const socketPath = uniqueSocket();
  const { client, child } = await SealantClient.spawn({ binPath, socketPath, workspace: tmpdir() });
  const mutedSocket = await connect(socketPath);
  const muted = SealantClient.fromStream(mutedSocket);
  try {
    assert.ok((await client.getCapabilities()).supports.includes(EVENTS_MUTE_CAPABILITY));
    assert.equal(await muted.muteEvents(), true);
    // Counted from the answer on: nothing goes out after it.
    const onMuted = countEvents(mutedSocket);

    const events = client.events();
    // 250 execs: a start and an exit each, so at least 500 events.
    const execs = 250;
    for (let i = 0; i < execs; i++) await client.exec({ executable: "/bin/true" });
    let exits = 0;
    let received = 0;
    while (exits < execs) {
      const next = await events.next();
      assert.equal(next.done, false);
      received += 1;
      if (next.value.payload.case === "processExited") exits += 1;
    }
    assert.ok(received >= 2 * execs, `the unmuted connection got ${received} events`);
    // The muted connection still answers, and still got none.
    await muted.health();
    assert.equal(onMuted.count(), 0);
    assert.equal((await muted.events().next()).done, true, "its events end");

    // A muted connection reads no spool: claiming it is refused.
    await assert.rejects(muted.replaySpooledEvents(), /sent no events/);

    await client.shutdown(200);
  } finally {
    muted.close();
    client.close();
    await waitExit(child);
    rmSync(socketPath, { force: true });
  }
});
