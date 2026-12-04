// A real daemon keeps an attached exec's windowed output for a reader that stops reading near its
// end and comes back after the process exited, however long it pauses; and stops keeping it as
// soon as the reader closes the channel or the connection.

import { test } from "node:test";
import assert from "node:assert/strict";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { rmSync } from "node:fs";
import type { ChildProcess } from "node:child_process";
import { setTimeout as delay } from "node:timers/promises";

import { SealantClient, type Channel } from "@sealant/runtime-client";

const here = dirname(fileURLToPath(import.meta.url));
const binPath = join(resolve(here, "../../.."), "target", "debug", "sealantd");

let socketCounter = 0;
function uniqueSocket(): string {
  socketCounter += 1;
  return join(tmpdir(), `sealantd-paused-${process.pid}-${Date.now()}-${socketCounter}.sock`);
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

const WINDOW = 64 * 1024;
/**
 * What the exec writes to each of stdout and stderr: more than its window lets out unread, but
 * no more than the window, one read and a pipe's buffer hold, so it exits with no reader.
 */
const EACH = 120 * 1024;
const SCRIPT =
  `head -c ${EACH} /dev/zero | tr '\\0' o; head -c ${EACH} /dev/zero | tr '\\0' e >&2; exit 0`;

async function withDaemon(
  body: (client: SealantClient, socketPath: string) => Promise<void>,
): Promise<void> {
  const socketPath = uniqueSocket();
  const { client, child } = await SealantClient.spawn({
    binPath,
    socketPath,
    workspace: tmpdir(),
    outputWindowBytes: WINDOW,
    muteEvents: true,
  });
  try {
    await body(client, socketPath);
  } finally {
    client.close();
    child.kill("SIGTERM");
    await waitExit(child);
    rmSync(socketPath, { force: true });
  }
}

/** Every byte of `channel` to its end. */
async function readAll(channel: Channel): Promise<Buffer> {
  const parts: Buffer[] = [];
  for await (const chunk of channel) parts.push(Buffer.from(chunk));
  return Buffer.concat(parts);
}

/** Resolves once sealantd no longer lists `processId`, or fails after `withinMs`. */
async function untilGone(client: SealantClient, processId: string, withinMs: number): Promise<number> {
  const started = performance.now();
  while (performance.now() - started < withinMs) {
    const { processes } = await client.listProcesses();
    if (!processes.some((p) => p.processId === processId)) return performance.now() - started;
    await delay(25);
  }
  assert.fail(`process ${processId} still listed after ${withinMs} ms`);
}

test(
  "a reader that pauses 6.5 s after the exit still gets all of stdout and stderr and the exit",
  { timeout: 60000 },
  () =>
    withDaemon(async (client) => {
      const exec = await client.execAttached({
        executable: "/bin/sh",
        args: ["-c", SCRIPT],
        separateStderr: true,
      });
      assert.ok(exec.stderrChannel, "the daemon gives stderr a channel of its own");
      // Past the 5 s a stalled connection gets after the exit (10 × exec_drain_ms).
      await delay(6500);
      const [out, err] = await Promise.all([readAll(exec.channel), readAll(exec.stderrChannel)]);
      assert.equal(out.length, EACH, "all of stdout");
      assert.ok(out.every((b) => b === 0x6f), "stdout is the bytes written");
      assert.equal(err.length, EACH, "all of stderr");
      assert.ok(err.every((b) => b === 0x65), "stderr is the bytes written");
      const exit = await exec.channel.closed;
      assert.ok(exit.kind === "remote", JSON.stringify(exit));
      assert.equal(exit.end.exitCode, 0);
      assert.equal(exit.end.error, undefined);
    }),
);

test(
  "closing a paused exec's channels, or its connection, ends it at once",
  { timeout: 60000 },
  () =>
    withDaemon(async (client, socketPath) => {
      // The client destroys both channels while sealantd still holds output for them.
      const destroyed = await client.execAttached({
        executable: "/bin/sh",
        args: ["-c", SCRIPT],
        separateStderr: true,
      });
      await delay(1000);
      destroyed.channel.destroy();
      destroyed.stderrChannel?.destroy();
      const afterDestroy = await untilGone(client, destroyed.result.processId, 2000);
      assert.ok(afterDestroy < 2000, `gone ${Math.round(afterDestroy)} ms after the destroy`);

      // Another connection opens one and goes away.
      const other = await SealantClient.connect(socketPath, { outputWindowBytes: WINDOW, muteEvents: true });
      const dropped = await other.execAttached({
        executable: "/bin/sh",
        args: ["-c", SCRIPT],
        separateStderr: true,
      });
      await delay(1000);
      other.close();
      const afterClose = await untilGone(client, dropped.result.processId, 2000);
      assert.ok(afterClose < 2000, `gone ${Math.round(afterClose)} ms after the close`);
    }),
);
