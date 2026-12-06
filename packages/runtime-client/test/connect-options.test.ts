// `SealantClient.connect` with an option out of range rejects before it opens a socket, and does not
// try again: a reachable sealantd sees no connection.

import { test } from "node:test";
import assert from "node:assert/strict";
import net from "node:net";
import { rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { once } from "node:events";

import { SealantClient } from "@sealant/runtime-client";

test("connect with an option out of range opens no socket and does not retry", async (t) => {
  const socketPath = join(tmpdir(), `sealantd-connect-options-${process.pid}.sock`);
  let accepted = 0;
  const server = net.createServer(() => {
    accepted++;
  });
  server.listen(socketPath);
  await once(server, "listening");
  t.after(() => {
    server.close();
    rmSync(socketPath, { force: true });
  });

  await assert.rejects(
    SealantClient.connect(socketPath, { maxQueuedEvents: 0, retries: 100, delayMs: 60_000 }),
    (error: unknown) =>
      error instanceof RangeError && /maxQueuedEvents must be a positive integer, got 0/.test(error.message),
  );
  // A connection made before the check would reach the server within a turn or two.
  await new Promise((resolve) => setImmediate(resolve));
  const open = await new Promise<number>((resolve, reject) =>
    server.getConnections((error, count) => (error ? reject(error) : resolve(count))),
  );
  assert.equal(accepted, 0);
  assert.equal(open, 0);
});
