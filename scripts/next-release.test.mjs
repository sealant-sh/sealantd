// next.yml's "Publish the bundle as a prerelease" step, run as written, against a stand-in gh that
// keeps the repository's tags, releases and uploaded assets in files, and a stand-in curl that
// serves those uploads. The step checks the artifact before it reads GitHub, reads everything
// before it writes, never patches a published release, and checks the public download last.
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";

/** The step's `run:` script, dedented, from next.yml as it is in this checkout. */
const step = (() => {
  const text = readFileSync(new URL("../.github/workflows/next.yml", import.meta.url), "utf8");
  const lines = text.split("\n");
  const name = lines.findIndex((line) => /^\s*- name: Publish the bundle as a prerelease$/.test(line));
  assert.ok(name >= 0, "next.yml has the release step");
  const run = lines.findIndex((line, index) => index > name && /^\s*run: \|$/.test(line));
  const indent = /^ */.exec(lines[run])[0].length;
  const body = [];
  for (const line of lines.slice(run + 1)) {
    if (line.trim() !== "" && /^ */.exec(line)[0].length <= indent) break;
    body.push(line.slice(indent + 2));
  }
  return body.join("\n");
})();

const REPOSITORY = "example/sealantd";
const SERVER_URL = "https://github.example";
const VERSION = "1.2.3-next.4";
const TAG = `v${VERSION}`;
const SHA = "a".repeat(40);
const OTHER_SHA = "b".repeat(40);
const ARCHIVE = "sealant-vmd-darwin-arm64.tar.gz";
const CHECKSUM = `${ARCHIVE}.sha256`;
const BYTES = "the bundle this run built";
const SUM = createHash("sha256").update(BYTES).digest("hex");

// State: refs.json (git refs), releases.json (releases, each with asset names), store/<tag>/<asset>
// (uploaded bytes), fail (a gh call that answers an error), commands (every gh call, one JSON each).
const GH = `#!/usr/bin/env node
const fs = require("node:fs");
const path = require("node:path");
const state = process.env.STATE;
const args = process.argv.slice(2);
fs.appendFileSync(state + "/commands", JSON.stringify(args) + "\\n");
const read = (file) => JSON.parse(fs.readFileSync(state + "/" + file, "utf8"));
const write = (file, value) => fs.writeFileSync(state + "/" + file, JSON.stringify(value));
const fail = fs.existsSync(state + "/fail") ? fs.readFileSync(state + "/fail", "utf8") : "";
const repo = "repos/" + process.env.REPOSITORY;
if (args[0] === "api") {
  const where = args[args.length - 1];
  if (fail !== "" && where.includes(fail)) { console.error("HTTP 502: Bad Gateway"); process.exit(1); }
  if (where.startsWith(repo + "/git/matching-refs/tags/")) {
    const prefix = "refs/tags/" + where.slice((repo + "/git/matching-refs/tags/").length);
    console.log(JSON.stringify(read("refs.json").filter((ref) => ref.ref.startsWith(prefix))));
    process.exit(0);
  }
  if (where === repo + "/releases?per_page=100" && args.includes("--paginate")) {
    // One page per release, as --paginate prints them: one JSON array after another.
    const releases = read("releases.json");
    if (releases.length === 0) console.log("[]");
    for (const release of releases)
      console.log(JSON.stringify([{ ...release, assets: release.assets.map((name) => ({ name })) }]));
    process.exit(0);
  }
  const id = where.startsWith(repo + "/releases/") ? Number(where.slice((repo + "/releases/").length)) : NaN;
  if (args[1] === "--method" && args[2] === "DELETE" && !Number.isNaN(id)) {
    write("releases.json", read("releases.json").filter((release) => release.id !== id));
    process.exit(0);
  }
  process.exit(99);
}
if (args[0] === "release" && args[1] === "create") {
  const tag = args[2];
  const files = [];
  for (let i = 3; i < args.length && !args[i].startsWith("--"); i += 1) files.push(args[i]);
  const option = (name) => { const i = args.indexOf(name); return i < 0 ? undefined : args[i + 1]; };
  const store = path.join(state, "store", tag);
  fs.mkdirSync(store, { recursive: true });
  for (const file of files) fs.copyFileSync(file, path.join(store, path.basename(file)));
  const releases = read("releases.json");
  releases.push({ id: 100 + releases.length, tag_name: tag, draft: false, assets: files.map((f) => path.basename(f)) });
  write("releases.json", releases);
  const refs = read("refs.json");
  if (!refs.some((ref) => ref.ref === "refs/tags/" + tag))
    refs.push({ ref: "refs/tags/" + tag, object: { type: "commit", sha: option("--target") } });
  write("refs.json", refs);
  process.exit(0);
}
process.exit(99);
`;

// Serves $SERVER_URL/<repo>/releases/download/<tag>/<asset> from the stand-in gh's store.
const CURL = `#!/usr/bin/env node
const fs = require("node:fs");
const path = require("node:path");
const args = process.argv.slice(2);
const url = args.find((arg) => arg.startsWith("https://"));
const output = args[args.indexOf("--output") + 1];
const prefix = process.env.SERVER_URL + "/" + process.env.REPOSITORY + "/releases/download/";
if (!url.startsWith(prefix)) process.exit(6);
const file = path.join(process.env.STATE, "store", url.slice(prefix.length));
if (!fs.existsSync(file)) { console.error("curl: (22) The requested URL returned error: 404"); process.exit(22); }
fs.copyFileSync(file, output);
`;

const bundleFiles = () => ({ [ARCHIVE]: BYTES, [CHECKSUM]: `${SUM}  ${ARCHIVE}\n` });

/**
 * Runs the step against a repository holding `refs` and `releases` (with `store`d uploads, by
 * tag), an artifact holding `bundle`, and a gh that fails any call naming `fail`.
 */
const runStep = (t, { refs = [], releases = [], store = {}, bundle = bundleFiles(), fail = "" } = {}) => {
  const dir = mkdtempSync(path.join(tmpdir(), "next-release-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  for (const sub of ["bin", "state", "workspace/bundle", "temp"]) mkdirSync(path.join(dir, sub), { recursive: true });
  for (const [name, content] of Object.entries(bundle))
    writeFileSync(path.join(dir, "workspace/bundle", name), content);
  const state = path.join(dir, "state");
  writeFileSync(path.join(state, "refs.json"), JSON.stringify(refs));
  writeFileSync(path.join(state, "releases.json"), JSON.stringify(releases));
  writeFileSync(path.join(state, "fail"), fail);
  for (const [tag, files] of Object.entries(store)) {
    mkdirSync(path.join(state, "store", tag), { recursive: true });
    for (const [name, content] of Object.entries(files))
      writeFileSync(path.join(state, "store", tag, name), content);
  }
  writeFileSync(path.join(dir, "bin", "gh"), GH, { mode: 0o755 });
  writeFileSync(path.join(dir, "bin", "curl"), CURL, { mode: 0o755 });
  const summary = path.join(dir, "summary");
  writeFileSync(summary, "");
  const result = spawnSync("bash", ["--noprofile", "--norc", "-e", "-c", step], {
    cwd: path.join(dir, "workspace"),
    encoding: "utf8",
    env: {
      PATH: `${path.join(dir, "bin")}:${process.env.PATH}`,
      STATE: state,
      REPOSITORY,
      SERVER_URL,
      VERSION,
      SHA,
      GITHUB_WORKSPACE: path.join(dir, "workspace"),
      GITHUB_STEP_SUMMARY: summary,
      TMPDIR: path.join(dir, "temp"),
    },
  });
  const called = path.join(state, "commands");
  const commands = (existsSync(called) ? readFileSync(called, "utf8") : "")
    .split("\n")
    .filter(Boolean)
    .map((line) => JSON.parse(line));
  const stored = (name) => {
    const file = path.join(state, "store", TAG, name);
    return existsSync(file) ? readFileSync(file, "utf8") : undefined;
  };
  return {
    status: result.status,
    log: result.stdout + result.stderr,
    commands,
    creates: commands.filter((args) => args[0] === "release" && args[1] === "create"),
    deletes: commands.filter((args) => args.includes("DELETE")),
    releases: JSON.parse(readFileSync(path.join(state, "releases.json"), "utf8")),
    refs: JSON.parse(readFileSync(path.join(state, "refs.json"), "utf8")),
    stored,
    summary: readFileSync(summary, "utf8"),
  };
};

const published = (assets = [ARCHIVE, CHECKSUM]) => ({ id: 7, tag_name: TAG, draft: false, assets });
const thisCommit = { ref: `refs/tags/${TAG}`, object: { type: "commit", sha: SHA } };

test("the step extracted is the whole release step", () => {
  assert.match(step, /^set -euo pipefail\n/);
  assert.match(step, /\} >> "\$GITHUB_STEP_SUMMARY"\s*$/);
});

test("a new version gets a prerelease at this commit with the bundle and its checksum", (t) => {
  const run = runStep(t);
  assert.equal(run.status, 0, run.log);
  assert.equal(run.creates.length, 1);
  const [create] = run.creates;
  assert.equal(create[2], TAG);
  assert.deepEqual(
    create.slice(3, 5).map((file) => path.basename(file)),
    [ARCHIVE, CHECKSUM],
  );
  for (const flag of ["--prerelease", "--latest=false"]) assert.ok(create.includes(flag), flag);
  assert.equal(create[create.indexOf("--target") + 1], SHA);
  assert.equal(create[create.indexOf("--repo") + 1], REPOSITORY);
  assert.match(create[create.indexOf("--notes") + 1], new RegExp(SUM));
  assert.equal(run.stored(ARCHIVE), BYTES);
  assert.deepEqual(run.refs, [thisCommit]);
  assert.match(run.summary, new RegExp(`${SERVER_URL}/${REPOSITORY}/releases/download/${TAG}/${ARCHIVE}`));
  assert.match(run.summary, new RegExp(SUM));
});

test("a release already published with both assets is a retry: nothing is written", (t) => {
  const run = runStep(t, {
    refs: [thisCommit],
    releases: [published()],
    store: { [TAG]: bundleFiles() },
  });
  assert.equal(run.status, 0, run.log);
  assert.deepEqual(run.creates, []);
  assert.deepEqual(run.deletes, []);
  assert.match(run.log, /a retry changes nothing/);
});

test("a published release missing an asset is never patched", (t) => {
  const run = runStep(t, {
    refs: [thisCommit],
    releases: [published([ARCHIVE])],
    store: { [TAG]: { [ARCHIVE]: BYTES } },
  });
  assert.equal(run.status, 1, run.log);
  assert.match(run.log, /is published without sealant-vmd-darwin-arm64\.tar\.gz\.sha256; cut a new version/);
  assert.deepEqual(run.creates, []);
});

test("a draft an earlier attempt left is deleted, then the release is created", (t) => {
  const run = runStep(t, {
    releases: [{ id: 3, tag_name: TAG, draft: true, assets: [ARCHIVE] }, { id: 4, tag_name: "v0.1.0", draft: false, assets: [] }],
  });
  assert.equal(run.status, 0, run.log);
  assert.equal(run.deletes.length, 1);
  assert.match(run.deletes[0].at(-1), /\/releases\/3$/);
  assert.equal(run.creates.length, 1);
  assert.deepEqual(
    run.releases.map(({ id, tag_name: tag }) => [id, tag]),
    [
      [4, "v0.1.0"],
      [101, TAG],
    ],
  );
});

test("a tag at another commit is refused before anything is written", (t) => {
  for (const object of [
    { type: "commit", sha: OTHER_SHA },
    { type: "tag", sha: SHA },
  ]) {
    const run = runStep(t, { refs: [{ ref: `refs/tags/${TAG}`, object }] });
    assert.equal(run.status, 1, run.log);
    assert.match(run.log, new RegExp(`${TAG} already names ${object.type} ${object.sha}, not commit ${SHA}`));
    assert.deepEqual(run.creates, []);
    assert.deepEqual(run.deletes, []);
  }
});

test("the tag at this commit without a release, or a longer tag it prefixes, gets the release", (t) => {
  for (const refs of [[thisCommit], [{ ref: `refs/tags/${TAG}5`, object: { type: "commit", sha: OTHER_SHA } }]]) {
    const run = runStep(t, { refs });
    assert.equal(run.status, 0, run.log);
    assert.equal(run.creates.length, 1);
  }
});

test("an artifact that is not exactly the bundle and its checksum is refused before GitHub is read", (t) => {
  for (const [label, bundle, message] of [
    ["an extra file", { ...bundleFiles(), "evil.sh": "x" }, /holds more than the bundle and its checksum: evil\.sh/],
    ["no checksum", { [ARCHIVE]: BYTES }, /\.sha256 is missing from the artifact/],
    ["no archive", { [CHECKSUM]: `${SUM}  ${ARCHIVE}\n` }, /tar\.gz is missing from the artifact/],
    ["a checksum of other bytes", { [ARCHIVE]: "other bytes", [CHECKSUM]: `${SUM}  ${ARCHIVE}\n` }, /does not hold the archive's SHA-256/],
    ["a checksum naming another file", { [ARCHIVE]: BYTES, [CHECKSUM]: `${SUM}  other.tar.gz\n` }, /does not hold the archive's SHA-256/],
  ]) {
    const run = runStep(t, { bundle });
    assert.equal(run.status, 1, `${label}: ${run.log}`);
    assert.match(run.log, message, label);
    assert.deepEqual(run.commands, [], label);
  }
});

test("a failed read stops the job before anything is written", (t) => {
  for (const fail of ["matching-refs", "releases?per_page"]) {
    const run = runStep(t, { fail });
    assert.notEqual(run.status, 0, `${fail}: ${run.log}`);
    assert.deepEqual(run.creates, [], fail);
  }
});

test("a public download that is not this run's bundle fails the job", (t) => {
  const run = runStep(t, {
    refs: [thisCommit],
    releases: [published()],
    store: { [TAG]: { [ARCHIVE]: "an older bundle", [CHECKSUM]: `${SUM}  ${ARCHIVE}\n` } },
  });
  assert.equal(run.status, 1, run.log);
  assert.match(run.log, /releases\/download\/v1\.2\.3-next\.4\/sealant-vmd-darwin-arm64\.tar\.gz is not the bundle this run built/);
});
