# Repository roots: one capture engine per repository a session holds

Status: accepted 2026-12-27, with the amendment below (a main root that is no repository). Built in
SLNT-1767. Cross-repo: Mend ADR 0011 (repositories in a session: the product decision, the interim
that shipped without this change, and the Mend half of the capture channel; numbered 0010 when this
was proposed) and Mend ADR 0032 (multi-repo projects). Amends ADR-0015 ("Capture format", "Ports and
crate layout", "Lifecycle").

Where the amendment and the text above it differ, the amendment holds.

## Context

A Mend session works in one worktree, materialised at `/workspace/repo`, the daemon's working
directory and its only capture root (`CaptureConfig.root`, `boot/config.rs`
`DEFAULT_WORKING_DIRECTORY`). Mend now lets a session add any other project of its store as a
**repository**: a worktree of that project at `/workspace/repos/<name>`, on a branch of its own for
the session, with its own change, checkpoints and landing on Mend's side (Mend ADR 0010).

Today nothing outside the root is listed, watched or restored. The manifest holds one git section
and one workspace root (`manifest.rs` `Sections`), the git class packs the repository at the root,
and a nested repository under the root travels as plain files in the workspace class, kept out of
the root's tree by `:(exclude)` pathspecs (`gitpack.rs` `nested_repositories`,
`tests/nested_repos.rs`). Mend's shipped interim uses exactly that: it clones the sibling at
`/workspace/repo/.mend/repos/<name>` and links `/workspace/repos/<name>` to it, so the sibling is
saved and restored with the main worktree, and nothing of its own reaches Mend's store as git
packs. The consequence on Mend's side: the sibling's chain stays at capture 0, so Mend cannot diff,
checkpoint or land it from the store.

`sources` (`boot/sources.rs`) do not serve this: a source is a read-only archive under
`/workspace`, capped at 64 MiB, re-extracted at every replan, with nothing travelling back.

## Decision

### A repository is a root of its own, under its own worktree identity

The daemon runs **one capture engine per repository root**, beside the one for `/workspace/repo`.
Each engine has its own `CaptureConfig` (`root = /workspace/repos/<name>`, its own staging dir
under that root, the same `bulk_dirs`), its own `worktree_id` and `epoch`, and registers its own
captures through the same registrar routes under its own identity. The harness home belongs to the
main engine only; a repository engine captures no `harness/` child. The lease is per worktree on
Mend's side (Mend ADR 0002 "The key is the worktree"), so the executor holds one lease per
repository and heartbeats each.

Nothing in the manifest format changes for a single root: a repository's manifests are ordinary
manifests of its own worktree id. What changes is that one executor registers under several
worktree ids, which Mend's channel admits for the session's repositories (today it answers 409
`wrong-worktree` to any id but the main one).

### `plan.get` names the repositories

`PlanGetResponse` gains `repositories: Vec<PlanRepository>`:

```rust
pub struct PlanRepository {
    /// The directory name.
    pub name: String,
    /// Absolute path of the root: /workspace/repos/<name>, or /workspace/repo/<name> (amendment).
    pub path: String,
    pub worktree_id: String,
    pub epoch: u64,
    /// The chain head to materialise from; None at capture 0 with nothing registered yet.
    pub head: Option<HeadInfo>,
    pub get_urls: BTreeMap<String, String>,
    /// How this executor was told to treat a directory already at `path` (see "Adopt").
    pub existing: ExistingRoot, // `materialise` | `adopt`
    /// Remotes the repository should have, as the plan's own `remotes` (amendment).
    pub remotes: Vec<PlanRemote>,
}
```

The main worktree's fields stay where they are. An older daemon ignores the field and captures
`/workspace/repo` alone, which is the interim Mend ships today; so the field is advertised through
`manifest_features` as `repositories`, and a daemon that reports the feature is one Mend may ask
to carry roots. Mend's `plan.get` lists repositories only to a daemon that reports it.

### Boot, pickup and replan

- **Boot and pickup.** After the main root is materialised, each listed repository is materialised
  from its own head into its path, exactly as the main worktree is: git class into a repository
  with `.git/index` protected, workspace class into `tree/`, bulk by platform. Then its engine
  starts, its lease is claimed by the same executor (Mend claims every repository's lease at the
  same launch and answers each `plan.get` under its own worktree id), and watching begins.
- **Replan.** `capture.replan` re-reads the plan. A repository in the answer that has no engine yet
  is brought in without restarting anything else: materialised when its path is empty, **adopted**
  when the path already holds a repository (below). A repository that disappears from the answer
  is left on disk and its engine stopped; Mend never asks that today.
- **Adopt.** `mend repo add` while the session runs clones the sibling inside the workspace (Mend
  does this through the workspace's own git transport) and then asks for a replan. The daemon finds
  a repository at `path` with no engine: it takes an immediate `checkpoint` snapshot of what is
  there and registers it as the chain's first capture under this executor's epoch, so Mend's store
  holds the sibling from the moment it exists. The same path serves the one-time move from Mend's
  interim: Mend moves `/workspace/repo/.mend/repos/<name>` to `/workspace/repos/<name>` and asks
  for a replan. A path that holds something that is not a git repository fails the adopt with
  `not_a_repository` and the main engine is unaffected.

### Snaps, flushes and the final flush

Each engine snaps on its own cadence and ships through the shared uploader; the byte quota stays
per session on Mend's side. A `flush` (suspend or final) runs every engine's flush and answers
`complete` only when every one is complete; `pending` counts and `pending_bytes` are summed across
engines and also reported per root, so Mend's `stopping · saving · N left` can name the root that
is behind. A final flush quiesces processes once, then snaps every root. Fenced or refused answers
are per engine: a repository whose lease was lost pauses nothing in the main root, and the status
names which root is fenced.

### What stays the same

- The main root's `nested_repositories` exclusion stays: a repository under `/workspace/repos/` is
  not under the main root, so the main engine never sees it. A sibling that is still nested inside
  the main root (the interim) is carried as it is today until Mend moves it.
- The workspace class carries no `harness/` for a repository root; `HARNESS_CREDENTIALS` therefore
  never applies there.
- `sources` and binds (ADR-0014) are untouched. A repository is neither.
- The capture format is unchanged per manifest; only `manifest_features` grows.

## Amendment, 2026-12-27: a main root that is no repository

Mend ADR 0032 makes several repositories one project. Its workspace has `/workspace/repo` as a plain
directory holding one directory per repository, `/workspace/repo/<name>`, and the harness starts in
`/workspace/repo`. Mend writes `AGENTS.md` (and a `CLAUDE.md` link) there, and the agent may write
beside the repositories. Those files belong to no repository, and must be saved too.

### Two places for a repository

`PlanRepository.path` is `/workspace/repo/<name>` for a repository of the project, or
`/workspace/repos/<name>` for a project added to the session (Mend ADR 0011). Nothing else is
accepted: what is under a repository's path is swept to its head. A path anywhere else, a path or a
worktree id named twice, or a `sources` entry inside a repository is a control-plane bug, and a boot
refuses the plan before it writes anything.

### The plain root

- **When.** The main root is plain when its head is a plain root's capture. With no head yet, it is
  plain when the plan names a repository under it. A plan with no such repository gives a Git
  repository at `/workspace/repo`, as before.
- **What it captures.** The git section names nothing: `packs: []`, `refs: {}`, `head: ""`, no trees.
  Every file under the root is in the workspace class at `tree/<path>`, with its mode and mtime in the
  dir objects. Bulk directories are in the bulk class, as in a repository. There is no ignore rule and
  no worktree metadata overlay, since the overlay describes a git tree. The manifest format does not
  change, and Mend already reads such a section: it verifies as one that restores nothing.
- **What it leaves alone.** Every repository under it. The main engine does not list, watch, restore
  or sweep those paths. That holds for a main root that is a repository too, and for a head from
  before one of the paths was a repository. A path the plan names that holds something other than a
  repository stays the main root's, so what is there is still saved.
- **A `.git` someone makes at the plain root** is files like any other.
- **The two kinds don't mix on one disk.** A re-plan that would make a plain root of a disk with a
  repository at `/workspace/repo` is refused (`root-is-a-repository`), with nothing written. A standby
  for a multi-repository project therefore has to be planned with its `repositories` from its first
  boot.
- **A final snap still refuses what it can't bring back.** On a plain root that includes a linked
  worktree made beside a repository (`git worktree add ../fix` in `/workspace/repo/api`), whose index
  and `HEAD` live in that repository, and a file hardlinked between the workspace and the bulk class.
  The final flush is incomplete and names them.

### The `repositories` feature

The daemon lists `repositories` in the request's `manifest_features`. Mend plans repositories, and
hands out a plain head, only to a daemon that lists it. It isn't a feature a store has to list back:
one that doesn't plans no repositories, and nothing it is sent changes. So a daemon with this change
works against a Mend without it.

### Boot, re-plan and recovery

- **One path.** The main root and every repository come up through the same code: resume the disk when
  its own staging continues the chain, adopt it, or materialise the head.
- **`existing`** decides about a repository no engine captured. `adopt` keeps the disk, takes a
  `checkpoint` at once and continues the chain from the plan's head, or starts it when there is none.
  `materialise` brings the disk to the head, as a boot does to the main root. An empty path gets the
  head either way.
- **`remotes`.** A repository built from capture 0 has no `origin`, just as the main one hasn't. The
  plan names each repository's remotes, and they are set by the same rule.
- **A re-plan never takes the session's work back.** Under the identity an executor already holds,
  only that executor moves the chain. A head behind its newest capture is its own past, so the root is
  left as it is. Before, a re-plan that found captures still to ship materialised the older head over
  the live disk, which removed every file made since. Nothing hit it, because only an unclaimed
  standby was ever re-planned.
- **Failures.** At a re-plan each repository's outcome is in the answer's `repositories`:
  `unchanged`, `materialised`, `adopted`, `resumed`, `stopped`, or `failed` with an `error_code`
  (`not_a_repository`, `invalid_repository`, `store_unfit`, `restore_failed`, `snapshot_failed`). None
  fails the command or another root. At a boot, a repository whose head can't be restored fails the
  boot, since a harness must not start on part of the project. A path that is `not_a_repository`
  doesn't. A recovery boot saves every root it can and is incomplete (`unavailable`) while it can't
  resume one that may hold work.

### Answers

- `capture.now` snaps every root at once, so a checkpoint is of all the repositories at one moment.
  Both flushes run on every root at once, each within the deadline.
- `capture.status` and a flush's answer list each root's own status in `roots`, the main root first,
  when the session holds repositories. At the top level `pending`, `pending_bulk`, `pending_bytes` and
  `staged_bytes` are sums; `refused`, `bulk_building` and `repairing` hold for any root; `complete`
  needs every root. The rest is the main root's.
- A root whose lease is lost stops shipping. Only the main root's pauses the harness.
- A final flush stops the writers once. Each root takes its census of leftover processes while no
  other root's engine runs, since another root's `git` would read as a writer still alive.

## Consequences

- Mend's review, checkpoints and landing work for a sibling exactly as for the main worktree, from
  verified git packs in the store, the day this lands: the sibling is a worktree with a chain.
- One executor heartbeats N leases and ships N chains; a byte quota that is per session must be
  shared across them on Mend's side, which it already is (per `upload.urls` call and per session).
- A pickup materialises N roots before the harness starts; cold start grows by the siblings' size.
  Mend already keeps the dependency cache per project, so a sibling's `node_modules` comes from
  its own project's cache.
- An old daemon on a new Mend keeps the interim: nothing breaks, Mend reads the missing feature and
  keeps nesting.
- The move from nested to own happens once per session and only when a capable daemon boots it;
  Mend drives it and records which it is (`capture: nested | own` on its row).

## Alternatives considered

- **One manifest with several git sections.** Changes the fixed format for every reader, couples
  N roots' failure modes into one register, and gives Mend a capture that is not a worktree's.
  Rejected: a repository is a worktree, so it gets a chain.
- **Make `/workspace` the root.** `/workspace/repo` becomes a nested repository carried as files,
  every `sources` path is refused (they must sit outside the worktree), and the harness home moves
  under the root. Rejected.
- **Carry the sibling as a nested repository for good** (the interim). Saved and restored, but
  Mend holds it as chunked files, not git packs: no diff, checkpoint or landing from the store, and
  every sibling commit re-chunks `.git/objects`. Kept only until this lands.
- **A `sources` entry per sibling.** Read-only, capped, nothing travels back. Not a worktree.

## Questions settled

1. **inotify budget.** The engines share one budget (`WatchLedger`), first come, first served. The
   main root starts first, so a large repository polls rather than push the main root to polling.
2. **A repository the plan no longer names.** Its engine stops and the directory stays. Under
   `/workspace/repo` its files become the main root's to save again. What it had staged and not
   shipped stays on the disk. Mend still has no verb that asks for this.
3. **The adopt snapshot's kind** is `checkpoint`. A chain that began from an executor's disk has no
   parent and that kind at its first capture, which tells it apart without a new one.
