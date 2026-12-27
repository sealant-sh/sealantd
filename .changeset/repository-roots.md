---
"@sealant/runtime-protocol": minor
"@sealant/runtime-client": minor
---

sealantd captures each repository of a session as a root of its own, so a workspace can hold several repositories that are each saved, restored, checkpointed and leased separately.

- `plan.get` can answer `repositories`: `{ name, path, worktree_id, epoch, head, get_urls, existing, remotes }`, at `<working directory>/<name>` or `<workspace root>/repos/<name>`. The daemon lists `repositories` in the request's `manifest_features`; answer them only to a daemon that does. A plan without them behaves as before.
- With repositories under the working directory, the working directory itself need not be a Git repository. Its own files are captured, and the repositories' are not.
- `capture.replan` brings in a repository the session gained while it runs: it restores the head into an empty path, or adopts the repository found there and stages a checkpoint of it. `CaptureReplanned.repositories` says what happened to each, with an error code such as `not_a_repository` for one that failed; the others and the main root are unaffected.
- `capture.now` and `capture.flush` cover every root. `CaptureStatusReport.roots` holds each root's own status, `pending`, `pendingBulk`, `pendingBytes` and `stagedBytes` are summed over them, and `complete` is true only when every root is complete. `CaptureStaged.repositories` holds each repository's capture.
- A `capture.replan` on a running session no longer removes files that are newer than the last registered capture.
