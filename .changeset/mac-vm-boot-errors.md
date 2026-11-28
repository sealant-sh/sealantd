---
"@sealant/runtime-protocol": patch
---

On Apple Silicon (`--vmm-backend mac-vmd`), the VM runner's log now says why a workspace failed to boot. It logs the guest's kernel and `sealantd` console at `info`, as on Linux. `sealant-vz-worker` now reports a failed disk check, a locked data disk, a failed disk attachment and an invalid VM configuration to the runner, with the reason, before it exits; before, the runner saw only the link close. If the worker exits without reporting, the runner logs an error that names sealant-vmd's log (`~/Library/Logs/Mend/sealant-vmd-<install-id>.log`). The runner also warns when it can't reach `capture.sock` or `session.sock` for the guest.
