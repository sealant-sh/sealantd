//! `sealant-vmd`: stateless per-installation macOS launcher for Apple `Virtualization.framework`
//! microVMs (`macos-workspace-isolation-architecture.md` §§3–6).
//!
//! `sealant-vmd` binds strictly to `127.0.0.1:<port>`, authenticates `sealant-vm-runner`, validates
//! disk paths under the installation's `vm/<installId>/` root, checks exclusive `flock` on
//! `data.img`, spawns one `sealant-vz-worker` per VM in its own session (`setsid`), hands off the
//! upgraded TCP socket FD directly as FD `3`, and immediately closes its own copy so `sealant-vmd`
//! stays 100% out of the live data path.
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]

pub mod disk;
pub mod selftest;
pub mod server;
pub mod sys;

/// The version this build reports on `/v1/health` and `--version`: `SEALANT_VMD_VERSION` at build
/// time (`scripts/build-macos-vmd.sh --version` sets it to the release's version), else the crate's
/// own, which is the workspace's `0.0.0` for a local build.
pub const VERSION: &str = resolve_version(option_env!("SEALANT_VMD_VERSION"));

/// `stamped` when the build set it to something, else the crate's version.
const fn resolve_version(stamped: Option<&'static str>) -> &'static str {
    match stamped {
        Some(version) if !version.is_empty() => version,
        _ => env!("CARGO_PKG_VERSION"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_stamped_version_wins_over_the_crate_version() {
        assert_eq!(resolve_version(Some("0.21.0-next.223")), "0.21.0-next.223");
    }

    #[test]
    fn an_unset_or_empty_stamp_falls_back_to_the_crate_version() {
        assert_eq!(resolve_version(None), env!("CARGO_PKG_VERSION"));
        assert_eq!(resolve_version(Some("")), env!("CARGO_PKG_VERSION"));
    }

    #[test]
    fn the_reported_version_is_the_build_stamp_or_the_crate_version() {
        let expected = option_env!("SEALANT_VMD_VERSION")
            .filter(|version| !version.is_empty())
            .unwrap_or(env!("CARGO_PKG_VERSION"));
        assert_eq!(VERSION, expected);
    }
}
