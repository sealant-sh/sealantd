//! `sealantd capabilities --json` prints, without booting, what a booted daemon reports in
//! `runtime.getCapabilities`: an image build records it, and Mend decides the per-person layout
//! from it before any executor starts (its ADR 0016).

use std::process::Stdio;
use std::time::Duration;

use sealant_control::{read_frame, write_frame};
use sealant_process::CommandGateExt;
use sealant_protocol::{
    ClientMessage, Command, CommandResult, ControlRequest, RequestId, ResponseOutcome,
    ServerMessage,
};

const MAX: u32 = 8 * 1024 * 1024;

#[tokio::test]
async fn the_offline_report_is_the_booted_one() {
    let exe = env!("CARGO_BIN_EXE_sealantd");
    let offline = std::process::Command::new(exe)
        .args(["capabilities", "--json"])
        .env_clear()
        .stdin(Stdio::null())
        .output_gated()
        .expect("run sealantd capabilities");
    assert!(offline.status.success());
    // The exact shape sealant's image probe parses (sealant#327 reads `supports`): one line, these
    // keys in this order, nothing else. A change here is a change to that contract.
    let printed = String::from_utf8(offline.stdout.clone()).unwrap();
    assert_eq!(
        printed,
        format!(
            "{{\"schemaVersion\":{},\"daemonVersion\":\"{}\",\"os\":\"{}\",\"arch\":\"{}\",\
             \"supports\":[\"channel.output-window.v1\",\"dotfiles.user\",\"events.lagged.v1\",\"events.live-ack.v1\",\
             \"events.mute.v1\",\"events.spool-ack.v1\",\"events.spool-replay.v1\",\"exec.attach-stderr.v1\",\"exec.attach-stdin-window.v1\",\"exec.attach-stdin.v1\",\"exec.user\",\"forward.owner\",\"process.secret-env.v1\",\"restore.owner_map\",\
             \"session.pace-output.v1\",\"sftp.user\"]}}\n",
            sealant_protocol::SCHEMA_VERSION,
            env!("CARGO_PKG_VERSION"),
            std::env::consts::OS,
            std::env::consts::ARCH,
        )
    );
    let offline: serde_json::Value =
        serde_json::from_slice(&offline.stdout).expect("one JSON object");

    // Booted the way a workspace boots: spooling events, so it can replay them.
    let spool = tempfile::tempdir().expect("tmp");
    let (mut child, _spawned) = sealant_process::spawn::spawn_tokio(
        tokio::process::Command::new(exe)
            .args(["--stdio", "--log-level", "off", "--workspace"])
            .arg(std::env::temp_dir())
            .arg("--spool-dir")
            .arg(spool.path())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true),
    )
    .expect("spawn sealantd");
    let mut stdin = child.stdin.take().expect("stdin");
    let mut stdout = child.stdout.take().expect("stdout");
    let body = sealant_protocol::encode_client(&ClientMessage::Request(ControlRequest::new(
        RequestId::new("caps"),
        Command::RuntimeGetCapabilities,
    )));
    write_frame(&mut stdin, &body, MAX).await.expect("write");
    let booted = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let body = read_frame(&mut stdout, MAX).await.unwrap().unwrap();
            if let ServerMessage::Response(r) = sealant_protocol::decode_server(&body).unwrap()
                && let ResponseOutcome::Ok {
                    result: Some(CommandResult::Capabilities(c)),
                } = r.outcome
            {
                return c;
            }
        }
    })
    .await
    .expect("capabilities answered");

    let supports: Vec<String> = serde_json::from_value(offline["supports"].clone()).unwrap();
    assert_eq!(supports, booted.supports);
    for name in [
        "events.lagged.v1",
        "events.live-ack.v1",
        "events.spool-ack.v1",
        "events.spool-replay.v1",
        "exec.attach-stderr.v1",
        "channel.output-window.v1",
        "events.mute.v1",
        "exec.attach-stdin-window.v1",
        "exec.attach-stdin.v1",
        "exec.user",
        "dotfiles.user",
        "forward.owner",
        "process.secret-env.v1",
        "restore.owner_map",
        "session.pace-output.v1",
        "sftp.user",
    ] {
        assert!(supports.iter().any(|s| s == name), "{name} missing");
    }
    assert_eq!(offline["daemonVersion"], booted.daemon_version);
    assert_eq!(offline["schemaVersion"], booted.schema_version);
    assert_eq!(offline["os"], booted.os);
    assert_eq!(offline["arch"], booted.arch);

    // One name per line without `--json`.
    let lines = std::process::Command::new(exe)
        .arg("capabilities")
        .stdin(Stdio::null())
        .output_gated()
        .expect("run sealantd capabilities");
    assert_eq!(
        String::from_utf8_lossy(&lines.stdout)
            .lines()
            .collect::<Vec<_>>(),
        booted.supports
    );
}
