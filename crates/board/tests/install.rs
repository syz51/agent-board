//! `board install`: merging into existing runtime settings and printing service files.

mod common;

use common::*;
use serde_json::{Value, json};

#[test]
fn install_claude_merges_into_existing_settings_without_losing_keys() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("board-home");
    let settings = dir.path().join("settings.json");
    let claude_json = dir.path().join("claude.json");
    std::fs::write(
        &settings,
        json!({
            "model": "opus",
            "permissions": {"allow": ["Bash(git status)"]},
            "hooks": {
                "Stop": [{"hooks": [{"type": "command", "command": "afplay done.aiff"}]}],
                "PreToolUse": [{"matcher": "Bash", "hooks": [{"type": "command", "command": "guard.sh"}]}],
                "SessionStart": [{"hooks": [{"type": "command", "command": "/old/path/board hook session-start --runtime claude"}]}]
            }
        })
        .to_string(),
    )
    .unwrap();
    std::fs::write(
        &claude_json,
        json!({"numStartups": 3, "mcpServers": {"other": {"type": "stdio", "command": "x"}}})
            .to_string(),
    )
    .unwrap();
    let args = [
        "install",
        "claude",
        "--bin",
        "/opt/bin/board",
        "--write",
        settings.to_str().unwrap(),
        "--mcp-config",
        claude_json.to_str().unwrap(),
    ];
    let out = board(&home, dir.path(), &[], &args, "");
    assert!(out.status.success(), "{}", stderr(&out));
    let first = std::fs::read_to_string(&settings).unwrap();
    let out = board(&home, dir.path(), &[], &args, "");
    assert!(out.status.success());
    assert_eq!(
        std::fs::read_to_string(&settings).unwrap(),
        first,
        "idempotent"
    );

    let v: Value = serde_json::from_str(&first).unwrap();
    assert_eq!(v["model"], "opus");
    assert_eq!(v["permissions"]["allow"][0], "Bash(git status)");
    assert_eq!(
        v["hooks"]["PreToolUse"][0]["hooks"][0]["command"],
        "guard.sh"
    );
    let pre = v["hooks"]["PreToolUse"].as_array().unwrap();
    assert_eq!(pre.len(), 3, "the user's hook is kept: {pre:?}");
    assert_eq!(pre[1]["matcher"], "Bash");
    // The launch check of paused boards and the device limit, with time for T3 to list the threads.
    assert_eq!(
        pre[2]["matcher"],
        "Agent|mcp__.*__(delegate_task|t3_thread_launch|create_threads)"
    );
    assert_eq!(pre[2]["hooks"][0]["timeout"], 10);
    for entry in &pre[1..] {
        assert_eq!(
            entry["hooks"][0]["command"],
            "/opt/bin/board hook pre-tool-use --runtime claude"
        );
    }
    let stop = v["hooks"]["Stop"].as_array().unwrap();
    assert_eq!(stop.len(), 2);
    assert_eq!(stop[0]["hooks"][0]["command"], "afplay done.aiff");
    assert_eq!(
        stop[1]["hooks"][0]["command"],
        "/opt/bin/board hook stop --runtime claude"
    );
    let start = v["hooks"]["SessionStart"].as_array().unwrap();
    assert_eq!(start.len(), 1, "the old board entry is replaced: {start:?}");
    assert_eq!(start[0]["matcher"], "startup|resume|clear|compact");
    for (event, matcher) in [
        ("PostToolUse", Some("*")),
        ("PostToolUseFailure", Some("Bash")),
        ("StopFailure", Some("rate_limit")),
        ("PreCompact", Some("manual|auto")),
        ("UserPromptSubmit", None),
        ("SessionEnd", None),
    ] {
        let group = &v["hooks"][event][0];
        assert_eq!(group["matcher"].as_str(), matcher, "{event}");
        assert!(
            group["hooks"][0]["command"]
                .as_str()
                .unwrap()
                .contains("--runtime claude")
        );
    }

    let mcp: Value = serde_json::from_str(&std::fs::read_to_string(&claude_json).unwrap()).unwrap();
    assert_eq!(mcp["numStartups"], 3);
    assert_eq!(mcp["mcpServers"]["other"]["command"], "x");
    assert_eq!(
        mcp["mcpServers"]["board"],
        json!({"type": "stdio", "command": "/opt/bin/board", "args": ["mcp"]})
    );
}

#[test]
fn install_claude_prints_without_write() {
    let dir = tempfile::tempdir().unwrap();
    let out = board(
        &dir.path().join("h"),
        dir.path(),
        &[],
        &["install", "claude", "--bin", "/opt/bin/board"],
        "",
    );
    let text = stdout(&out);
    assert!(text.contains("\"/opt/bin/board hook user-prompt-submit --runtime claude\""));
    assert!(text.contains("claude mcp add --scope user board -- /opt/bin/board mcp"));
}

#[test]
fn install_codex_writes_hooks_and_prints_the_mcp_snippet() {
    let dir = tempfile::tempdir().unwrap();
    let hooks = dir.path().join("hooks.json");
    std::fs::write(
        &hooks,
        json!({"description": "mine", "hooks": {}}).to_string(),
    )
    .unwrap();
    let out = board(
        &dir.path().join("h"),
        dir.path(),
        &[],
        &[
            "install",
            "codex",
            "--bin",
            "/opt/bin/board",
            "--write",
            hooks.to_str().unwrap(),
        ],
        "",
    );
    assert!(out.status.success(), "{}", stderr(&out));
    let v: Value = serde_json::from_str(&std::fs::read_to_string(&hooks).unwrap()).unwrap();
    assert_eq!(v["description"], "mine");
    assert!(
        v["hooks"].get("StopFailure").is_none(),
        "Codex has no StopFailure"
    );
    assert_eq!(v["hooks"]["SessionEnd"][0]["hooks"][0]["timeout"], 3);
    assert_eq!(v["hooks"]["PreToolUse"][0]["matcher"], "Bash");
    assert_eq!(
        v["hooks"]["SessionStart"][0]["matcher"],
        "startup|resume|clear|compact|fork"
    );
    let text = stdout(&out);
    assert!(text.contains("[mcp_servers.board]"));
    assert!(text.contains("env_vars = [\"T3CODE_THREAD_ID\"]"));
}

#[test]
fn service_files_print_for_launchd_and_systemd() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("h");
    let out = board(
        &home,
        dir.path(),
        &[],
        &["install", "launchd", "--bin", "/opt/bin/board"],
        "",
    );
    let plist = stdout(&out);
    assert!(plist.contains("<string>dev.agent-board.watch</string>"));
    assert!(plist.contains("<string>/opt/bin/board</string>\n    <string>watch</string>"));
    assert!(
        plist.contains(
            "<key>SoftResourceLimits</key>\n  <dict>\n    <key>NumberOfFiles</key>\n    <integer>8192</integer>\n  </dict>"
        ),
        "launchd plist missing SoftResourceLimits/NumberOfFiles >= 8192:\n{plist}"
    );
    #[cfg(target_os = "macos")]
    {
        use std::io::Write as _;
        let mut child = std::process::Command::new("/usr/bin/plutil")
            .args(["-lint", "-"])
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .expect("spawn plutil");
        child
            .stdin
            .take()
            .unwrap()
            .write_all(plist.as_bytes())
            .unwrap();
        let lint = child.wait_with_output().unwrap();
        assert!(
            lint.status.success(),
            "plutil -lint rejected generated plist: {}",
            String::from_utf8_lossy(&lint.stderr)
        );
    }
    let plist_path = plist
        .split_once("<key>PATH</key>\n    <string>")
        .and_then(|(_, rest)| rest.split_once("</string>"))
        .map(|(path, _)| path)
        .expect("launchd plist should contain a PATH entry");
    let plist_dirs: Vec<&str> = plist_path.split(':').collect();
    assert!(
        plist_dirs.ends_with(&[
            "/opt/homebrew/bin",
            "/usr/local/bin",
            "/usr/bin",
            "/bin",
            "/usr/sbin",
            "/sbin",
        ]),
        "launchd PATH missing standard system directories: {plist_path}"
    );
    let unit_path = dir.path().join("unit.service");
    let out = board(
        &home,
        dir.path(),
        &[],
        &[
            "install",
            "systemd",
            "--bin",
            "/opt/bin/board",
            "--write",
            unit_path.to_str().unwrap(),
        ],
        "",
    );
    assert!(out.status.success(), "{}", stderr(&out));
    let unit = std::fs::read_to_string(unit_path).unwrap();
    assert!(unit.contains("ExecStart=\"/opt/bin/board\" watch"));
    assert!(unit.contains("LimitNOFILE=8192"));
    assert!(unit.contains("Restart=always"));
    let unit_path_env = unit
        .lines()
        .find_map(|line| {
            line.strip_prefix("Environment=\"PATH=")
                .and_then(|rest| rest.strip_suffix('"'))
        })
        .expect("systemd unit should contain a PATH environment entry");
    let unit_dirs: Vec<&str> = unit_path_env.split(':').collect();
    assert!(
        unit_dirs.ends_with(&[
            "/opt/homebrew/bin",
            "/usr/local/bin",
            "/usr/bin",
            "/bin",
            "/usr/sbin",
            "/sbin",
        ]),
        "systemd PATH missing standard system directories: {unit_path_env}"
    );
}

#[cfg(unix)]
#[test]
fn install_claude_keeps_file_modes_and_links() {
    use std::os::unix::fs::{PermissionsExt as _, symlink};

    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("board-home");
    let mode = |p: &std::path::Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;

    // settings.json is a relative link into a dotfiles checkout; ~/.claude.json is private.
    let dotfiles = dir.path().join("dotfiles/claude");
    std::fs::create_dir_all(&dotfiles).unwrap();
    let real_settings = dotfiles.join("settings.json");
    std::fs::write(&real_settings, r#"{"model": "opus"}"#).unwrap();
    std::fs::set_permissions(&real_settings, std::fs::Permissions::from_mode(0o640)).unwrap();
    let claude_dir = dir.path().join(".claude");
    std::fs::create_dir_all(&claude_dir).unwrap();
    let settings = claude_dir.join("settings.json");
    symlink("../dotfiles/claude/settings.json", &settings).unwrap();
    let claude_json = dir.path().join("claude.json");
    std::fs::write(
        &claude_json,
        r#"{"oauthAccount": {"emailAddress": "user@example.com"}}"#,
    )
    .unwrap();
    std::fs::set_permissions(&claude_json, std::fs::Permissions::from_mode(0o600)).unwrap();

    let args = [
        "install",
        "claude",
        "--bin",
        "/opt/bin/board",
        "--write",
        settings.to_str().unwrap(),
        "--mcp-config",
        claude_json.to_str().unwrap(),
    ];
    let out = board(&home, dir.path(), &[], &args, "");
    assert!(out.status.success(), "{}", stderr(&out));

    assert!(
        std::fs::symlink_metadata(&settings)
            .unwrap()
            .file_type()
            .is_symlink(),
        "the settings link is kept"
    );
    let v: Value = serde_json::from_str(&std::fs::read_to_string(&real_settings).unwrap()).unwrap();
    assert_eq!(v["model"], "opus");
    assert!(
        v["hooks"]["Stop"].is_array(),
        "the link target got the hooks"
    );
    assert_eq!(mode(&real_settings), 0o640);
    assert_eq!(mode(&claude_json), 0o600);
    let v: Value = serde_json::from_str(&std::fs::read_to_string(&claude_json).unwrap()).unwrap();
    assert_eq!(v["mcpServers"]["board"]["command"], "/opt/bin/board");
    assert_eq!(v["oauthAccount"]["emailAddress"], "user@example.com");

    // A settings file hard-linked from a dotfiles checkout stays one file under both names.
    let linked_dir = dir.path().join("hard");
    std::fs::create_dir_all(&linked_dir).unwrap();
    let original = linked_dir.join("dotfiles-settings.json");
    std::fs::write(&original, r#"{"model": "opus"}"#).unwrap();
    std::fs::set_permissions(&original, std::fs::Permissions::from_mode(0o644)).unwrap();
    let hard = linked_dir.join("settings.json");
    std::fs::hard_link(&original, &hard).unwrap();
    let args = [
        "install",
        "claude",
        "--bin",
        "/opt/bin/board",
        "--write",
        hard.to_str().unwrap(),
        "--mcp-config",
        claude_json.to_str().unwrap(),
    ];
    let out = board(&home, dir.path(), &[], &args, "");
    assert!(out.status.success(), "{}", stderr(&out));
    {
        use std::os::unix::fs::MetadataExt as _;
        let (a, b) = (
            std::fs::metadata(&original).unwrap(),
            std::fs::metadata(&hard).unwrap(),
        );
        assert_eq!(a.ino(), b.ino(), "the hard link is kept");
        assert_eq!(a.nlink(), 2);
    }
    let v: Value = serde_json::from_str(&std::fs::read_to_string(&original).unwrap()).unwrap();
    assert!(
        v["hooks"]["Stop"].is_array(),
        "the other name sees the hooks"
    );
    assert_eq!(v["model"], "opus");
    assert_eq!(mode(&original), 0o644);

    // A config file that does not exist yet is created private.
    let fresh = dir.path().join("new/claude.json");
    let settings2 = dir.path().join("new/settings.json");
    let args = [
        "install",
        "claude",
        "--bin",
        "/opt/bin/board",
        "--write",
        settings2.to_str().unwrap(),
        "--mcp-config",
        fresh.to_str().unwrap(),
    ];
    let out = board(&home, dir.path(), &[], &args, "");
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(mode(&fresh), 0o600);
    assert_eq!(mode(&settings2), 0o600);
}

/// A settings file as a dotfiles repository keeps it: every board hook runs through a wrapper
/// script. `launch` adds the entry for the launch matcher.
fn wrapper_settings(launch: bool) -> Value {
    let wrapper = |event: &str| {
        json!([{
            "type": "command",
            "command": format!("/bin/sh \"$HOME/.claude/hooks/board-hook.sh\" {event} claude"),
            "timeout": 5
        }])
    };
    let mut pre_tool_use = vec![
        json!({"matcher": "^Bash$", "hooks": [{"type": "command", "command": "guard.sh"}]}),
        json!({"matcher": "Bash", "hooks": wrapper("pre-tool-use")}),
    ];
    if launch {
        pre_tool_use.push(json!({
            "matcher": "Agent|mcp__.*__(delegate_task|t3_thread_launch|create_threads)",
            "hooks": wrapper("pre-tool-use")
        }));
    }
    json!({
        "model": "opus",
        "hooks": {
            "SessionStart": [{"matcher": "startup|resume|clear|compact", "hooks": wrapper("session-start")}],
            "UserPromptSubmit": [{"hooks": wrapper("user-prompt-submit")}],
            "PreToolUse": pre_tool_use,
            "PostToolUse": [{"matcher": "*", "hooks": wrapper("post-tool-use")}],
            "PostToolUseFailure": [{"matcher": "Bash", "hooks": wrapper("post-tool-use-failure")}],
            "Stop": [{"hooks": wrapper("stop")}],
            "StopFailure": [{"matcher": "rate_limit", "hooks": wrapper("stop-failure")}],
            "SessionEnd": [{"hooks": wrapper("session-end")}],
            "PreCompact": [{"matcher": "manual|auto", "hooks": wrapper("pre-compact")}]
        }
    })
}

#[test]
fn install_claude_adds_no_second_entry_beside_wrapper_hooks() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("board-home");
    let settings = dir.path().join("settings.json");
    let claude_json = dir.path().join("claude.json");
    std::fs::write(&settings, wrapper_settings(true).to_string()).unwrap();
    let args = [
        "install",
        "claude",
        "--bin",
        "/opt/bin/board",
        "--write",
        settings.to_str().unwrap(),
        "--mcp-config",
        claude_json.to_str().unwrap(),
    ];
    let out = board(&home, dir.path(), &[], &args, "");
    assert!(out.status.success(), "{}", stderr(&out));
    assert!(
        stdout(&out).contains("kept 10 of 10 that the file already runs through a wrapper"),
        "{}",
        stdout(&out)
    );
    let after: Value = serde_json::from_str(&std::fs::read_to_string(&settings).unwrap()).unwrap();
    assert_eq!(after, wrapper_settings(true), "no entry added or removed");

    // A file that lacks one matcher gets that entry only, and a direct entry that repeats a
    // wrapper (written by an older `board install`) is removed.
    let mut stale = wrapper_settings(false);
    stale["hooks"]["Stop"].as_array_mut().unwrap().push(json!({
        "hooks": [{"type": "command", "command": "/old/board hook stop --runtime claude"}]
    }));
    std::fs::write(&settings, stale.to_string()).unwrap();
    let out = board(&home, dir.path(), &[], &args, "");
    assert!(out.status.success(), "{}", stderr(&out));
    assert!(stdout(&out).contains("kept 9 of 10"), "{}", stdout(&out));
    let after: Value = serde_json::from_str(&std::fs::read_to_string(&settings).unwrap()).unwrap();
    let mut expected = wrapper_settings(false);
    expected["hooks"]["PreToolUse"]
        .as_array_mut()
        .unwrap()
        .push(json!({
            "matcher": "Agent|mcp__.*__(delegate_task|t3_thread_launch|create_threads)",
            "hooks": [{
                "type": "command",
                "command": "/opt/bin/board hook pre-tool-use --runtime claude",
                "timeout": 10
            }]
        }));
    assert_eq!(after, expected);
}

#[test]
fn install_check_reports_missing_and_doubled_hooks_without_writing() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("board-home");
    let settings = dir.path().join("settings.json");
    let check = |runtime: &str| {
        board(
            &home,
            dir.path(),
            &[],
            &["install", runtime, "--check", settings.to_str().unwrap()],
            "",
        )
    };

    // No file: every hook is missing, and none is created.
    let out = check("claude");
    assert!(!out.status.success());
    assert_eq!(stdout(&out).matches("missing: ").count(), 10);
    assert!(!settings.exists());

    // Wrapper hooks for every event and matcher: nothing to report.
    std::fs::write(&settings, wrapper_settings(true).to_string()).unwrap();
    let out = check("claude");
    assert!(out.status.success(), "{}", stderr(&out));
    assert!(stdout(&out).contains("holds each of the 10 board hooks once"));

    // One matcher missing, and one event with a direct entry beside its wrapper.
    let mut text = wrapper_settings(false);
    text["hooks"]["SessionStart"].as_array_mut().unwrap().push(json!({
        "matcher": "startup|resume|clear|compact",
        "hooks": [{"type": "command", "command": "/opt/bin/board hook session-start --runtime claude"}]
    }));
    let text = text.to_string();
    std::fs::write(&settings, &text).unwrap();
    let out = check("claude");
    assert!(!out.status.success());
    let listed = stdout(&out);
    assert_eq!(
        listed.lines().collect::<Vec<_>>(),
        [
            "runs more than once: SessionStart (matcher `startup|resume|clear|compact`) (1 direct, 1 through a wrapper)",
            "missing: PreToolUse (matcher `Agent|mcp__.*__(delegate_task|t3_thread_launch|create_threads)`)",
        ]
    );
    let err = stderr(&out);
    assert!(
        err.contains("lacks or repeats 2 of the 10 board hooks"),
        "{err}"
    );
    assert!(err.contains("board install claude --write"), "{err}");
    assert_eq!(
        std::fs::read_to_string(&settings).unwrap(),
        text,
        "unchanged"
    );

    // A value that is not a list of groups is named, not read as a missing hook.
    std::fs::write(&settings, r#"{"hooks": {"Stop": {}}}"#).unwrap();
    let out = check("claude");
    assert!(!out.status.success());
    assert!(stderr(&out).contains("hooks.Stop in"), "{}", stderr(&out));
    std::fs::write(&settings, &text).unwrap();

    // Codex has its own hooks: six, none for the launch matcher or StopFailure.
    let out = check("codex");
    assert!(!out.status.success());
    assert_eq!(
        stdout(&out).lines().collect::<Vec<_>>(),
        ["missing: SessionStart (matcher `startup|resume|clear|compact|fork`)"]
    );
    let err = stderr(&out);
    assert!(err.contains("1 of the 6 board hooks"), "{err}");
    assert!(err.contains("board install codex --write"), "{err}");

    // --check and --write are two routes.
    let out = board(
        &home,
        dir.path(),
        &[],
        &[
            "install",
            "codex",
            "--check",
            settings.to_str().unwrap(),
            "--write",
            settings.to_str().unwrap(),
        ],
        "",
    );
    assert!(!out.status.success());
    assert_eq!(std::fs::read_to_string(&settings).unwrap(), text);
}
