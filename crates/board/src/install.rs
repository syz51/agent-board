//! `board install`: hook and MCP configuration for Claude Code and Codex, and service files
//! for the device daemon.

use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use clap::Subcommand;
use serde_json::{Map, Value, json};

use crate::cli::expand_tilde;
use crate::config::{Home, write_atomic};
use crate::hook::HookEvent;
use crate::mcp::SERVER_NAME;

pub(crate) const LAUNCHD_LABEL: &str = "dev.agent-board.watch";
pub(crate) const SYSTEMD_UNIT: &str = "agent-board-watch.service";

#[derive(Debug, Subcommand)]
pub enum InstallCommand {
    /// Hooks and the MCP server for Claude Code.
    Claude {
        /// Merge the hooks into this settings file, such as ~/.claude/settings.json. An entry
        /// that runs board for the same event and matcher through a wrapper script is kept
        /// and gets no second entry.
        #[arg(long)]
        write: Option<PathBuf>,
        /// Write nothing: list the hooks this settings file lacks or runs twice, and fail
        /// when there are any. For a file that another tool manages.
        #[arg(long, conflicts_with_all = ["write", "bin"])]
        check: Option<PathBuf>,
        /// With --write, merge the MCP server into this file (user scope: ~/.claude.json).
        #[arg(long, requires = "write")]
        mcp_config: Option<PathBuf>,
        /// The board binary the entries run (default: this one).
        #[arg(long)]
        bin: Option<PathBuf>,
    },
    /// Hooks (hooks.json) and the MCP server (config.toml snippet) for Codex.
    Codex {
        /// Merge the hooks into this hooks file, such as ~/.codex/hooks.json; wrapper
        /// entries are kept as for Claude Code.
        #[arg(long)]
        write: Option<PathBuf>,
        /// Write nothing: list the hooks this hooks file lacks or runs twice, and fail when
        /// there are any.
        #[arg(long, conflicts_with_all = ["write", "bin"])]
        check: Option<PathBuf>,
        #[arg(long)]
        bin: Option<PathBuf>,
    },
    /// A launchd agent running `board watch` (macOS).
    Launchd {
        /// Write the plist (default ~/Library/LaunchAgents/dev.agent-board.watch.plist).
        #[arg(long, num_args = 0..=1)]
        write: Option<Option<PathBuf>>,
        #[arg(long)]
        bin: Option<PathBuf>,
    },
    /// A systemd user unit running `board watch` (Linux).
    Systemd {
        /// Write the unit (default ~/.config/systemd/user/agent-board-watch.service).
        #[arg(long, num_args = 0..=1)]
        write: Option<Option<PathBuf>>,
        #[arg(long)]
        bin: Option<PathBuf>,
    },
}

/// One hook entry: the event, its matcher and its timeout in seconds.
struct HookSpec {
    event: HookEvent,
    matcher: Option<&'static str>,
    timeout: u32,
}

/// Claude Code: matchers per event (tool name, start source, error type, trigger).
const CLAUDE_HOOKS: &[HookSpec] = &[
    HookSpec {
        event: HookEvent::SessionStart,
        matcher: Some("startup|resume|clear|compact"),
        timeout: 5,
    },
    HookSpec {
        event: HookEvent::UserPromptSubmit,
        matcher: None,
        timeout: 5,
    },
    // Runs on every tool so closing-step refusals cover all tools, shell calls are marked
    // for `PostToolUse`, and threads or subagents started while a board is paused or the
    // device is at its run limit are refused (`hook/launch.rs`); the timeout covers T3
    // listing the device's threads.
    HookSpec {
        event: HookEvent::PreToolUse,
        matcher: Some("*"),
        timeout: 10,
    },
    HookSpec {
        event: HookEvent::PostToolUse,
        matcher: Some("*"),
        timeout: 5,
    },
    // A shell command that exits non-zero may still have changed files.
    HookSpec {
        event: HookEvent::PostToolUseFailure,
        matcher: Some("Bash"),
        timeout: 5,
    },
    HookSpec {
        event: HookEvent::Stop,
        matcher: None,
        timeout: 5,
    },
    HookSpec {
        event: HookEvent::StopFailure,
        matcher: Some("rate_limit"),
        timeout: 5,
    },
    HookSpec {
        event: HookEvent::SessionEnd,
        matcher: None,
        timeout: 5,
    },
    HookSpec {
        event: HookEvent::PreCompact,
        matcher: Some("manual|auto"),
        timeout: 5,
    },
];

/// Codex: no StopFailure event, and PreCompact cannot add instructions. SessionEnd
/// hooks may run at most 3 seconds.
const CODEX_HOOKS: &[HookSpec] = &[
    HookSpec {
        event: HookEvent::SessionStart,
        matcher: Some("startup|resume|clear|compact|fork"),
        timeout: 5,
    },
    HookSpec {
        event: HookEvent::UserPromptSubmit,
        matcher: None,
        timeout: 5,
    },
    // Runs on every tool so closing-step refusals cover all tools and shell calls are
    // marked for `PostToolUse`.
    HookSpec {
        event: HookEvent::PreToolUse,
        matcher: Some("*"),
        timeout: 5,
    },
    HookSpec {
        event: HookEvent::PostToolUse,
        matcher: None,
        timeout: 5,
    },
    HookSpec {
        event: HookEvent::Stop,
        matcher: None,
        timeout: 5,
    },
    HookSpec {
        event: HookEvent::SessionEnd,
        matcher: None,
        timeout: 3,
    },
];

pub fn run(cmd: InstallCommand) -> Result<()> {
    match cmd {
        InstallCommand::Claude {
            check: Some(settings),
            ..
        } => check_hooks_file(&expand_tilde(settings), "claude", CLAUDE_HOOKS)?,
        InstallCommand::Codex {
            check: Some(path), ..
        } => check_hooks_file(&expand_tilde(path), "codex", CODEX_HOOKS)?,
        InstallCommand::Claude {
            write,
            mcp_config,
            bin,
            check: None,
        } => {
            let bin = binary(bin);
            let hooks = hooks_json(&bin, "claude", CLAUDE_HOOKS);
            let mcp = json!({"mcpServers": {SERVER_NAME: claude_mcp_server(&bin)}});
            match write {
                None => {
                    use std::io::Write as _;
                    let hooks_pretty = serde_json::to_string_pretty(&hooks)?;
                    let mcp_pretty = serde_json::to_string_pretty(&mcp)?;
                    crate::stdout::with_locked(|out| {
                        writeln!(out, "# Merge into ~/.claude/settings.json:")?;
                        writeln!(out, "{hooks_pretty}")?;
                        writeln!(
                            out,
                            "# Merge into ~/.claude.json (user-scoped MCP servers), or run: claude mcp add --scope user {SERVER_NAME} -- {} mcp",
                            shell_word(&bin)
                        )?;
                        writeln!(out, "{mcp_pretty}")
                    })?;
                }
                Some(settings) => {
                    let settings = expand_tilde(settings);
                    write_hooks_file(&settings, &bin, "claude", CLAUDE_HOOKS)?;
                    let mcp_path = match mcp_config {
                        Some(path) => expand_tilde(path),
                        None => dirs::home_dir()
                            .context("no home directory")?
                            .join(".claude.json"),
                    };
                    merge_mcp_file(&mcp_path, claude_mcp_server(&bin))?;
                    crate::stdout::write_line(&format!(
                        "merged the board MCP server into {}",
                        mcp_path.display()
                    ))?;
                }
            }
        }
        InstallCommand::Codex {
            write,
            bin,
            check: None,
        } => {
            use std::io::Write as _;
            let bin = binary(bin);
            let hooks = hooks_json(&bin, "codex", CODEX_HOOKS);
            match write {
                None => {
                    let hooks_pretty = serde_json::to_string_pretty(&hooks)?;
                    if crate::stdout::with_locked(|out| {
                        writeln!(out, "# Merge into ~/.codex/hooks.json:")?;
                        writeln!(out, "{hooks_pretty}")
                    })?
                    .is_broken_pipe()
                    {
                        return Ok(());
                    }
                }
                Some(path) => {
                    let path = expand_tilde(path);
                    write_hooks_file(&path, &bin, "codex", CODEX_HOOKS)?;
                }
            }
            crate::stdout::with_locked(|out| {
                writeln!(out, "# Add to ~/.codex/config.toml:")?;
                write!(out, "{}", codex_mcp_toml(&bin))
            })?;
        }
        InstallCommand::Launchd { write, bin } => {
            let home = Home::from_env()?;
            let text = launchd_plist(&binary(bin), &home);
            let default = || -> Result<PathBuf> {
                Ok(dirs::home_dir()
                    .context("no home directory")?
                    .join(format!("Library/LaunchAgents/{LAUNCHD_LABEL}.plist")))
            };
            emit_service(write, default, &text, |path| {
                format!(
                    "load it with: launchctl bootstrap gui/$(id -u) {}",
                    path.display()
                )
            })?;
        }
        InstallCommand::Systemd { write, bin } => {
            let home = Home::from_env()?;
            let text = systemd_unit(&binary(bin), &home);
            let default = || -> Result<PathBuf> {
                Ok(dirs::config_dir()
                    .filter(|_| cfg!(target_os = "linux"))
                    .or_else(|| dirs::home_dir().map(|h| h.join(".config")))
                    .context("no home directory")?
                    .join(format!("systemd/user/{SYSTEMD_UNIT}")))
            };
            emit_service(write, default, &text, |_| {
                format!(
                    "start it with: systemctl --user daemon-reload && systemctl --user enable --now {SYSTEMD_UNIT}"
                )
            })?;
        }
    }
    Ok(())
}

fn binary(bin: Option<PathBuf>) -> PathBuf {
    bin.map(expand_tilde)
        .unwrap_or_else(crate::hook::current_exe)
}

fn emit_service(
    write: Option<Option<PathBuf>>,
    default: impl FnOnce() -> Result<PathBuf>,
    text: &str,
    hint: impl FnOnce(&Path) -> String,
) -> Result<()> {
    match write {
        None => {
            crate::stdout::write_str(text)?;
        }
        Some(path) => {
            let path = match path {
                Some(p) => expand_tilde(p),
                None => default()?,
            };
            if let Some(dir) = path.parent() {
                std::fs::create_dir_all(dir)?;
            }
            write_atomic(&path, text.as_bytes())?;
            crate::stdout::write_line(&format!("wrote {}; {}", path.display(), hint(&path)))?;
        }
    }
    Ok(())
}

/// Quotes a path for a shell command line when it needs quoting.
fn shell_word(path: &Path) -> String {
    let s = path.display().to_string();
    if s.bytes()
        .all(|b| b.is_ascii_alphanumeric() || b"/._-+~@%:,".contains(&b))
    {
        s
    } else {
        format!("'{}'", s.replace('\'', r"'\''"))
    }
}

fn hook_command(bin: &Path, event: HookEvent, runtime: &str) -> String {
    format!(
        "{} hook {} --runtime {runtime}",
        shell_word(bin),
        event.arg()
    )
}

/// Is this hook command one that `board install` wrote (for any binary path)?
fn is_board_hook(command: &str) -> bool {
    let Some((program, rest)) = split_program(command) else {
        return false;
    };
    let name = Path::new(&program)
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    name == "board" && rest.trim_start().starts_with("hook ") && rest.contains("--runtime ")
}

fn split_program(command: &str) -> Option<(String, &str)> {
    let command = command.trim_start();
    if let Some(quoted) = command.strip_prefix('\'') {
        let end = quoted.find('\'')?;
        Some((quoted[..end].to_owned(), &quoted[end + 1..]))
    } else {
        let (program, rest) = command.split_once(' ')?;
        Some((program.to_owned(), rest))
    }
}

/// Does this command run board for `event` through another program, such as a wrapper script
/// (`/bin/sh "$HOME/.claude/hooks/board-hook.sh" stop claude`)? A settings file that another
/// tool manages holds such entries; they count as present. The command must name a program
/// or script whose file name holds `board` as a word of its own (`board-hook.sh`, not
/// `dashboard.sh` or a script in a folder `agent-board/`), and the event as its own word.
fn is_wrapped_board_hook(command: &str, event: HookEvent) -> bool {
    !is_board_hook(command)
        && names_event(command, event)
        && command_words(command).any(|word| {
            Path::new(word).file_name().is_some_and(|name| {
                name.to_string_lossy()
                    .split(|c: char| !c.is_ascii_alphanumeric())
                    .any(|part| part == "board")
            })
        })
}

/// The command's words, without the quotes around them.
fn command_words(command: &str) -> impl Iterator<Item = &str> {
    command
        .split_whitespace()
        .map(|word| word.trim_matches(['"', '\'']))
}

/// Does the command hold the event as `board hook` takes it, as a word of its own?
fn names_event(command: &str, event: HookEvent) -> bool {
    command_words(command).any(|word| word == event.arg())
}

/// Claude Code and Codex match every value for no matcher, `""` and `"*"`.
fn matcher_key(matcher: Option<&str>) -> &str {
    match matcher {
        None | Some("*") => "",
        Some(matcher) => matcher,
    }
}

/// Board hook counts for one [`HookSpec`] in a settings file's `hooks` object.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct HookCounts {
    /// Direct board entries whose matcher covers this spec (same matcher or match-all).
    direct: usize,
    /// Wrapper entries whose matcher covers this spec (same matcher or match-all).
    wrapped: usize,
    /// Direct board entries for the same event with a narrower matcher than this match-all spec.
    narrower_direct: usize,
    /// Wrapper entries for the same event with a narrower matcher than this match-all spec.
    narrower_wrapped: usize,
}

impl HookSpec {
    /// The hook as a message names it.
    fn label(&self) -> String {
        match self.matcher {
            Some(matcher) => format!("{} (matcher `{matcher}`)", self.event.name()),
            None => self.event.name().to_owned(),
        }
    }

    fn group(&self, bin: &Path, runtime: &str) -> Value {
        let mut group = Map::new();
        if let Some(matcher) = self.matcher {
            group.insert("matcher".into(), json!(matcher));
        }
        group.insert(
            "hooks".into(),
            json!([{
                "type": "command",
                "command": hook_command(bin, self.event, runtime),
                "timeout": self.timeout,
            }]),
        );
        Value::Object(group)
    }

    /// Counts entries of `hooks` that run board for this event: those whose matcher covers
    /// this spec (same matcher or match-all), plus (for a match-all spec) entries under a
    /// narrower matcher for the same event, which run a second time beside a match-all entry.
    /// Whether one non-wildcard pattern covers another is not worked out.
    fn count_in(&self, hooks: &Map<String, Value>) -> HookCounts {
        let mut counts = HookCounts::default();
        let spec_matcher = matcher_key(self.matcher);
        let groups = hooks.get(self.event.name()).and_then(Value::as_array);
        for group in groups.into_iter().flatten() {
            let group_matcher = matcher_key(group.get("matcher").and_then(Value::as_str));
            let covers = group_matcher.is_empty() || group_matcher == spec_matcher;
            let narrower = !covers && spec_matcher.is_empty();
            if !covers && !narrower {
                continue;
            }
            let commands = group.get("hooks").and_then(Value::as_array);
            for command in commands
                .into_iter()
                .flatten()
                .filter_map(|h| h["command"].as_str())
            {
                if is_board_hook(command) && names_event(command, self.event) {
                    if covers {
                        counts.direct += 1;
                    } else {
                        counts.narrower_direct += 1;
                    }
                } else if is_wrapped_board_hook(command, self.event) {
                    if covers {
                        counts.wrapped += 1;
                    } else {
                        counts.narrower_wrapped += 1;
                    }
                }
            }
        }
        counts
    }
}

fn hooks_json(bin: &Path, runtime: &str, specs: &[HookSpec]) -> Value {
    let mut hooks = Map::new();
    for spec in specs {
        // An event may have several entries, one per matcher.
        let groups = hooks.entry(spec.event.name()).or_insert_with(|| json!([]));
        if let Some(groups) = groups.as_array_mut() {
            groups.push(spec.group(bin, runtime));
        }
    }
    json!({ "hooks": hooks })
}

fn claude_mcp_server(bin: &Path) -> Value {
    json!({"type": "stdio", "command": bin.display().to_string(), "args": ["mcp"]})
}

fn codex_mcp_toml(bin: &Path) -> String {
    let command = toml::Value::String(bin.display().to_string());
    format!(
        "[mcp_servers.{SERVER_NAME}]\ncommand = {command}\nargs = [\"mcp\"]\nenv_vars = [\"T3CODE_THREAD_ID\"]\n"
    )
}

/// Parses a settings file's text; empty text is an empty object.
fn parse_json_object(path: &Path, text: &str) -> Result<Map<String, Value>> {
    if text.trim().is_empty() {
        return Ok(Map::new());
    }
    match serde_json::from_str(text)
        .with_context(|| format!("{} is not valid JSON", path.display()))?
    {
        Value::Object(map) => Ok(map),
        _ => bail!("{} is not a JSON object", path.display()),
    }
}

/// The file's text, or `None` when it does not exist.
fn read_text(path: &Path) -> Result<Option<String>> {
    match std::fs::read_to_string(path) {
        Ok(text) => Ok(Some(text)),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err).with_context(|| format!("reading {}", path.display())),
    }
}

/// The file a path names once symlinks are followed (the link target may not exist yet), so a
/// settings file linked into a dotfiles repository stays a link.
fn resolve_links(path: &Path) -> Result<PathBuf> {
    let mut path = path.to_path_buf();
    for _ in 0..40 {
        match std::fs::symlink_metadata(&path) {
            Ok(meta) if meta.file_type().is_symlink() => {
                let target = std::fs::read_link(&path)
                    .with_context(|| format!("reading the link {}", path.display()))?;
                path = match path.parent() {
                    Some(dir) => dir.join(target),
                    None => target,
                };
            }
            Ok(_) => return Ok(path),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(path),
            Err(err) => return Err(err).with_context(|| format!("reading {}", path.display())),
        }
    }
    bail!("{}: too many levels of symbolic links", path.display())
}

/// How many times a merge is redone when another program rewrites the file meanwhile.
const MERGE_ATTEMPTS: usize = 5;

/// Applies `edit` to the JSON object in `path` and writes the result back in place of the file
/// a symlink points to, keeping that file's permissions (0600 for a new file: `~/.claude.json`
/// holds OAuth and MCP secrets) and replacing it by an atomic rename in its own directory.
///
/// Claude Code rewrites these files while it runs. The file is read again just before the
/// rename and the merge redone on the newer text when it changed, which narrows the window
/// but cannot close it: a write landing between that last read and the rename is lost.
/// No lock is shared with Claude Code; quitting it first avoids the race.
fn update_json_file(
    path: &Path,
    mut edit: impl FnMut(&mut Map<String, Value>) -> Result<()>,
) -> Result<()> {
    let target = resolve_links(path)?;
    if let Some(dir) = target.parent().filter(|d| !d.as_os_str().is_empty()) {
        std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    }
    for _ in 0..MERGE_ATTEMPTS {
        let before = read_text(&target)?;
        let mut root = parse_json_object(&target, before.as_deref().unwrap_or_default())?;
        edit(&mut root)?;
        let mut text = serde_json::to_string_pretty(&Value::Object(root))?;
        text.push('\n');
        if has_other_links(&target)? {
            // A rename would give this name a new inode and cut it off from the other names
            // (a dotfiles checkout hard-linked into ~/.claude), so rewrite the file in place.
            if read_text(&target)? != before {
                continue;
            }
            std::fs::write(&target, text.as_bytes())
                .with_context(|| format!("writing {}", target.display()))?;
            return Ok(());
        }
        let tmp = write_temp_beside(&target, text.as_bytes())?;
        let committed = (|| -> Result<bool> {
            if read_text(&target)? != before {
                return Ok(false);
            }
            std::fs::rename(&tmp, &target)
                .with_context(|| format!("writing {}", target.display()))?;
            Ok(true)
        })();
        if !matches!(committed, Ok(true)) {
            // Best effort: the temporary file is ours and holds nothing new.
            let _ = std::fs::remove_file(&tmp);
        }
        if committed? {
            return Ok(());
        }
    }
    bail!(
        "{} kept changing while it was merged; quit Claude Code and run this again",
        target.display()
    )
}

/// Whether the file has hard links besides `path`.
fn has_other_links(path: &Path) -> Result<bool> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt as _;
        match std::fs::metadata(path) {
            Ok(meta) => Ok(meta.nlink() > 1),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(err) => Err(err).with_context(|| format!("reading {}", path.display())),
        }
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        Ok(false)
    }
}

/// Writes `bytes` to a new temporary file next to `target`, with `target`'s permissions, or
/// 0600 when `target` does not exist.
fn write_temp_beside(target: &Path, bytes: &[u8]) -> Result<PathBuf> {
    use std::io::Write as _;
    let permissions = match std::fs::metadata(target) {
        Ok(meta) => Some(meta.permissions()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => None,
        Err(err) => return Err(err).with_context(|| format!("reading {}", target.display())),
    };
    let mut name = std::ffi::OsString::from(".");
    name.push(target.file_name().unwrap_or_default());
    name.push(format!(".board-{}.tmp", std::process::id()));
    let tmp = target.with_file_name(name);
    // A leftover from an interrupted run would keep its own mode: start from a new file.
    match std::fs::remove_file(&tmp) {
        Err(err) if err.kind() != std::io::ErrorKind::NotFound => {
            return Err(err).with_context(|| format!("removing {}", tmp.display()));
        }
        _ => {}
    }
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        options.mode(0o600);
    }
    let written = (|| -> Result<()> {
        let mut file = options.open(&tmp)?;
        file.write_all(bytes)?;
        if let Some(permissions) = permissions {
            file.set_permissions(permissions)?;
        }
        file.sync_all()?;
        Ok(())
    })();
    if let Err(err) = written {
        let _ = std::fs::remove_file(&tmp);
        return Err(err.context(format!("writing {}", tmp.display())));
    }
    Ok(tmp)
}

/// Outcome of merging `specs` into a settings file's `hooks` object.
#[derive(Debug, Default, PartialEq, Eq)]
struct MergeOutcome {
    /// Hooks kept as wrapper entries (no direct entry added), each with its label and total
    /// wrapper count (covering + narrower).
    wrapped: Vec<(String, usize)>,
    /// Hooks where a direct entry was added beside one or more narrower wrapper entries for
    /// the same event, so matching tools run the hook more than once until the narrower
    /// wrapper entries are removed or widened.
    overlapped_wrappers: Vec<(String, usize)>,
}

/// `--write`: merges the hooks into the file and says which ones a wrapper already runs.
fn write_hooks_file(path: &Path, bin: &Path, runtime: &str, specs: &[HookSpec]) -> Result<()> {
    use std::io::Write as _;
    let mut outcome = MergeOutcome::default();
    update_json_file(path, |root| {
        outcome = merge_hooks(root, bin, runtime, specs)?;
        Ok(())
    })?;
    crate::stdout::with_locked(|out| {
        writeln!(out, "merged board hooks into {}", path.display())?;
        if !outcome.wrapped.is_empty() {
            writeln!(
                out,
                "kept {} of {} that the file already runs through a wrapper, with no second entry: {}",
                outcome.wrapped.len(),
                specs.len(),
                outcome
                    .wrapped
                    .iter()
                    .map(|(label, _)| label.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            )?;
        }
        // Wrapper entries are not board's to delete: say so, as --check does.
        for (label, count) in outcome.wrapped.iter().filter(|(_, count)| *count > 1) {
            writeln!(
                out,
                "runs more than once: {label} ({count} through a wrapper); delete the other entries in the tool that manages the file"
            )?;
        }
        for (label, count) in &outcome.overlapped_wrappers {
            writeln!(
                out,
                "runs more than once: {label} (1 direct, {count} through a wrapper); delete the narrower wrapper entries in the tool that manages the file"
            )?;
        }
        Ok(())
    })?;
    Ok(())
}

/// `--check`: lists the hooks the file lacks or runs more than once, and writes nothing.
fn check_hooks_file(path: &Path, runtime: &str, specs: &[HookSpec]) -> Result<()> {
    let text = read_text(path)?.unwrap_or_default();
    let root = parse_json_object(path, &text)?;
    let empty = Map::new();
    let hooks = match root.get("hooks") {
        None => &empty,
        Some(hooks) => hooks.as_object().context("\"hooks\" is not an object")?,
    };
    let mut problems = 0;
    for spec in specs {
        let event = spec.event.name();
        if hooks.get(event).is_some_and(|groups| !groups.is_array()) {
            bail!(
                "hooks.{event} in {} is not an array: make it a list of matcher groups, then run this again",
                path.display()
            );
        }
        let counts = spec.count_in(hooks);
        let covering = counts.direct + counts.wrapped;
        let total_direct = counts.direct + counts.narrower_direct;
        let total_wrapped = counts.wrapped + counts.narrower_wrapped;
        if covering == 0 {
            if crate::stdout::write_line(&format!("missing: {}", spec.label()))?.is_broken_pipe() {
                return Ok(());
            }
            problems += 1;
        } else if total_direct + total_wrapped > 1 {
            if crate::stdout::write_line(&format!(
                "runs more than once: {} ({total_direct} direct, {total_wrapped} through a wrapper)",
                spec.label()
            ))?
            .is_broken_pipe()
            {
                return Ok(());
            }
            problems += 1;
        }
    }
    if problems == 0 {
        crate::stdout::write_line(&format!(
            "{} holds each of the {} board hooks once",
            path.display(),
            specs.len()
        ))?;
        return Ok(());
    }
    bail!(
        "{} lacks or repeats {problems} of the {} board hooks, listed above. Where another tool manages the file, change it there: add each missing hook and delete each second entry. Otherwise run: board install {runtime} --write {}",
        path.display(),
        specs.len(),
        shell_word(path)
    )
}

/// Merges the hooks into `root`: previous direct board hook entries are replaced, every other
/// key and hook is kept, and running it twice changes nothing. A hook that the file already
/// runs through a wrapper for the same event and matcher gets no direct entry; the result
/// names those hooks, each with the number of its wrapper entries, plus any narrower wrapper
/// entries overlapped by a newly added match-all direct entry.
fn merge_hooks(
    root: &mut Map<String, Value>,
    bin: &Path,
    runtime: &str,
    specs: &[HookSpec],
) -> Result<MergeOutcome> {
    let hooks = root
        .entry("hooks")
        .or_insert_with(|| Value::Object(Map::new()))
        .as_object_mut()
        .context("\"hooks\" is not an object")?;
    // Drop board entries from every event, including events no longer installed.
    for groups in hooks.values_mut() {
        let Some(groups) = groups.as_array_mut() else {
            continue;
        };
        for group in groups.iter_mut() {
            if let Some(list) = group.get_mut("hooks").and_then(Value::as_array_mut) {
                list.retain(|h| !h["command"].as_str().is_some_and(is_board_hook));
            }
        }
        groups.retain(|g| {
            g.get("hooks")
                .and_then(Value::as_array)
                .is_none_or(|l| !l.is_empty())
        });
    }
    hooks.retain(|_, groups| groups.as_array().is_none_or(|g| !g.is_empty()));
    let mut outcome = MergeOutcome::default();
    for spec in specs {
        let counts = spec.count_in(hooks);
        if counts.wrapped > 0 {
            outcome
                .wrapped
                .push((spec.label(), counts.wrapped + counts.narrower_wrapped));
            continue;
        }
        let event = spec.event.name();
        hooks
            .entry(event)
            .or_insert_with(|| Value::Array(Vec::new()))
            .as_array_mut()
            .with_context(|| format!("hooks.{event} is not an array"))?
            .push(spec.group(bin, runtime));
        if counts.narrower_wrapped > 0 {
            outcome
                .overlapped_wrappers
                .push((spec.label(), counts.narrower_wrapped));
        }
    }
    Ok(outcome)
}

/// Sets `mcpServers.board` in the file, keeping everything else.
fn merge_mcp_file(path: &Path, server: Value) -> Result<()> {
    update_json_file(path, |root| {
        root.entry("mcpServers")
            .or_insert_with(|| Value::Object(Map::new()))
            .as_object_mut()
            .context("\"mcpServers\" is not an object")?
            .insert(SERVER_NAME.into(), server.clone());
        Ok(())
    })
}

fn xml(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

fn service_path_env() -> String {
    // launchd and systemd start with a minimal PATH; `t3`, `git`, and standard system
    // utilities (such as `lsof` in `/usr/sbin`) must be found.
    let mut dirs = vec![];
    if let Some(home) = dirs::home_dir() {
        dirs.push(home.join(".t3/bin").display().to_string());
        dirs.push(home.join(".cargo/bin").display().to_string());
        dirs.push(home.join(".local/bin").display().to_string());
    }
    dirs.extend(
        [
            "/opt/homebrew/bin",
            "/usr/local/bin",
            "/usr/bin",
            "/bin",
            "/usr/sbin",
            "/sbin",
        ]
        .iter()
        .map(|s| (*s).to_owned()),
    );
    dirs.join(":")
}

/// The launchd agent for `board watch`. It is `Interactive`: launchd throttles a job of no
/// `ProcessType` (`Standard`), and while builds kept the device busy such a relay answered
/// hooks after up to 0.4 seconds, past their 0.1-second probe, so they called the server
/// directly.
pub fn launchd_plist(bin: &Path, home: &Home) -> String {
    let log = home.root().join("watch.log");
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key>
  <string>{LAUNCHD_LABEL}</string>
  <key>ProgramArguments</key>
  <array>
    <string>{bin}</string>
    <string>watch</string>
  </array>
  <key>EnvironmentVariables</key>
  <dict>
    <key>BOARD_HOME</key>
    <string>{home}</string>
    <key>PATH</key>
    <string>{path}</string>
  </dict>
  <key>RunAtLoad</key>
  <true/>
  <key>KeepAlive</key>
  <true/>
  <key>ThrottleInterval</key>
  <integer>30</integer>
  <key>ProcessType</key>
  <string>Interactive</string>
  <key>SoftResourceLimits</key>
  <dict>
    <key>NumberOfFiles</key>
    <integer>{nofile}</integer>
  </dict>
  <key>StandardOutPath</key>
  <string>{log}</string>
  <key>StandardErrorPath</key>
  <string>{log}</string>
</dict>
</plist>
"#,
        bin = xml(&bin.display().to_string()),
        home = xml(&home.root().display().to_string()),
        path = xml(&service_path_env()),
        nofile = crate::rlimit::NOFILE_SOFT_TARGET,
        log = xml(&log.display().to_string()),
    )
}

pub fn systemd_unit(bin: &Path, home: &Home) -> String {
    let quote = |s: String| format!("\"{}\"", s.replace('\\', "\\\\").replace('"', "\\\""));
    format!(
        "[Unit]\nDescription=agent-board device daemon (board watch)\nAfter=network-online.target\nWants=network-online.target\n\n[Service]\nExecStart={bin} watch\nEnvironment={home}\nEnvironment={path}\nLimitNOFILE={nofile}\nTimeoutStopSec=15s\nRestart=always\nRestartSec=30\n\n[Install]\nWantedBy=default.target\n",
        bin = quote(bin.display().to_string()),
        home = quote(format!("BOARD_HOME={}", home.root().display())),
        path = quote(format!("PATH={}", service_path_env())),
        nofile = crate::rlimit::NOFILE_SOFT_TARGET,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn board_hook_commands_are_recognized() {
        assert!(is_board_hook(
            "/usr/local/bin/board hook stop --runtime claude"
        ));
        assert!(is_board_hook(
            "'/Users/me/My Tools/board' hook stop --runtime codex"
        ));
        assert!(is_board_hook("board hook session-start --runtime claude"));
        assert!(!is_board_hook("/bin/other hook stop --runtime claude"));
        assert!(!is_board_hook("board status"));
        assert!(!is_board_hook("echo board hook"));
    }

    #[test]
    fn hooks_merge_is_idempotent_and_replaces_old_paths() {
        let mut root: Map<String, Value> = serde_json::from_value(json!({
            "hooks": {
                "Stop": [
                    {"hooks": [{"type": "command", "command": "/old/board hook stop --runtime claude"}]},
                    {"hooks": [{"type": "command", "command": "notify-send done"}]}
                ],
                "Notification": [{"hooks": [{"type": "command", "command": "say hi"}]}]
            }
        }))
        .unwrap();
        let bin = Path::new("/new/board");
        merge_hooks(&mut root, bin, "claude", CLAUDE_HOOKS).unwrap();
        let once = root.clone();
        merge_hooks(&mut root, bin, "claude", CLAUDE_HOOKS).unwrap();
        assert_eq!(root, once);
        let stop = root["hooks"]["Stop"].as_array().unwrap();
        assert_eq!(stop.len(), 2);
        assert_eq!(stop[0]["hooks"][0]["command"], "notify-send done");
        assert_eq!(
            stop[1]["hooks"][0]["command"],
            "/new/board hook stop --runtime claude"
        );
        assert_eq!(
            root["hooks"]["Notification"][0]["hooks"][0]["command"],
            "say hi"
        );
        assert_eq!(root["hooks"]["StopFailure"][0]["matcher"], "rate_limit");
        assert_eq!(root["hooks"]["PreCompact"][0]["matcher"], "manual|auto");
    }

    #[test]
    fn wrapped_board_hooks_are_recognized_by_event() {
        let wrapper = r#"/bin/sh "$HOME/.claude/hooks/board-hook.sh" post-tool-use claude"#;
        assert!(is_wrapped_board_hook(wrapper, HookEvent::PostToolUse));
        assert!(!is_wrapped_board_hook(
            wrapper,
            HookEvent::PostToolUseFailure
        ));
        assert!(is_wrapped_board_hook(
            "'/opt/my hooks/board-hook' 'stop' codex",
            HookEvent::Stop
        ));
        // A direct entry is replaced by the merge, not kept as a wrapper.
        assert!(!is_wrapped_board_hook(
            "/usr/local/bin/board hook stop --runtime claude",
            HookEvent::Stop
        ));
        assert!(!is_wrapped_board_hook("notify.sh stop", HookEvent::Stop));
        // `board` inside another word, or only in a folder's name, is another program.
        assert!(!is_wrapped_board_hook(
            "dashboard-ping stop",
            HookEvent::Stop
        ));
        assert!(!is_wrapped_board_hook(
            "/Users/me/agent-board/scripts/notify.sh stop",
            HookEvent::Stop
        ));
    }

    #[test]
    fn a_wrapper_counts_only_for_its_own_event_and_matcher() {
        let wrapper = |event: &str| json!({"type": "command", "command": format!("/bin/sh board-hook.sh {event} claude")});
        let mut root: Map<String, Value> = serde_json::from_value(json!({
            "hooks": {
                // Narrower than the installed `*` matcher.
                "PreToolUse": [{"matcher": "Edit", "hooks": [wrapper("pre-tool-use")]}],
                // No matcher equals the installed `*`.
                "PostToolUse": [{"hooks": [wrapper("post-tool-use")]}],
                // No matcher covers the installed `Bash`, since it matches every tool.
                "PostToolUseFailure": [{"hooks": [wrapper("post-tool-use-failure")]}],
                // The wrapper runs another event than the one it is filed under.
                "Stop": [{"hooks": [wrapper("session-end")]}],
                "SessionEnd": [{"hooks": [wrapper("session-end")]}, {"hooks": [wrapper("session-end")]}]
            }
        }))
        .unwrap();
        let outcome =
            merge_hooks(&mut root, Path::new("/b/board"), "claude", CLAUDE_HOOKS).unwrap();
        assert_eq!(
            outcome.wrapped,
            [
                ("PostToolUse (matcher `*`)".to_owned(), 1),
                ("PostToolUseFailure (matcher `Bash`)".to_owned(), 1),
                ("SessionEnd".to_owned(), 2)
            ]
        );
        assert_eq!(
            outcome.overlapped_wrappers,
            [("PreToolUse (matcher `*`)".to_owned(), 1)]
        );
        let hooks = root["hooks"].as_object().unwrap();
        assert_eq!(hooks["PreToolUse"].as_array().unwrap().len(), 2);
        assert_eq!(hooks["PostToolUse"].as_array().unwrap().len(), 1);
        assert_eq!(hooks["PostToolUseFailure"].as_array().unwrap().len(), 1);
        assert_eq!(hooks["Stop"].as_array().unwrap().len(), 2);
        // A direct entry counts only for the event its command names.
        let stop = CLAUDE_HOOKS
            .iter()
            .find(|s| s.event == HookEvent::Stop)
            .unwrap();
        assert_eq!(
            stop.count_in(hooks),
            HookCounts {
                direct: 1,
                ..HookCounts::default()
            }
        );
        let misfiled: Map<String, Value> = serde_json::from_value(json!({
            "Stop": [{"hooks": [{"type": "command", "command": "/b/board hook session-end --runtime claude"}]}]
        }))
        .unwrap();
        assert_eq!(stop.count_in(&misfiled), HookCounts::default());
    }

    #[test]
    fn a_file_changed_during_a_merge_is_merged_again() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("claude.json");
        std::fs::write(&path, r#"{"a": 1}"#).unwrap();
        let mut calls = 0;
        update_json_file(&path, |root| {
            calls += 1;
            if calls == 1 {
                // Claude Code rewrites the file between our read and our rename.
                std::fs::write(&path, r#"{"a": 1, "b": 2}"#).unwrap();
            }
            root.insert("board".into(), json!(true));
            Ok(())
        })
        .unwrap();
        assert_eq!(calls, 2);
        let merged: Value = serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        assert_eq!(merged, json!({"a": 1, "b": 2, "board": true}));
        let names: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(names, ["claude.json"], "no temporary file is left");
    }

    #[test]
    fn service_path_env_includes_system_sbin_dirs() {
        let path = service_path_env();
        let dirs: Vec<&str> = path.split(':').collect();
        assert!(
            dirs.ends_with(&[
                "/opt/homebrew/bin",
                "/usr/local/bin",
                "/usr/bin",
                "/bin",
                "/usr/sbin",
                "/sbin",
            ]),
            "unexpected service_path_env: {path}"
        );
    }

    #[test]
    fn service_files_name_the_binary_and_home() {
        let home = Home::at(PathBuf::from("/data/board & co"));
        let plist = launchd_plist(Path::new("/opt/board"), &home);
        assert!(plist.contains("<string>/opt/board</string>\n    <string>watch</string>"));
        assert!(plist.contains("/data/board &amp; co"));
        assert!(plist.contains("<key>ProcessType</key>\n  <string>Interactive</string>"));
        assert!(plist.contains(
            "<key>SoftResourceLimits</key>\n  <dict>\n    <key>NumberOfFiles</key>\n    <integer>8192</integer>\n  </dict>"
        ));
        let unit = systemd_unit(Path::new("/opt/my board"), &home);
        assert!(unit.contains("ExecStart=\"/opt/my board\" watch"));
        assert!(unit.contains("Environment=\"BOARD_HOME=/data/board & co\""));
        assert!(unit.contains("LimitNOFILE=8192"));
        assert!(unit.contains("TimeoutStopSec=15s"));
    }

    #[test]
    fn codex_snippet_forwards_the_t3_thread_id() {
        let snippet = codex_mcp_toml(Path::new("/opt/board"));
        let parsed: toml::Table = toml::from_str(&snippet).unwrap();
        let server = &parsed["mcp_servers"]["board"];
        assert_eq!(server["command"].as_str(), Some("/opt/board"));
        assert_eq!(server["env_vars"][0].as_str(), Some("T3CODE_THREAD_ID"));
    }
}
