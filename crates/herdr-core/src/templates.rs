//! Templates: `~/.config/herdr-core/templates/<name>.md`, read fresh on every
//! use. Frontmatter says how to start the agent; the body is its first message.

use crate::paths::Paths;
use crate::rpc::RpcError;
use crate::runtime::{Core, State};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::time::Duration;

#[derive(Debug, Clone, PartialEq)]
pub struct Template {
    pub name: String,
    pub description: String,
    /// Shell command line that starts the agent (the model is written here).
    pub command: String,
    pub body: String,
    /// `report` (default): ready at its first status report. `quiet`: ready
    /// once its output goes quiet, for agents that don't report status.
    pub ready_when_quiet: bool,
    pub shell: Option<String>,
    pub submit: Option<String>,
    pub stop: Option<String>,
    pub paste_gap_ms: Option<u64>,
}

#[derive(Serialize, JsonSchema)]
pub struct TemplateInfo {
    pub name: String,
    pub description: String,
    pub command: String,
    /// Set when the file can't be used.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

pub fn dir(paths: &Paths) -> PathBuf {
    paths.config.parent().expect("config file has a dir").join("templates")
}

fn parse(name: &str, text: &str) -> Result<Template, String> {
    let text = text.replace("\r\n", "\n");
    let rest = text.strip_prefix("---\n").ok_or("no frontmatter (start the file with ---)")?;
    let end = rest.find("\n---").ok_or("frontmatter never closes (---)")?;
    let (front, body) = (&rest[..end], &rest[end + 4..]);
    let mut t = Template {
        name: name.into(),
        description: String::new(),
        command: String::new(),
        body: body.strip_prefix('\n').unwrap_or(body).trim_end().into(),
        ready_when_quiet: false,
        shell: None,
        submit: None,
        stop: None,
        paste_gap_ms: None,
    };
    for line in front.lines().filter(|l| !l.trim().is_empty()) {
        let (key, value) = line.split_once(':').ok_or_else(|| format!("not `key: value`: {line:?}"))?;
        let value = value.trim().to_string();
        match key.trim() {
            "name" => {} // the file name is the name
            "description" => t.description = value,
            "command" => t.command = value,
            "shell" => t.shell = (!value.is_empty()).then_some(value),
            "ready" => t.ready_when_quiet = value == "quiet",
            "submit" => t.submit = Some(value),
            "stop" => t.stop = Some(value),
            "paste_gap_ms" => t.paste_gap_ms = Some(value.parse().map_err(|_| "paste_gap_ms must be a number")?),
            _ => {} // unknown keys are someone else's
        }
    }
    if t.command.is_empty() {
        return Err("no command".into());
    }
    Ok(t)
}

/// Rejects path separators, drive letters, parent segments, and hidden names.
pub(crate) fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && !name.starts_with('.')
        && !name.contains("..")
        && !name.contains(['/', '\\', ':'])
        && !name.chars().any(char::is_control)
}

/// The template called `name`, if there is one.
pub fn load(paths: &Paths, name: &str) -> Result<Option<Template>, RpcError> {
    if !valid_name(name) {
        return Ok(None);
    }
    let path = dir(paths).join(format!("{name}.md"));
    match std::fs::read_to_string(&path) {
        Ok(text) => parse(name, &text)
            .map(Some)
            .map_err(|e| RpcError::new("invalid_template", format!("{}: {e}", path.display()), "see hc templates")),
        Err(_) => Ok(None),
    }
}

pub fn list(paths: &Paths) -> Vec<TemplateInfo> {
    let mut names: Vec<String> = std::fs::read_dir(dir(paths))
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|e| e.file_name().to_str()?.strip_suffix(".md").map(String::from))
        .collect();
    names.sort();
    names
        .into_iter()
        .map(|name| match load(paths, &name) {
            Ok(Some(t)) => TemplateInfo { name, description: t.description, command: t.command, error: None },
            Ok(None) => TemplateInfo {
                name,
                description: String::new(),
                command: String::new(),
                error: Some("unreadable".into()),
            },
            Err(e) => TemplateInfo { name, description: String::new(), command: String::new(), error: Some(e.message) },
        })
        .collect()
}

#[derive(Serialize, Deserialize, JsonSchema, Debug, Clone, PartialEq)]
pub struct FirstMessage {
    pub sent: bool,
    /// Whether the agent started working on it (see terminal.send).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub started: Option<bool>,
    /// Why it was not sent.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// The turn when it went in (see terminal.send).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub turn: Option<u64>,
}

pub(crate) fn ready_timeout() -> Duration {
    let ms = std::env::var("HC_READY_MS").ok().and_then(|v| v.parse().ok()).unwrap_or(60_000);
    Duration::from_millis(ms)
}

impl Core {
    /// Sends a template's first message once the agent is ready for input:
    /// its first status report (or, with `ready: quiet`, its output going quiet).
    /// Without that, nothing is typed: the screen may be a dialog.
    /// From an agent, it says who asked and how to answer.
    pub async fn first_message(&self, id: u32, quiet: bool, text: &str, from: Option<&str>) -> FirstMessage {
        let not_sent = |reason: String| FirstMessage { sent: false, started: None, reason: Some(reason), turn: None };
        let live = |st: &State| st.reg.terminals.get(&id).is_some_and(|t| t.is_live());
        let deadline = tokio::time::Instant::now() + ready_timeout();
        if quiet {
            loop {
                let quiet_since = self.lock().last_output.get(&id).map(|t| t.elapsed() >= crate::input::OUTPUT_SETTLE);
                if quiet_since == Some(true) || !live(&self.lock()) {
                    break;
                }
                if tokio::time::Instant::now() >= deadline {
                    return not_sent(format!(
                        "its output never went quiet; check its screen (hc read {0}), then hc send {0}",
                        crate::terminals::address(id)
                    ));
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        } else {
            let reported = |st: &State| st.reg.terminals.get(&id).is_none_or(|t| t.reported || !t.is_live());
            let reported_now = |st: &State| st.reg.terminals.get(&id).is_some_and(|t| t.reported);
            if !self.wait_for(ready_timeout(), reported).await || !reported_now(&self.lock()) {
                if !live(&self.lock()) {
                    return not_sent("it exited before it was ready".into());
                }
                return not_sent(format!(
                    "it never reported its status, so it may be showing a dialog; check its screen (hc read {0}), then hc send {0}",
                    crate::terminals::address(id)
                ));
            }
        }
        if !live(&self.lock()) {
            return not_sent("it exited before it was ready".into());
        }
        let text = self.tagged(from, id, text, true);
        loop {
            match self.send_first_task(id, &text).await {
                Ok(sent) => {
                    return FirstMessage { sent: true, started: sent.started, reason: None, turn: Some(sent.turn) };
                }
                // Only settle failures guarantee no input was typed. Never retry a paste.
                Err(e)
                    if e.kind == "unavailable"
                        && e.message.ends_with("is still starting: its output has not settled")
                        && tokio::time::Instant::now() < deadline =>
                {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                Err(e) => return not_sent(format!("{}; {}", e.message, e.hint)),
            }
        }
    }
}

/// The first message: instructions, then the task.
pub fn first_message(t: &Template, prompt: &str) -> String {
    [t.body.trim(), prompt.trim()].into_iter().filter(|s| !s.is_empty()).collect::<Vec<_>>().join("\n\n")
}

fn shell_command_argv(mut base: Vec<String>, command: &str) -> Result<Vec<String>, RpcError> {
    if base.is_empty() {
        return Err(RpcError::invalid_params("config.shell must not be empty"));
    }
    let exe = Path::new(&base[0]).file_name().and_then(|f| f.to_str()).unwrap_or_default().to_ascii_lowercase();
    if exe == "cmd.exe" || exe == "cmd" {
        return Ok(vec![base.swap_remove(0), "/d".into(), "/s".into(), "/c".into(), command.into()]);
    }
    if matches!(exe.as_str(), "powershell.exe" | "powershell" | "pwsh.exe" | "pwsh") {
        let mut iter = base.into_iter();
        let mut argv = vec![iter.next().unwrap_or_default()];
        let mut expect_value = false;
        for arg in iter {
            let lower = arg.to_ascii_lowercase();
            if expect_value {
                argv.push(arg);
                expect_value = false;
                continue;
            }
            if lower == "-noexit" {
                continue;
            }
            if matches!(lower.as_str(), "-command" | "-c") {
                break; // -Command/-c consumes every remaining argument as its payload
            }
            if matches!(lower.as_str(), "-file" | "-f" | "-encodedcommand" | "-e" | "-ec") {
                return Err(RpcError::invalid_params(format!(
                    "config.shell uses {arg}, which cannot wrap a template command"
                )));
            }
            if matches!(
                lower.as_str(),
                "-executionpolicy"
                    | "-ep"
                    | "-windowstyle"
                    | "-inputformat"
                    | "-outputformat"
                    | "-configurationname"
                    | "-settingsfile"
            ) {
                argv.push(arg);
                expect_value = true;
                continue;
            }
            if !arg.starts_with('-') {
                return Err(RpcError::invalid_params(format!(
                    "config.shell has unsupported positional argument {arg:?} for PowerShell"
                )));
            }
            argv.push(arg);
        }
        if expect_value {
            return Err(RpcError::invalid_params("config.shell ends with an option missing its value"));
        }
        argv.push("-Command".into());
        argv.push(command.into());
        return Ok(argv);
    }
    let is_posix =
        matches!(exe.trim_end_matches(".exe"), "sh" | "bash" | "zsh" | "dash" | "ash" | "ksh" | "mksh" | "fish");
    let mut iter = base.into_iter();
    let mut argv = vec![iter.next().unwrap_or_default()];
    let mut expect_value = false;
    for arg in iter {
        if expect_value {
            argv.push(arg);
            expect_value = false;
            continue;
        }
        if arg == "-c" {
            break; // -c consumes the command string and any following positional args
        }
        if is_posix
            && arg.starts_with('-')
            && !arg.starts_with("--")
            && arg.len() > 2
            && arg[1..].bytes().all(|b| b.is_ascii_alphabetic())
            && arg[1..].contains('c')
        {
            let rest: String = arg[1..].chars().filter(|&ch| ch != 'c').collect();
            if !rest.is_empty() {
                argv.push(format!("-{rest}"));
            }
            break;
        }
        if is_posix && matches!(arg.as_str(), "-o" | "+o" | "-O" | "+O") {
            argv.push(arg);
            expect_value = true;
            continue;
        }
        if arg == "--" || !arg.starts_with('-') {
            return Err(RpcError::invalid_params(format!(
                "config.shell argument {arg:?} cannot safely wrap a template command"
            )));
        }
        argv.push(arg);
    }
    if expect_value {
        return Err(RpcError::invalid_params("config.shell ends with an option missing its value"));
    }
    argv.push("-c".into());
    argv.push(command.into());
    Ok(argv)
}

/// Command argv for starting `t.command` under `t.shell`, `config.shell`, or
/// the machine's default shell line.
pub fn command_argv(t: &Template, config: &crate::config::Config) -> Result<Vec<String>, RpcError> {
    if let Some(shell) = &t.shell {
        return shell_command_argv(vec![shell.clone()], &t.command);
    }
    if config.shell.is_some() {
        let base = config.shell()?;
        return shell_command_argv(base, &t.command);
    }
    Ok(crate::platform::shell_line(&t.command))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crlf_frontmatter_and_body_match_lf() {
        let text = "---\nname: reviewer\ndescription: Review code\ncommand: pi\nready: quiet\n\
                    submit: enter\nstop: ctrl-c\npaste_gap_ms: 10\n---\nFirst line.\nSecond line.\n";
        let expected = parse("reviewer", text).unwrap();
        assert_eq!(expected.body, "First line.\nSecond line.");
        assert_eq!(parse("reviewer", &text.replace('\n', "\r\n")).unwrap(), expected);
        let mixed = text.replacen("---\n", "---\r\n", 1).replace("Second line.\n", "Second line.\r\n");
        assert_eq!(parse("reviewer", &mixed).unwrap(), expected);
    }

    #[test]
    fn frontmatter_and_body_parse_like_the_spec_example() {
        let text = "---\nname: reviewer\ndescription: Read-only code review. Give it file paths and scope.\n\
                    command: pi --provider openai-codex --model gpt-6-astra --thinking high\n---\n\
                    You are a focused review agent.\nReturn findings.\n";
        let t = parse("reviewer", text).unwrap();
        assert_eq!(t.command, "pi --provider openai-codex --model gpt-6-astra --thinking high");
        assert_eq!(t.description, "Read-only code review. Give it file paths and scope.");
        assert_eq!(
            first_message(&t, "review src/relay.rs"),
            "You are a focused review agent.\nReturn findings.\n\nreview src/relay.rs"
        );
        assert!(!t.ready_when_quiet);
        assert!(parse("x", "no frontmatter").is_err());
        assert!(parse("x", "---\ndescription: d\n---\n").unwrap_err().contains("no command"));
    }

    #[test]
    fn command_argv_uses_template_shell_then_config_shell_then_platform_default() {
        let default_tpl = parse("t", "---\ncommand: echo hi\n---\n").unwrap();
        assert_eq!(
            command_argv(&default_tpl, &crate::config::Config::default()).unwrap(),
            crate::platform::shell_line("echo hi")
        );

        let ps_cfg =
            crate::config::Config { shell: Some(vec!["powershell".into(), "-NoLogo".into()]), ..Default::default() };
        assert_eq!(command_argv(&default_tpl, &ps_cfg).unwrap(), vec!["powershell", "-NoLogo", "-Command", "echo hi"]);

        let ps_noexit = crate::config::Config {
            shell: Some(vec!["powershell.exe".into(), "-NoExit".into(), "-NoLogo".into()]),
            ..Default::default()
        };
        assert_eq!(
            command_argv(&default_tpl, &ps_noexit).unwrap(),
            vec!["powershell.exe", "-NoLogo", "-Command", "echo hi"]
        );

        let ps_with_cmd = crate::config::Config {
            shell: Some(vec![
                "powershell.exe".into(),
                "-NoExit".into(),
                "-NoLogo".into(),
                "-Command".into(),
                "Write-Host".into(),
                "old".into(),
            ]),
            ..Default::default()
        };
        assert_eq!(
            command_argv(&default_tpl, &ps_with_cmd).unwrap(),
            vec!["powershell.exe", "-NoLogo", "-Command", "echo hi"]
        );

        let ps_file = crate::config::Config {
            shell: Some(vec!["powershell.exe".into(), "-File".into(), "init.ps1".into()]),
            ..Default::default()
        };
        assert!(command_argv(&default_tpl, &ps_file).is_err());

        for bad in ["", ".hidden", "../x", "..\\x", "sub\\x", "C:\\Windows\\foo", "a/b"] {
            assert!(!valid_name(bad), "must reject {bad:?}");
        }
        assert!(valid_name("reviewer-1_ok"));

        let bash_cfg = crate::config::Config { shell: Some(vec!["bash".into(), "-l".into()]), ..Default::default() };
        assert_eq!(command_argv(&default_tpl, &bash_cfg).unwrap(), vec!["bash", "-l", "-c", "echo hi"]);

        let bash_old_cmd = crate::config::Config {
            shell: Some(vec!["bash".into(), "-c".into(), "old-cmd".into(), "arg0".into()]),
            ..Default::default()
        };
        assert_eq!(command_argv(&default_tpl, &bash_old_cmd).unwrap(), vec!["bash", "-c", "echo hi"]);

        let bash_lc = crate::config::Config {
            shell: Some(vec!["bash".into(), "-lc".into(), "old-cmd".into()]),
            ..Default::default()
        };
        assert_eq!(command_argv(&default_tpl, &bash_lc).unwrap(), vec!["bash", "-l", "-c", "echo hi"]);

        let bash_script =
            crate::config::Config { shell: Some(vec!["bash".into(), "script.sh".into()]), ..Default::default() };
        assert!(command_argv(&default_tpl, &bash_script).is_err());

        let override_tpl = parse("t", "---\nshell: sh\ncommand: echo hi\n---\n").unwrap();
        assert_eq!(override_tpl.shell.as_deref(), Some("sh"));
        assert_eq!(command_argv(&override_tpl, &ps_cfg).unwrap(), vec!["sh", "-c", "echo hi"]);

        let cmd_tpl = parse("t", "---\nshell: cmd\ncommand: echo hi\n---\n").unwrap();
        assert_eq!(command_argv(&cmd_tpl, &ps_cfg).unwrap(), vec!["cmd", "/d", "/s", "/c", "echo hi"]);

        // Execute the rewritten argv on the host shell to confirm only the template command runs.
        let live_cfg = if cfg!(windows) {
            crate::config::Config {
                shell: Some(vec![
                    "powershell".into(),
                    "-NoProfile".into(),
                    "-NoExit".into(),
                    "-Command".into(),
                    "Write-Output".into(),
                    "OLD_CMD".into(),
                ]),
                ..Default::default()
            }
        } else {
            crate::config::Config {
                shell: Some(vec!["sh".into(), "-c".into(), "echo OLD_CMD".into()]),
                ..Default::default()
            }
        };
        let live_tpl = parse("t", "---\ncommand: echo NEW_CMD\n---\n").unwrap();
        let argv = command_argv(&live_tpl, &live_cfg).unwrap();
        let out = std::process::Command::new(&argv[0]).args(&argv[1..]).output().unwrap();
        assert!(out.status.success(), "{out:?}");
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(stdout.contains("NEW_CMD") && !stdout.contains("OLD_CMD"), "{stdout:?}");
    }
}
