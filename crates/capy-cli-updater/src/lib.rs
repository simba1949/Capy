//! Controlled Agent CLI install-channel detection and proxy-injected updater (SPEC §8.3).
//! Injects proxy environment strictly into the child update process — never pollutes global env.

use capy_core::{CapyError, CapyResult, ProxyProfile};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::process::Command;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InstallChannel {
    Npm,
    Pnpm,
    Brew,
    Winget,
    Native,
    Unknown,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CliInfo {
    pub cli: String,
    pub path: Option<String>,
    pub channel: InstallChannel,
    pub version: Option<String>,
    pub update_command: Option<Vec<String>>,
}

const KNOWN_CLIS: &[(&str, &str, &str)] = &[
    // (cli_name, npm_package, winget_id)
    ("claude", "@anthropic-ai/claude-code", "Anthropic.ClaudeCode"),
    ("codex", "@openai/codex", "OpenAI.Codex"),
    ("opencode", "opencode-ai", "SST.opencode"),
    ("agy", "agy", "Google.Antigravity"),
];

pub fn check_all_clis() -> Vec<CliInfo> {
    KNOWN_CLIS.iter().map(|(cli, _, _)| inspect_cli(cli)).collect()
}

pub fn inspect_cli(cli: &str) -> CliInfo {
    let bin_path = find_binary(cli);
    let channel = bin_path
        .as_deref()
        .map(|p| infer_install_channel_for_cli(cli, p))
        .unwrap_or(InstallChannel::Unknown);
    let version = bin_path.as_deref().and_then(|p| read_version(p));
    let update_command = build_update_command(cli, channel);
    CliInfo {
        cli: cli.to_owned(),
        path: bin_path.map(|p| p.to_string_lossy().into_owned()),
        channel,
        version,
        update_command,
    }
}

pub fn infer_install_channel(path: &Path) -> InstallChannel {
    let lower = path.to_string_lossy().to_lowercase();
    if lower.contains("pnpm") {
        InstallChannel::Pnpm
    } else if lower.contains("node_modules") || lower.contains("\\npm\\") || lower.contains("/npm/") {
        InstallChannel::Npm
    } else if lower.contains("homebrew") || lower.contains("linuxbrew") || lower.contains("/opt/homebrew/") {
        InstallChannel::Brew
    } else if lower.contains("winget") || lower.contains("windowsapps") {
        InstallChannel::Winget
    } else {
        InstallChannel::Unknown
    }
}

pub fn infer_install_channel_for_cli(cli: &str, path: &Path) -> InstallChannel {
    let base = infer_install_channel(path);
    if base != InstallChannel::Unknown {
        return base;
    }
    // Native self-updating installers verified via `claude update --help` and `agy --help`.
    if matches!(cli, "claude" | "agy") {
        InstallChannel::Native
    } else {
        InstallChannel::Unknown
    }
}

pub fn build_update_command(cli: &str, channel: InstallChannel) -> Option<Vec<String>> {
    let (_, npm_pkg, winget_id) = KNOWN_CLIS.iter().find(|(name, _, _)| *name == cli)?;
    match channel {
        InstallChannel::Npm => Some(vec![
            if cfg!(windows) { "npm.cmd" } else { "npm" }.to_owned(),
            "install".to_owned(),
            "-g".to_owned(),
            format!("{npm_pkg}@latest"),
        ]),
        InstallChannel::Pnpm => Some(vec![
            if cfg!(windows) { "pnpm.cmd" } else { "pnpm" }.to_owned(),
            "add".to_owned(),
            "-g".to_owned(),
            format!("{npm_pkg}@latest"),
        ]),
        InstallChannel::Brew => Some(vec![
            "brew".to_owned(),
            "upgrade".to_owned(),
            cli.to_owned(),
        ]),
        InstallChannel::Winget => Some(vec![
            "winget".to_owned(),
            "upgrade".to_owned(),
            "--id".to_owned(),
            (*winget_id).to_owned(),
        ]),
        InstallChannel::Native => match cli {
            "claude" | "agy" => Some(vec![cli.to_owned(), "update".to_owned()]),
            _ => None,
        },
        InstallChannel::Unknown => None,
    }
}

/// Execute CLI upgrade in a controlled child process with isolated proxy env vars.
pub fn run_update(cli: &str, proxy: Option<&ProxyProfile>, dry_run: bool) -> CapyResult<String> {
    let info = inspect_cli(cli);
    let Some(args) = info.update_command else {
        return Err(CapyError::NotFound(format!(
            "cannot determine update command for '{cli}' (channel: {:?})",
            info.channel
        )));
    };
    let display_cmd = args.join(" ");
    if dry_run {
        let proxy_desc = proxy.map(|p| p.url.as_str()).unwrap_or("direct");
        return Ok(format!("[dry-run] ({proxy_desc}) {display_cmd}"));
    }

    let mut cmd = Command::new(&args[0]);
    cmd.args(&args[1..]);
    if let Some(p) = proxy {
        cmd.env("HTTP_PROXY", &p.url)
            .env("HTTPS_PROXY", &p.url)
            .env("ALL_PROXY", &p.url);
        if let Some(np) = &p.no_proxy {
            cmd.env("NO_PROXY", np);
        }
    }
    let output = cmd.output().map_err(|e| {
        CapyError::Internal(format!("failed running update command '{display_cmd}': {e}"))
    })?;
    if !output.status.success() {
        return Err(CapyError::Internal(format!(
            "update failed (status {}): {}",
            output.status,
            String::from_utf8_lossy(&output.stderr)
        )));
    }
    Ok(format!(
        "Updated {cli} via {:?}:\n{}",
        info.channel,
        String::from_utf8_lossy(&output.stdout)
    ))
}

fn find_binary(cli: &str) -> Option<PathBuf> {
    let path_var = std::env::var_os("PATH")?;
    let candidates: Vec<String> = if cfg!(windows) {
        vec![format!("{cli}.cmd"), format!("{cli}.exe"), cli.to_owned()]
    } else {
        vec![cli.to_owned()]
    };
    std::env::split_paths(&path_var).find_map(|dir| {
        candidates.iter().find_map(|name| {
            let p = dir.join(name);
            p.is_file().then_some(p)
        })
    })
}

fn read_version(path: &Path) -> Option<String> {
    let out = Command::new(path).arg("--version").output().ok()?;
    if !out.status.success() {
        return None;
    }
    let s = String::from_utf8_lossy(&out.stdout).trim().to_owned();
    (!s.is_empty()).then_some(s)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn infers_install_channels_and_builds_commands() {
        assert_eq!(
            infer_install_channel(Path::new(r"C:\Users\me\AppData\Roaming\npm\claude.cmd")),
            InstallChannel::Npm
        );
        assert_eq!(
            infer_install_channel(Path::new("/Users/me/Library/pnpm/codex")),
            InstallChannel::Pnpm
        );
        assert_eq!(
            infer_install_channel(Path::new("/opt/homebrew/bin/opencode")),
            InstallChannel::Brew
        );
        assert_eq!(
            infer_install_channel(Path::new(r"C:\Program Files\WindowsApps\claude.exe")),
            InstallChannel::Winget
        );
        let cmd = build_update_command("claude", InstallChannel::Npm).unwrap();
        assert!(cmd.iter().any(|s| s.contains("@anthropic-ai/claude-code@latest")));
        assert_eq!(
            infer_install_channel_for_cli("claude", Path::new(r"C:\Users\me\.local\bin\claude.exe")),
            InstallChannel::Native
        );
        assert_eq!(
            build_update_command("claude", InstallChannel::Native).unwrap(),
            vec!["claude", "update"]
        );
        assert_eq!(
            infer_install_channel_for_cli("agy", Path::new(r"C:\Users\me\AppData\Local\agy\bin\agy.exe")),
            InstallChannel::Native
        );
        assert_eq!(
            build_update_command("agy", InstallChannel::Native).unwrap(),
            vec!["agy", "update"]
        );
    }
}
