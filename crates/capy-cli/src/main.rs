pub mod client_bind;

use anyhow::{bail, Context};
use capy_core::{CapyPaths, LoadedConfig, SecretString, TokenKind};
use capy_gateway::ipc_call;
use capy_kernel::{CredentialVault, OsKeyringVault};
use clap::{Parser, Subcommand, ValueEnum};
use serde_json::{json, Value};
use std::io::{self, Read};
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::Duration;

#[derive(Parser)]
#[command(name = "capy", version, about = "Capy local AI resource control plane CLI")]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Start the capyd daemon
    Start {
        #[arg(long)]
        foreground: bool,
    },
    /// Show daemon status and plugin health
    Status,
    /// Gracefully stop the capyd daemon
    Stop,
    /// Display token/cost usage and L1/L2/L3 quota confidence
    Usage {
        #[arg(long)]
        days: Option<i64>,
    },
    /// List projected models from Model Gateway
    Models {
        #[arg(long)]
        group: Option<String>,
    },
    /// Manage plugins
    Plugin {
        #[command(subcommand)]
        action: PluginCommands,
    },
    /// Manage OS Keychain credentials (never written to config or SQLite)
    Cred {
        #[command(subcommand)]
        action: CredCommands,
    },
    /// Manage local/session/remote virtual tokens
    Token {
        #[command(subcommand)]
        action: TokenCommands,
    },
    /// Manage modular TOML configuration
    Config {
        #[command(subcommand)]
        action: ConfigCommands,
    },
    /// Run a command with an ephemeral session token and route override (no disk edits)
    Run {
        #[arg(long)]
        route: Option<String>,
        #[arg(last = true, required = true)]
        cmd: Vec<String>,
    },
    /// Persist or restore client gateway bindings with automatic snapshots
    Client {
        #[command(subcommand)]
        action: ClientCommands,
    },
    /// Read-only 4D discovery of CLIs, login indicators, env providers, and local inference ports
    Discover {
        /// Explicitly migrate selected discovered provider IDs into OS Keychain & providers.d/
        #[arg(long = "apply")]
        apply: Vec<String>,
    },
    /// Check or update native Agent CLIs with isolated proxy environment
    Cli {
        #[command(subcommand)]
        action: CliCommands,
    },
    /// Inspect Agent Gateway native agents and persisted ACP sessions
    Agent {
        #[command(subcommand)]
        action: AgentCommands,
    },
    /// Evaluate a prompt through the System One Decision Gateway
    Decision {
        prompt: String,
        #[arg(long)]
        workspace_edits: bool,
        #[arg(long)]
        persistent: bool,
    },
}

#[derive(Subcommand)]
enum CliCommands {
    Check,
    Update {
        cli: String,
        #[arg(long)]
        proxy: Option<String>,
        #[arg(long)]
        dry_run: bool,
    },
}

#[derive(Subcommand)]
enum AgentCommands {
    List,
    Sessions,
}

#[derive(Subcommand)]
enum PluginCommands {
    List,
}

#[derive(Subcommand)]
enum CredCommands {
    /// Store secret into OS Keychain (reads secret from stdin)
    Set {
        id: String,
    },
    /// Delete secret from OS Keychain
    Delete {
        id: String,
    },
    /// Check if credential exists in OS Keychain
    Exists {
        id: String,
    },
}

#[derive(Clone, Copy, ValueEnum)]
enum CliTokenKind {
    Local,
    Session,
    Remote,
}

impl From<CliTokenKind> for TokenKind {
    fn from(k: CliTokenKind) -> Self {
        match k {
            CliTokenKind::Local => TokenKind::Local,
            CliTokenKind::Session => TokenKind::Session,
            CliTokenKind::Remote => TokenKind::Remote,
        }
    }
}

#[derive(Subcommand)]
enum TokenCommands {
    Create {
        #[arg(long, value_enum, default_value = "local")]
        kind: CliTokenKind,
        #[arg(long, default_value = "cli")]
        label: String,
        #[arg(long)]
        route: Option<String>,
        #[arg(long)]
        daily_budget: Option<f64>,
        #[arg(long = "allow-model")]
        allowed_models: Vec<String>,
        #[arg(long)]
        rpm: Option<u32>,
        #[arg(long)]
        allow_agents: bool,
    },
    List,
    Revoke {
        target: String,
    },
}

#[derive(Subcommand)]
enum ConfigCommands {
    /// Initialize ~/.capy directory structure and starter TOML files
    Init,
    /// Validate all TOML configs without reloading daemon
    Validate,
    /// Ask running daemon to atomically validate and reload config
    Reload,
}

#[derive(Clone, Copy, ValueEnum)]
enum ClientTarget {
    ClaudeCode,
    Opencode,
}

#[derive(Subcommand)]
enum ClientCommands {
    Bind {
        target: ClientTarget,
        #[arg(long)]
        model: Option<String>,
        #[arg(long)]
        token: Option<String>,
    },
    Unbind {
        target: ClientTarget,
    },
    Status {
        target: ClientTarget,
    },
}

fn ipc_endpoint(paths: &CapyPaths) -> String {
    std::fs::read_to_string(paths.ipc_meta_file())
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| paths.default_ipc_endpoint())
}

fn find_capyd_bin() -> PathBuf {
    if let Ok(exe) = std::env::current_exe() {
        if let Some(dir) = exe.parent() {
            let name = if cfg!(windows) { "capyd.exe" } else { "capyd" };
            let sibling = dir.join(name);
            if sibling.exists() {
                return sibling;
            }
        }
    }
    PathBuf::from("capyd")
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    let paths = CapyPaths::resolve();

    match cli.command {
        Commands::Start { foreground } => {
            let bin = find_capyd_bin();
            if foreground {
                let status = Command::new(&bin)
                    .status()
                    .with_context(|| format!("failed to run {}", bin.display()))?;
                if !status.success() {
                    bail!("capyd exited with status {status}");
                }
            } else {
                Command::new(&bin)
                    .stdin(Stdio::null())
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .spawn()
                    .with_context(|| format!("failed to start {}", bin.display()))?;
                let ep = ipc_endpoint(&paths);
                for _ in 0..30 {
                    if ipc_call(&ep, "status", json!({})).await.is_ok() {
                        println!("capyd started (home: {})", paths.root.display());
                        return Ok(());
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                println!("capyd launched; check logs in {}", paths.logs_dir.display());
            }
        }
        Commands::Status => {
            let res = ipc_call(&ipc_endpoint(&paths), "status", json!({})).await?;
            println!("{}", serde_json::to_string_pretty(&res)?);
        }
        Commands::Stop => {
            let res = ipc_call(&ipc_endpoint(&paths), "shutdown", json!({})).await?;
            println!("{}", serde_json::to_string_pretty(&res)?);
        }
        Commands::Usage { days } => {
            let res = ipc_call(&ipc_endpoint(&paths), "usage", json!({"days": days})).await?;
            print_usage(&res);
        }
        Commands::Models { group } => {
            let res = ipc_call(&ipc_endpoint(&paths), "models/list", json!({"group": group})).await?;
            if let Some(arr) = res.get("models").and_then(Value::as_array) {
                for m in arr {
                    let id = m.get("id").and_then(Value::as_str).unwrap_or("");
                    let owner = m.get("owned_by").and_then(Value::as_str).unwrap_or("");
                    println!("{id:<40} (group: {owner})");
                }
            }
        }
        Commands::Plugin { action } => match action {
            PluginCommands::List => {
                let res = ipc_call(&ipc_endpoint(&paths), "plugins/list", json!({})).await?;
                println!("{}", serde_json::to_string_pretty(&res)?);
            }
        },
        Commands::Cred { action } => {
            let vault = OsKeyringVault::default_service();
            match action {
                CredCommands::Set { id } => {
                    eprint!("Enter secret for '{id}' (then EOF/Enter): ");
                    let mut buf = String::new();
                    io::stdin().read_to_string(&mut buf)?;
                    let trimmed = buf.trim().to_owned();
                    if trimmed.is_empty() {
                        bail!("empty secret rejected");
                    }
                    vault.set_secret(&id, &SecretString::new(trimmed))?;
                    println!("Stored credential '{id}' securely in OS keyring.");
                }
                CredCommands::Delete { id } => {
                    vault.delete_secret(&id)?;
                    println!("Deleted credential '{id}' from OS keyring.");
                }
                CredCommands::Exists { id } => {
                    println!(
                        "credential '{id}': {}",
                        if vault.exists(&id) { "present" } else { "missing" }
                    );
                }
            }
        }
        Commands::Token { action } => {
            let ep = ipc_endpoint(&paths);
            match action {
                TokenCommands::Create {
                    kind,
                    label,
                    route,
                    daily_budget,
                    allowed_models,
                    rpm,
                    allow_agents,
                } => {
                    let tk: TokenKind = kind.into();
                    let res = ipc_call(
                        &ep,
                        "tokens/create",
                        json!({
                            "kind": tk,
                            "label": label,
                            "route_override": route,
                            "daily_budget_usd": daily_budget,
                            "allowed_models": allowed_models,
                            "rpm_limit": rpm,
                            "allow_agents": allow_agents,
                        }),
                    )
                    .await?;
                    let raw = res.get("token").and_then(Value::as_str).unwrap_or("");
                    println!("Token (shown once — save now): {raw}");
                }
                TokenCommands::List => {
                    let res = ipc_call(&ep, "tokens/list", json!({})).await?;
                    println!("{}", serde_json::to_string_pretty(&res)?);
                }
                TokenCommands::Revoke { target } => {
                    let res = ipc_call(&ep, "tokens/revoke", json!({"target": target})).await?;
                    println!("{}", serde_json::to_string_pretty(&res)?);
                }
            }
        }
        Commands::Config { action } => match action {
            ConfigCommands::Init => {
                LoadedConfig::write_default_configs(&paths)?;
                println!("Initialized Capy config under {}", paths.root.display());
            }
            ConfigCommands::Validate => {
                let cfg = LoadedConfig::load(&paths)?;
                println!(
                    "Config OK: {} providers, {} accounts, {} models, {} routes, {} proxies",
                    cfg.providers.len(),
                    cfg.accounts.len(),
                    cfg.models.len(),
                    cfg.routes.len(),
                    cfg.proxies.len(),
                );
            }
            ConfigCommands::Reload => {
                let res = ipc_call(&ipc_endpoint(&paths), "config/reload", json!({})).await?;
                println!("{}", serde_json::to_string_pretty(&res)?);
            }
        },
        Commands::Run { route, cmd } => {
            let cfg = LoadedConfig::load(&paths)?;
            let gateway_url = format!("http://{}:{}", cfg.core.server.host, cfg.core.server.port);
            let ep = ipc_endpoint(&paths);
            let tok_res = ipc_call(
                &ep,
                "tokens/create",
                json!({
                    "kind": "session",
                    "label": format!("run:{}", cmd[0]),
                    "route_override": route,
                }),
            )
            .await
            .context("capyd must be running for `capy run`")?;
            let sess_token = tok_res
                .get("token")
                .and_then(Value::as_str)
                .context("missing session token in daemon response")?
                .to_owned();
            let sess_id = tok_res
                .get("record")
                .and_then(|r| r.get("id"))
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();

            let mut child_cmd = Command::new(&cmd[0]);
            child_cmd.args(&cmd[1..]);
            child_cmd
                .env("OPENAI_BASE_URL", format!("{gateway_url}/v1"))
                .env("OPENAI_API_KEY", &sess_token)
                .env("ANTHROPIC_BASE_URL", &gateway_url)
                .env("ANTHROPIC_AUTH_TOKEN", &sess_token)
                .env("ANTHROPIC_API_KEY", &sess_token);
            if let Some(r) = &route {
                child_cmd.env("CAPY_ROUTE", r);
            }

            let status = child_cmd.status();
            // Always revoke ephemeral session token when child exits.
            if !sess_id.is_empty() {
                let _ = ipc_call(&ep, "tokens/revoke", json!({"target": sess_id})).await;
            }
            let exit = status.with_context(|| format!("failed to execute '{}'", cmd[0]))?;
            if !exit.success() {
                std::process::exit(exit.code().unwrap_or(1));
            }
        }
        Commands::Client { action } => {
            let cfg = LoadedConfig::load(&paths)?;
            let gateway_url = format!("http://{}:{}", cfg.core.server.host, cfg.core.server.port);
            match action {
                ClientCommands::Bind {
                    target,
                    model,
                    token,
                } => {
                    let tok = match token {
                        Some(t) => t,
                        None => {
                            let ep = ipc_endpoint(&paths);
                            let res = ipc_call(
                                &ep,
                                "tokens/create",
                                json!({
                                    "kind": "local",
                                    "label": match target {
                                        ClientTarget::ClaudeCode => "client:claude-code",
                                        ClientTarget::Opencode => "client:opencode",
                                    }
                                }),
                            )
                            .await
                            .context("pass --token or start capyd first to mint a local token")?;
                            res.get("token")
                                .and_then(Value::as_str)
                                .context("missing token")?
                                .to_owned()
                        }
                    };
                    match target {
                        ClientTarget::ClaudeCode => {
                            let p = client_bind::bind_claude_code(
                                &paths,
                                &gateway_url,
                                &tok,
                                model.as_deref(),
                            )?;
                            println!("Bound Claude Code ({}) -> {}", p.display(), gateway_url);
                        }
                        ClientTarget::Opencode => {
                            let groups: Vec<String> = {
                                let mut gs: Vec<String> = cfg
                                    .providers
                                    .iter()
                                    .map(|p| p.group.clone())
                                    .collect();
                                gs.push("capy".to_owned());
                                gs.sort();
                                gs.dedup();
                                gs
                            };
                            let p = client_bind::bind_opencode(
                                &paths,
                                &gateway_url,
                                &tok,
                                &groups,
                                &cfg.models,
                            )?;
                            println!("Bound OpenCode ({}) -> {}/v1/g/<group>", p.display(), gateway_url);
                        }
                    }
                }
                ClientCommands::Unbind { target } => {
                    let name = match target {
                        ClientTarget::ClaudeCode => "claude-code",
                        ClientTarget::Opencode => "opencode",
                    };
                    client_bind::unbind_client(&paths, name)?;
                    println!("Restored original configuration for {name}.");
                }
                ClientCommands::Status { target } => {
                    let name = match target {
                        ClientTarget::ClaudeCode => "claude-code",
                        ClientTarget::Opencode => "opencode",
                    };
                    println!("{}", client_bind::client_status(&paths, name));
                }
            }
        }
        Commands::Discover { apply } => {
            let report = capy_discovery::scan_environment().await;
            capy_discovery::save_report(&paths, &report)?;
            println!("{}", serde_json::to_string_pretty(&report)?);
            if !apply.is_empty() {
                let vault = OsKeyringVault::default_service();
                for target_id in apply {
                    if let Some(env_p) = report.env_providers.iter().find(|p| p.provider_id == target_id) {
                        let out = capy_discovery::apply_discovered_env_provider(&paths, env_p, &vault)?;
                        println!("Migrated '{}' to OS keyring and wrote {}", target_id, out.display());
                    } else if let Some(srv) = report.local_servers.iter().find(|s| s.id == target_id) {
                        let out = capy_discovery::apply_discovered_local_server(&paths, srv)?;
                        println!("Added local server '{}' at {}", target_id, out.display());
                    } else {
                        bail!("discovered target '{target_id}' not found in current scan");
                    }
                }
            }
        }
        Commands::Cli { action } => match action {
            CliCommands::Check => {
                let items = capy_cli_updater::check_all_clis();
                println!("{}", serde_json::to_string_pretty(&items)?);
            }
            CliCommands::Update {
                cli,
                proxy,
                dry_run,
            } => {
                let cfg = LoadedConfig::load(&paths)?;
                let profile = match proxy.as_deref() {
                    Some("direct") | None => None,
                    Some(name) => Some(
                        cfg.proxies
                            .get(name)
                            .with_context(|| format!("proxy profile '{name}' not found in proxies.toml"))?,
                    ),
                };
                let msg = capy_cli_updater::run_update(&cli, profile, dry_run)?;
                println!("{msg}");
            }
        },
        Commands::Agent { action } => {
            let ep = ipc_endpoint(&paths);
            let res = match action {
                AgentCommands::List => ipc_call(&ep, "agents/list", json!({})).await?,
                AgentCommands::Sessions => ipc_call(&ep, "agents/sessions", json!({})).await?,
            };
            println!("{}", serde_json::to_string_pretty(&res)?);
        }
        Commands::Decision {
            prompt,
            workspace_edits,
            persistent,
        } => {
            let res = ipc_call(
                &ipc_endpoint(&paths),
                "decision/evaluate",
                json!({
                    "prompt": prompt,
                    "has_workspace_edits": workspace_edits,
                    "requires_persistent_session": persistent,
                }),
            )
            .await?;
            println!("{}", serde_json::to_string_pretty(&res)?);
        }
    }
    Ok(())
}

fn print_usage(res: &Value) {
    println!("{:<14} {:<10} {:<26} {:>6} {:>10} {:>10} {:>10}  {}",
        "PROVIDER", "ACCOUNT", "MODEL", "REQS", "INPUT", "OUTPUT", "COST($)", "CONFIDENCE");
    if let Some(rows) = res.get("usage").and_then(Value::as_array) {
        if rows.is_empty() {
            println!("(no usage recorded yet)");
        }
        for r in rows {
            println!(
                "{:<14} {:<10} {:<26} {:>6} {:>10} {:>10} {:>10.4}  {}",
                r.get("provider_id").and_then(Value::as_str).unwrap_or("-"),
                r.get("account_id").and_then(Value::as_str).unwrap_or("-"),
                r.get("model_id").and_then(Value::as_str).unwrap_or("-"),
                r.get("requests").and_then(Value::as_u64).unwrap_or(0),
                r.get("input_tokens").and_then(Value::as_u64).unwrap_or(0),
                r.get("output_tokens").and_then(Value::as_u64).unwrap_or(0),
                r.get("cost_usd").and_then(Value::as_f64).unwrap_or(0.0),
                r.get("confidence").and_then(Value::as_str).unwrap_or("-"),
            );
        }
    }
    if let Some(buckets) = res.get("quota_buckets").and_then(Value::as_array) {
        if !buckets.is_empty() {
            println!("\nQuota Buckets:");
            for b in buckets {
                let id = b.get("id").and_then(Value::as_str).unwrap_or("-");
                let sub = b.get("subscription_id").and_then(Value::as_str).unwrap_or("-");
                let conf = b.get("confidence").and_then(Value::as_str).unwrap_or("-");
                let rem = b.get("remaining").and_then(Value::as_f64);
                let reset = b.get("reset_at").and_then(Value::as_str).unwrap_or("-");
                println!("  {id} ({sub}) | confidence={conf} | remaining={rem:?} | reset_at={reset}");
            }
        }
    }
}
