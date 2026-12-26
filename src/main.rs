use std::io::IsTerminal;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;

use clap::{Parser, Subcommand, ValueEnum};
use philia_plugin::PluginManager;
use philia_project::{
  ConfigSchemaProvider, PhiliaRpcRole, PhiliaRpcType, ProjectManager, sync_schema_into_philia_yml,
};
use philia_rs_app_template::app::cleanup_standalone_manager_socket;
use philia_rs_app_template::{
  AppProjectConfig, Project, register_plugins, start_standalone_manager_rpc,
};
use philia_util::{PhiliaError, Result};
use tracing::warn;
use tracing_subscriber::EnvFilter;

#[derive(Debug, Clone, Copy, ValueEnum)]
enum RpcTypeArg {
  Socket,
  Websocket,
  Http,
}

impl From<RpcTypeArg> for PhiliaRpcType {
  fn from(value: RpcTypeArg) -> Self {
    match value {
      RpcTypeArg::Socket => Self::Socket,
      RpcTypeArg::Websocket => Self::WebSocket,
      RpcTypeArg::Http => Self::Http,
    }
  }
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum RpcRoleArg {
  Client,
  Server,
}

impl From<RpcRoleArg> for PhiliaRpcRole {
  fn from(value: RpcRoleArg) -> Self {
    match value {
      RpcRoleArg::Client => Self::Client,
      RpcRoleArg::Server => Self::Server,
    }
  }
}

#[derive(Debug, Parser)]
#[command(
  name = "philia-rs-app-template",
  version,
  about = "Philia Rust application plugin template runtime"
)]
struct Cli {
  /// Optional path to config.yml (overrides positional dir/file or PHILIA_CONFIG)
  #[arg(short, long, global = true)]
  config: Option<PathBuf>,

  #[command(subcommand)]
  command: Option<Commands>,
}

#[derive(Debug, Subcommand)]
enum Commands {
  /// Start the plugin application project from a directory or config.yml file
  Run {
    /// Directory containing config.yml, or direct path to config.yml [default: .]
    dir: Option<PathBuf>,
    /// Validate configuration, start, and immediately stop cleanly
    #[arg(long)]
    dry_run: bool,
  },
  /// Validate an application config.yml file
  Check {
    /// Path to config.yml (or project directory containing config.yml) [default: config.yml]
    file: Option<PathBuf>,
  },
  /// Generate a starter config.yml in the target directory
  Init {
    /// Target project directory [default: .]
    dir: Option<PathBuf>,
    /// Application project name
    #[arg(long, default_value = "Template")]
    name: String,
    /// Philia RPC transport protocol
    #[arg(long, value_enum, default_value_t = RpcTypeArg::Socket)]
    rpc_type: RpcTypeArg,
    /// Philia RPC connection role
    #[arg(long, value_enum, default_value_t = RpcRoleArg::Client)]
    role: RpcRoleArg,
    /// Target endpoint(s) (comma-separated for Client; path or port for Server)
    #[arg(long)]
    target: Option<String>,
    /// Command prefix override (default "/")
    #[arg(long)]
    prefix: Option<String>,
    /// Command argument separator override (default " ")
    #[arg(long)]
    split: Option<String>,
    /// Overwrite an existing config.yml if present
    #[arg(long)]
    force: bool,
  },
  /// List all built-in registered plugins
  Plugins,
  /// Export declarative JSON Schema Draft 2020-12 + x-philia for TUI and WebUI forms
  ExportSchema {
    /// Optional output JSON file path (prints pretty JSON to stdout when omitted unless --sync/--check is used)
    #[arg(long)]
    out: Option<PathBuf>,
    /// Synchronize the exported schema directly into philia.yml under `schema:`
    #[arg(long)]
    sync: bool,
    /// Verify that philia.yml is strictly synchronized with ConfigSchemaProvider
    #[arg(long)]
    check: bool,
    /// Sync or check the repository manifest (philia.yml)
    #[arg(long)]
    manifest: bool,
    /// Optional path to philia.yml when using --sync or --check [default: philia.yml]
    #[arg(long, default_value = "philia.yml")]
    manifest_path: PathBuf,
    /// Default application instance name embedded in the schema
    #[arg(long, default_value = "Template")]
    name: String,
  },
}

fn non_empty_env_path(var_name: &str) -> Option<PathBuf> {
  let raw = std::env::var_os(var_name)?;
  if let Some(utf8) = raw.to_str() {
    let trimmed = utf8.trim();
    if trimmed.is_empty() {
      None
    } else {
      Some(PathBuf::from(trimmed))
    }
  } else if raw.is_empty() {
    None
  } else {
    Some(PathBuf::from(raw))
  }
}

fn is_env_truthy(var_name: &str) -> bool {
  let Some(raw) = std::env::var_os(var_name) else {
    return false;
  };
  if let Some(s) = raw.to_str() {
    let trimmed = s.trim();
    !trimmed.is_empty() && trimmed != "0" && !trimmed.eq_ignore_ascii_case("false")
  } else {
    !raw.is_empty()
  }
}

fn is_yaml_extension(path: &Path) -> bool {
  path
    .extension()
    .and_then(|e| e.to_str())
    .is_some_and(|e| e.eq_ignore_ascii_case("yml") || e.eq_ignore_ascii_case("yaml"))
}

fn resolve_config_and_dir(
  positional: Option<&Path>,
  explicit_cfg: Option<&Path>,
  default_input: &str,
) -> (PathBuf, PathBuf) {
  let effective = if let Some(cfg) = explicit_cfg {
    cfg.to_path_buf()
  } else if let Some(pos) = positional {
    pos.to_path_buf()
  } else if let Some(env_cfg) = non_empty_env_path("PHILIA_CONFIG")
    .or_else(|| non_empty_env_path("PHILIA_CONFIG_PATH"))
    .or_else(|| non_empty_env_path("PHILIA_PROJECT_DIR"))
  {
    env_cfg
  } else {
    PathBuf::from(default_input)
  };

  if effective.is_file() || (!effective.is_dir() && is_yaml_extension(&effective)) {
    let final_cfg = if !effective.exists()
      && effective
        .file_name()
        .and_then(|s| s.to_str())
        .is_some_and(|n| n.eq_ignore_ascii_case("config.yml"))
    {
      let alt = effective.with_file_name("config.yaml");
      if alt.is_file() { alt } else { effective }
    } else {
      effective
    };
    let base = final_cfg
      .parent()
      .filter(|p| !p.as_os_str().is_empty())
      .unwrap_or_else(|| Path::new("."))
      .to_path_buf();
    (final_cfg, base)
  } else {
    let yml = effective.join("config.yml");
    let yaml = effective.join("config.yaml");
    let chosen = if !yml.is_file() && yaml.is_file() {
      yaml
    } else {
      yml
    };
    (chosen, effective)
  }
}

#[cfg(unix)]
async fn wait_for_shutdown_signal() {
  use tokio::signal::unix::{SignalKind, signal};

  let mut sigint = signal(SignalKind::interrupt()).ok();
  let mut sigterm = signal(SignalKind::terminate()).ok();

  match (&mut sigint, &mut sigterm) {
    (Some(int_stream), Some(term_stream)) => {
      tokio::select! {
        _ = int_stream.recv() => {}
        _ = term_stream.recv() => {}
      }
    }
    (Some(int_stream), None) => {
      let _ = int_stream.recv().await;
    }
    (None, Some(term_stream)) => {
      let _ = term_stream.recv().await;
    }
    (None, None) => {
      let _ = tokio::signal::ctrl_c().await;
    }
  }
}

#[cfg(windows)]
async fn wait_for_shutdown_signal() {
  use tokio::signal::windows::{ctrl_break, ctrl_c, ctrl_close, ctrl_shutdown};

  let Ok(mut c_int) = ctrl_c() else {
    let _ = tokio::signal::ctrl_c().await;
    return;
  };
  let mut c_break = ctrl_break().ok();
  let mut c_close = ctrl_close().ok();
  let mut c_shutdown = ctrl_shutdown().ok();

  tokio::select! {
    _ = c_int.recv() => {}
    _ = async {
      match &mut c_break {
        Some(s) => { let _ = s.recv().await; }
        None => std::future::pending::<()>().await,
      }
    } => {}
    _ = async {
      match &mut c_close {
        Some(s) => { let _ = s.recv().await; }
        None => std::future::pending::<()>().await,
      }
    } => {}
    _ = async {
      match &mut c_shutdown {
        Some(s) => { let _ = s.recv().await; }
        None => std::future::pending::<()>().await,
      }
    } => {}
  }
}

#[cfg(not(any(unix, windows)))]
async fn wait_for_shutdown_signal() {
  let _ = tokio::signal::ctrl_c().await;
}

const MANIFEST_SCHEMA_HEADER: &str =
  "# yaml-language-server: $schema=https://p.trss.me/schema/philia-manifest.schema.json\n";

fn ensure_manifest_header(manifest_path: &Path) -> Result<()> {
  let raw = std::fs::read_to_string(manifest_path)
    .map_err(|e| PhiliaError::msg(format!("failed to read {}: {e}", manifest_path.display())))?;
  let content = raw.replace("\r\n", "\n");
  if !content.starts_with(MANIFEST_SCHEMA_HEADER) || raw != content {
    let body = content
      .strip_prefix("# yaml-language-server:")
      .and_then(|s| s.split_once('\n').map(|(_, rest)| rest))
      .unwrap_or(&content);
    let updated = format!("{MANIFEST_SCHEMA_HEADER}{body}");
    std::fs::write(manifest_path, updated)
      .map_err(|e| PhiliaError::msg(format!("failed to write {}: {e}", manifest_path.display())))?;
  }
  Ok(())
}

fn check_manifest_in_sync(manifest_path: &Path, schema: &serde_json::Value) -> Result<()> {
  let original = std::fs::read_to_string(manifest_path)
    .map_err(|e| PhiliaError::msg(format!("failed to read {}: {e}", manifest_path.display())))?
    .replace("\r\n", "\n");
  if !original.starts_with(MANIFEST_SCHEMA_HEADER) {
    return Err(PhiliaError::msg(format!(
      "{} is missing the yaml-language-server schema header on line 1",
      manifest_path.display()
    )));
  }
  let tmp_path = std::env::temp_dir().join(format!(
    "philia-template-manifest-check-{}-{}.yml",
    std::process::id(),
    philia_util::new_ulid()
  ));
  std::fs::write(&tmp_path, &original)
    .map_err(|e| PhiliaError::msg(format!("failed to write temp manifest: {e}")))?;
  sync_schema_into_philia_yml(&tmp_path, schema)?;
  ensure_manifest_header(&tmp_path)?;
  let expected = std::fs::read_to_string(&tmp_path)
    .map_err(|e| PhiliaError::msg(format!("failed to read temp manifest: {e}")))?
    .replace("\r\n", "\n");
  let _ = std::fs::remove_file(&tmp_path);

  if original != expected {
    return Err(PhiliaError::msg(format!(
      "{} is out of sync with ConfigSchemaProvider; run `export-schema --manifest --sync`",
      manifest_path.display()
    )));
  }
  Ok(())
}

async fn run_cli(cli: Cli) -> Result<()> {
  let explicit_cfg = cli.config.as_deref();
  match cli.command {
    None => {
      use clap::CommandFactory;
      let mut cmd = Cli::command();
      let _ = cmd.print_help();
      println!();
      Ok(())
    }
    Some(Commands::Plugins) => {
      let mut mgr = PluginManager::default();
      register_plugins(&mut mgr);
      println!("Registered plugins ({}):", mgr.plugin_names().len());
      for name in mgr.plugin_names() {
        println!("  - {name}");
      }
      Ok(())
    }
    Some(Commands::ExportSchema {
      out,
      sync,
      check,
      manifest,
      manifest_path,
      name,
    }) => {
      let schema = AppProjectConfig::config_schema(&name);
      let pretty = serde_json::to_string_pretty(&schema)
        .map_err(|e| PhiliaError::msg(format!("failed to serialize schema JSON: {e}")))?;
      if let Some(ref out_path) = out {
        if let Some(parent) = out_path.parent()
          && !parent.as_os_str().is_empty()
        {
          std::fs::create_dir_all(parent)
            .map_err(|e| PhiliaError::msg(format!("failed to create {}: {e}", parent.display())))?;
        }
        std::fs::write(out_path, format!("{pretty}\n"))
          .map_err(|e| PhiliaError::msg(format!("failed to write {}: {e}", out_path.display())))?;
      }
      if check {
        check_manifest_in_sync(&manifest_path, &schema)?;
        println!("OK: {} is in sync", manifest_path.display());
        return Ok(());
      }
      if sync || manifest {
        if !manifest_path.exists() {
          let starter = format!(
            "{MANIFEST_SCHEMA_HEADER}name: philia-rs-app-template\nruntime: rust\ntype: app\nrole: app\nbin: philia-rs-app-template\ndesc: Official Rust application plugin template for Philia\ndescription: Official Rust application plugin template for Philia\n"
          );
          std::fs::write(&manifest_path, starter).map_err(|e| {
            PhiliaError::msg(format!("failed to create {}: {e}", manifest_path.display()))
          })?;
        }
        sync_schema_into_philia_yml(&manifest_path, &schema)?;
        ensure_manifest_header(&manifest_path)?;
        return Ok(());
      }
      if out.is_none() {
        println!("{pretty}");
      }
      Ok(())
    }
    Some(Commands::Check { file }) => {
      let (cfg_path, _) = resolve_config_and_dir(file.as_deref(), explicit_cfg, "config.yml");
      let cfg = AppProjectConfig::load_from_file(&cfg_path)?;
      println!("OK: {} ({})", cfg.name, cfg_path.display());
      Ok(())
    }
    Some(Commands::Init {
      dir,
      name,
      rpc_type,
      role,
      target,
      prefix,
      split,
      force,
    }) => {
      let target_dir = dir.unwrap_or_else(|| PathBuf::from("."));
      std::fs::create_dir_all(&target_dir)
        .map_err(|e| PhiliaError::msg(format!("failed to create {}: {e}", target_dir.display())))?;

      let cfg_path = if let Some(cfg) = explicit_cfg {
        if cfg.is_dir() {
          cfg.join("config.yml")
        } else {
          cfg.to_path_buf()
        }
      } else {
        target_dir.join("config.yml")
      };

      if let Some(parent) = cfg_path.parent()
        && !parent.as_os_str().is_empty()
      {
        std::fs::create_dir_all(parent)
          .map_err(|e| PhiliaError::msg(format!("failed to create {}: {e}", parent.display())))?;
      }

      if cfg_path.exists() && !force {
        return Err(PhiliaError::msg(format!(
          "{} already exists (pass --force to overwrite)",
          cfg_path.display()
        )));
      }

      let rpc_type_val = PhiliaRpcType::from(rpc_type);
      let role_val = PhiliaRpcRole::from(role);
      let default_target = match (rpc_type_val, role_val) {
        (PhiliaRpcType::Socket, PhiliaRpcRole::Client) => "Impl/NapCat",
        (PhiliaRpcType::Socket, PhiliaRpcRole::Server) => "Philia",
        (PhiliaRpcType::WebSocket, PhiliaRpcRole::Client) => "ws://127.0.0.1:9400",
        (PhiliaRpcType::WebSocket, PhiliaRpcRole::Server) => "9400",
        (PhiliaRpcType::Http, PhiliaRpcRole::Client) => "http://127.0.0.1:9400",
        (PhiliaRpcType::Http, PhiliaRpcRole::Server) => "9400",
      };
      let chosen_target = target.as_deref().unwrap_or(default_target);
      let mut cfg =
        AppProjectConfig::default_template(name, rpc_type_val, role_val, chosen_target)?;
      if let Some(p) = prefix {
        cfg.command.prefix = p;
      }
      if let Some(s) = split {
        cfg.command.split = s;
      }
      cfg.verify()?;
      let yaml = cfg.to_yaml_string()?;
      std::fs::write(&cfg_path, yaml)
        .map_err(|e| PhiliaError::msg(format!("failed to write {}: {e}", cfg_path.display())))?;
      println!("Created {}", cfg_path.display());
      Ok(())
    }
    Some(Commands::Run { dir, dry_run }) => {
      let (cfg_path, base_dir) = resolve_config_and_dir(dir.as_deref(), explicit_cfg, ".");
      let cfg = AppProjectConfig::load_from_file(&cfg_path)?;
      let mgr_cfg = cfg.manager.clone().unwrap_or_default();
      let project = Arc::new(Project::new(cfg, base_dir.clone())?);
      let manager = ProjectManager::new(project, mgr_cfg)?;
      manager.start().await?;
      if dry_run {
        manager.stop().await?;
        return Ok(());
      }

      let hosted = is_env_truthy("PHILIA_MANAGER_HOSTED") || is_env_truthy("PHILIA_MANAGED");
      let mgr_rpc = if hosted {
        None
      } else {
        match start_standalone_manager_rpc(&manager, &base_dir).await {
          Ok(res) => Some(res),
          Err(err) => {
            warn!(
              error = %err,
              "standalone Manager RPC endpoint could not be bound; continuing without Manager socket"
            );
            None
          }
        }
      };

      if let Some((mgr_srv, stop_notify)) = mgr_rpc {
        tokio::select! {
          () = wait_for_shutdown_signal() => {}
          () = stop_notify.notified() => {}
        }
        mgr_srv.close().await;
        cleanup_standalone_manager_socket(&manager, &base_dir);
      } else {
        wait_for_shutdown_signal().await;
      }
      manager.stop().await?;
      Ok(())
    }
  }
}

fn build_env_filter() -> EnvFilter {
  if let Ok(raw) = std::env::var("PHILIA_LOG") {
    let trimmed = raw.trim();
    if !trimmed.is_empty()
      && let Ok(filter) = EnvFilter::try_new(trimmed)
    {
      return filter;
    }
  }
  if let Ok(raw) = std::env::var("RUST_LOG") {
    let trimmed = raw.trim();
    if !trimmed.is_empty()
      && let Ok(filter) = EnvFilter::try_new(trimmed)
    {
      return filter;
    }
  }
  EnvFilter::new("info")
}

#[tokio::main]
async fn main() -> ExitCode {
  let use_ansi = std::env::var_os("NO_COLOR").is_none()
    && !is_env_truthy("PHILIA_MANAGER_HOSTED")
    && !is_env_truthy("PHILIA_MANAGED")
    && std::io::stdout().is_terminal();
  let _ = tracing_subscriber::fmt()
    .with_env_filter(build_env_filter())
    .with_ansi(use_ansi)
    .try_init();

  let cli = Cli::parse();
  match run_cli(cli).await {
    Ok(()) => ExitCode::SUCCESS,
    Err(err) => {
      eprintln!("error: {err}");
      ExitCode::FAILURE
    }
  }
}
