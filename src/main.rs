use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;

use clap::{Parser, Subcommand, ValueEnum};
use philia_plugin::PluginManager;
use philia_project::{PhiliaRpcRole, PhiliaRpcType, ProjectManager};
use philia_rs_app_template::{AppProjectConfig, Project, register_plugins};
use philia_util::{PhiliaError, Result};
use tracing_subscriber::EnvFilter;

#[derive(Debug, Clone, Copy, ValueEnum)]
enum RpcTypeArg {
  Socket,
  Websocket,
}

impl From<RpcTypeArg> for PhiliaRpcType {
  fn from(value: RpcTypeArg) -> Self {
    match value {
      RpcTypeArg::Socket => Self::Socket,
      RpcTypeArg::Websocket => Self::WebSocket,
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
  #[command(subcommand)]
  command: Option<Commands>,
}

#[derive(Debug, Subcommand)]
enum Commands {
  /// Start the plugin application project from a directory or config.yml file
  Run {
    /// Directory containing config.yml, or direct path to config.yml
    #[arg(default_value = ".")]
    dir: PathBuf,
    /// Validate configuration, start, and immediately stop cleanly
    #[arg(long)]
    dry_run: bool,
  },
  /// Validate an application config.yml file
  Check {
    /// Path to config.yml (or project directory containing config.yml)
    #[arg(default_value = "config.yml")]
    file: PathBuf,
  },
  /// Generate a starter config.yml in the target directory
  Init {
    /// Target project directory
    #[arg(default_value = ".")]
    dir: PathBuf,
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
    /// Overwrite an existing config.yml if present
    #[arg(long)]
    force: bool,
  },
  /// List all built-in registered plugins
  Plugins,
}

fn resolve_config_and_dir(input: &Path) -> (PathBuf, PathBuf) {
  if input.is_file() || input.extension().is_some_and(|e| e == "yml" || e == "yaml") {
    let base = input
      .parent()
      .filter(|p| !p.as_os_str().is_empty())
      .unwrap_or_else(|| Path::new("."))
      .to_path_buf();
    (input.to_path_buf(), base)
  } else {
    (input.join("config.yml"), input.to_path_buf())
  }
}

async fn run_cli(cli: Cli) -> Result<()> {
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
    Some(Commands::Check { file }) => {
      let (cfg_path, _) = resolve_config_and_dir(&file);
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
      force,
    }) => {
      std::fs::create_dir_all(&dir)
        .map_err(|e| PhiliaError::msg(format!("failed to create {}: {e}", dir.display())))?;
      let cfg_path = dir.join("config.yml");
      if cfg_path.exists() && !force {
        return Err(PhiliaError::msg(format!(
          "{} already exists (pass --force to overwrite)",
          cfg_path.display()
        )));
      }

      let rpc_type_val = PhiliaRpcType::from(rpc_type);
      let role_val = PhiliaRpcRole::from(role);
      let default_target = match (rpc_type_val, role_val) {
        (PhiliaRpcType::Socket, PhiliaRpcRole::Client) => "../../Impl/NapCat/Philia",
        (PhiliaRpcType::Socket, PhiliaRpcRole::Server) => "Philia",
        (PhiliaRpcType::WebSocket, PhiliaRpcRole::Client) => "ws://127.0.0.1:9400",
        (PhiliaRpcType::WebSocket, PhiliaRpcRole::Server) => "9400",
        _ => "http://127.0.0.1:9400",
      };
      let chosen_target = target.as_deref().unwrap_or(default_target);
      let cfg = AppProjectConfig::default_template(name, rpc_type_val, role_val, chosen_target)?;
      let yaml = cfg.to_yaml_string()?;
      std::fs::write(&cfg_path, yaml)
        .map_err(|e| PhiliaError::msg(format!("failed to write {}: {e}", cfg_path.display())))?;
      println!("Created {}", cfg_path.display());
      Ok(())
    }
    Some(Commands::Run { dir, dry_run }) => {
      let (cfg_path, base_dir) = resolve_config_and_dir(&dir);
      let cfg = AppProjectConfig::load_from_file(&cfg_path)?;
      let mgr_cfg = cfg.manager.clone().unwrap_or_default();
      let project = Arc::new(Project::new(cfg, base_dir)?);
      let manager = ProjectManager::new(project, mgr_cfg)?;
      manager.start().await?;
      if dry_run {
        manager.stop().await?;
        return Ok(());
      }
      let _ = tokio::signal::ctrl_c().await;
      manager.stop().await?;
      Ok(())
    }
  }
}

#[tokio::main]
async fn main() -> ExitCode {
  let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
  tracing_subscriber::fmt().with_env_filter(filter).init();

  let cli = Cli::parse();
  match run_cli(cli).await {
    Ok(()) => ExitCode::SUCCESS,
    Err(err) => {
      eprintln!("error: {err}");
      ExitCode::FAILURE
    }
  }
}
