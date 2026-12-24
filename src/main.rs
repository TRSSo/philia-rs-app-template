use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;

use clap::{Parser, Subcommand, ValueEnum};
use philia_plugin::PluginManager;
use philia_project::{PhiliaRpcRole, PhiliaRpcType, ProjectManager};
use philia_rs_app_template::{
  AppProjectConfig, Project, register_plugins, start_standalone_manager_rpc,
};
use philia_util::{PhiliaError, Result};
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
}

fn resolve_config_and_dir(input: &Path, explicit_cfg: Option<&Path>) -> (PathBuf, PathBuf) {
  let effective = if let Some(cfg) = explicit_cfg {
    cfg.to_path_buf()
  } else if (input == Path::new(".") || input == Path::new("config.yml"))
    && let Ok(env_cfg) = std::env::var("PHILIA_CONFIG")
    && !env_cfg.trim().is_empty()
  {
    PathBuf::from(env_cfg)
  } else {
    input.to_path_buf()
  };

  if effective.is_file()
    || effective
      .extension()
      .is_some_and(|e| e == "yml" || e == "yaml")
  {
    let final_cfg = if !effective.exists()
      && effective.file_name().and_then(|s| s.to_str()) == Some("config.yml")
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
    Some(Commands::Check { file }) => {
      let (cfg_path, _) = resolve_config_and_dir(&file, explicit_cfg);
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
      std::fs::create_dir_all(&dir)
        .map_err(|e| PhiliaError::msg(format!("failed to create {}: {e}", dir.display())))?;
      let cfg_path = explicit_cfg
        .map(Path::to_path_buf)
        .unwrap_or_else(|| dir.join("config.yml"));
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
      let (cfg_path, base_dir) = resolve_config_and_dir(&dir, explicit_cfg);
      let cfg = AppProjectConfig::load_from_file(&cfg_path)?;
      let mgr_cfg = cfg.manager.clone().unwrap_or_default();
      let project = Arc::new(Project::new(cfg, base_dir.clone())?);
      let manager = ProjectManager::new(project, mgr_cfg)?;
      manager.start().await?;
      if dry_run {
        manager.stop().await?;
        return Ok(());
      }

      let hosted = std::env::var_os("PHILIA_MANAGER_HOSTED").is_some();
      let mgr_rpc = if hosted {
        None
      } else {
        start_standalone_manager_rpc(&manager, &base_dir).await.ok()
      };

      if let Some((mgr_srv, stop_notify)) = mgr_rpc {
        tokio::select! {
          _ = tokio::signal::ctrl_c() => {}
          () = stop_notify.notified() => {}
        }
        mgr_srv.close().await;
      } else {
        let _ = tokio::signal::ctrl_c().await;
      }
      manager.stop().await?;
      Ok(())
    }
  }
}

#[tokio::main]
async fn main() -> ExitCode {
  let filter = std::env::var("PHILIA_LOG")
    .ok()
    .and_then(|v| EnvFilter::try_new(v).ok())
    .or_else(|| EnvFilter::try_from_default_env().ok())
    .unwrap_or_else(|| EnvFilter::new("info"));
  let _ = tracing_subscriber::fmt().with_env_filter(filter).try_init();

  let cli = Cli::parse();
  match run_cli(cli).await {
    Ok(()) => ExitCode::SUCCESS,
    Err(err) => {
      eprintln!("error: {err}");
      ExitCode::FAILURE
    }
  }
}
