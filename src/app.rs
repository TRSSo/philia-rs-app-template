use std::collections::HashSet;
use std::net::SocketAddr;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use philia_connect::{
  ConnectOptions, HandleMap, HttpRpcClient, MetaInfo, RpcEndpoint, RpcSession, SessionEndpoint,
  SocketClient, SocketServer, TimeoutConfig, WsClient, WsServer,
};
use philia_plugin::{CommandConfig, PluginAppConfig, PluginAppHost, PluginManager, SubPluginInfo};
use philia_project::{
  ConfigSchemaProvider, DataPlaneMetrics, LoggerConfig, ManagedProject, ManagerConfig,
  PhiliaRpcConfig, PhiliaRpcPath, PhiliaRpcRole, PhiliaRpcType, ProjectManager,
  rust_app_plugin_schema,
};
use philia_protocol::{EventSubscription, PhiliaApi, PhiliaEvent, RpcApiClient};
use philia_util::{PhiliaError, Result, new_ulid};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::{Mutex, Notify};
use tokio::task::JoinHandle;
use tracing::{info, warn};

pub mod command;
pub mod event_notice;
pub mod greeting;
pub mod middleware;
pub mod repeater;

pub use command::command_plugin;
pub use event_notice::event_notice_plugin;
pub use greeting::GreetingPlugin;
pub use middleware::middleware_plugin;
pub use repeater::repeater_plugin;

const EVENT_TYPES: [&str; 3] = ["message", "notice", "request"];
const EVENT_HANDLE_METHOD: &str = "handle";
const DEFAULT_RECONNECT_DELAY_MS: u64 = 250;
const MIN_RECONNECT_DELAY_MS: u64 = 25;

/// Registers all built-in template plugins onto the given [`PluginManager`].
pub fn register_plugins(manager: &mut PluginManager) {
  manager.register(middleware_plugin());
  manager.register(repeater_plugin());
  manager.register(command_plugin());
  manager.register_trait(&GreetingPlugin);
  manager.register(event_notice_plugin());
}

fn verify_socket_tcp_paths(cfg: &PhiliaRpcConfig) -> Result<()> {
  if cfg.rpc_type != PhiliaRpcType::Socket {
    return Ok(());
  }
  match &cfg.path {
    Some(PhiliaRpcPath::Single(s)) => {
      if let Some(rest) = strip_ascii_prefix_ignore_case(s.trim(), "tcp://") {
        philia_util::parse_tcp_address(&format!("tcp://{rest}"))?;
      }
    }
    Some(PhiliaRpcPath::List(list)) => {
      for entry in list {
        if let Some(rest) = strip_ascii_prefix_ignore_case(entry.trim(), "tcp://") {
          philia_util::parse_tcp_address(&format!("tcp://{rest}"))?;
        }
      }
    }
    _ => {}
  }
  Ok(())
}

/// Application project configuration compatible with `Project/App/<name>/config.yml`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct AppProjectConfig {
  #[serde(default = "new_ulid")]
  pub id: String,
  pub name: String,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub plugin: Option<String>,
  #[serde(default)]
  pub command: CommandConfig,
  pub philia: PhiliaRpcConfig,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub logger: Option<LoggerConfig>,
  #[serde(skip_serializing_if = "Option::is_none")]
  pub manager: Option<ManagerConfig>,
}

impl AppProjectConfig {
  pub fn default_template(
    name: impl Into<String>,
    rpc_type: PhiliaRpcType,
    role: PhiliaRpcRole,
    target: &str,
  ) -> Result<Self> {
    let name = name.into();
    let trimmed_target = target.trim();
    let path = match (rpc_type, role) {
      (PhiliaRpcType::Socket, PhiliaRpcRole::Server) => {
        Some(PhiliaRpcPath::Single(trimmed_target.to_string()))
      }
      (PhiliaRpcType::WebSocket | PhiliaRpcType::Http, PhiliaRpcRole::Server) => {
        let port: u16 = trimmed_target.parse().map_err(|_| {
          PhiliaError::new(
            "TypeError",
            format!("server port must be a valid u16 integer, got '{trimmed_target}'"),
          )
        })?;
        Some(PhiliaRpcPath::Port(port))
      }
      (_, PhiliaRpcRole::Client) => {
        let list: Vec<String> = trimmed_target
          .split(',')
          .map(str::trim)
          .filter(|s| !s.is_empty())
          .map(ToString::to_string)
          .collect();
        Some(PhiliaRpcPath::List(list))
      }
    };

    let cfg = Self {
      id: new_ulid(),
      name,
      plugin: None,
      command: CommandConfig::default(),
      philia: PhiliaRpcConfig {
        name: "Philia".to_string(),
        rpc_type,
        role,
        path,
        opts: None,
        logger: None,
        http: None,
      },
      logger: None,
      manager: None,
    };
    cfg.verify()?;
    Ok(cfg)
  }

  pub fn verify(&self) -> Result<()> {
    if self.id.trim().is_empty() {
      return Err(PhiliaError::new(
        "TypeError",
        "project id must not be empty",
      ));
    }
    if self.name.trim().is_empty() {
      return Err(PhiliaError::new(
        "TypeError",
        "project name must not be empty",
      ));
    }
    if self.philia.rpc_type == PhiliaRpcType::Http && self.philia.role == PhiliaRpcRole::Server {
      return Err(PhiliaError::new(
        "TypeError",
        "HTTP transport cannot receive bidirectional events as an App Server",
      ));
    }
    self.to_plugin_app_config().verify_config()?;
    self.philia.verify()?;
    verify_socket_tcp_paths(&self.philia)?;
    if let Some(ref mgr) = self.manager {
      mgr.verify()?;
      verify_socket_tcp_paths(&mgr.philia)?;
    }
    Ok(())
  }

  pub fn from_yaml_str(raw: &str) -> Result<Self> {
    let cfg: Self = serde_yaml_ng::from_str(raw)
      .map_err(|e| PhiliaError::msg(format!("invalid YAML configuration: {e}")))?;
    cfg.verify()?;
    Ok(cfg)
  }

  pub fn load_from_file(path: &Path) -> Result<Self> {
    let raw = std::fs::read_to_string(path)
      .map_err(|e| PhiliaError::msg(format!("failed to read {}: {e}", path.display())))?;
    Self::from_yaml_str(&raw)
  }

  pub fn to_yaml_string(&self) -> Result<String> {
    serde_yaml_ng::to_string(self)
      .map_err(|e| PhiliaError::msg(format!("failed to serialize YAML configuration: {e}")))
  }

  pub fn to_plugin_app_config(&self) -> PluginAppConfig {
    PluginAppConfig::new(self.id.clone(), self.name.clone(), self.command.clone())
  }
}

impl ConfigSchemaProvider for AppProjectConfig {
  fn config_schema(default_name: &str) -> Value {
    rust_app_plugin_schema(default_name)
  }
}

fn strip_ascii_prefix_ignore_case<'a>(s: &'a str, prefix: &str) -> Option<&'a str> {
  if s.len() >= prefix.len() && s.is_char_boundary(prefix.len()) {
    let (head, tail) = s.split_at(prefix.len());
    if head.eq_ignore_ascii_case(prefix) {
      return Some(tail);
    }
  }
  None
}

/// Returns `true` if `raw` is an explicit Windows Named Pipe endpoint
/// (`\\.\pipe\<name>`, `\\?\pipe\<name>`, `//./pipe/<name>`, or `//?/pipe/<name>`).
pub fn is_windows_named_pipe(raw: &str) -> bool {
  let trimmed = raw.trim();
  let bytes = trimmed.as_bytes();
  if bytes.len() <= 9 {
    return false;
  }
  let is_sep = |b: u8| b == b'\\' || b == b'/';
  is_sep(bytes[0])
    && is_sep(bytes[1])
    && (bytes[2] == b'.' || bytes[2] == b'?')
    && is_sep(bytes[3])
    && trimmed.is_char_boundary(4)
    && trimmed.is_char_boundary(8)
    && trimmed[4..8].eq_ignore_ascii_case("pipe")
    && is_sep(bytes[8])
}

fn canonicalize_windows_named_pipe(raw: &str) -> String {
  let trimmed = raw.trim();
  let kind = trimmed.as_bytes()[2] as char;
  let rest = &trimmed[9..];
  format!(r"\\{kind}\pipe\{rest}")
}

fn has_windows_drive_prefix(s: &str) -> bool {
  let b = s.as_bytes();
  b.len() >= 2
    && b[0].is_ascii_alphabetic()
    && b[1] == b':'
    && (b.len() == 2 || b[2] == b'\\' || b[2] == b'/')
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum CrossRoot {
  Relative,
  Slash(char),
  Drive(char),
  Unc { server: String, share: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct CrossPath {
  root: CrossRoot,
  segments: Vec<String>,
}

impl CrossPath {
  fn has_root(&self) -> bool {
    !matches!(self.root, CrossRoot::Relative)
  }

  fn parse(raw: &str) -> Self {
    Self::parse_inner(raw, cfg!(windows))
  }

  fn parse_allow_forward_unc(raw: &str) -> Self {
    Self::parse_inner(raw, true)
  }

  fn parse_inner(raw: &str, allow_forward_unc: bool) -> Self {
    if raw.is_empty() {
      return Self {
        root: CrossRoot::Relative,
        segments: Vec::new(),
      };
    }

    // Handle extended-length `\\?\UNC\server\share\...` and `\\?\C:\...`
    if let Some(unc_rest) = strip_ascii_prefix_ignore_case(raw, r"\\?\UNC\")
      .or_else(|| strip_ascii_prefix_ignore_case(raw, "//?/UNC/"))
    {
      return Self::parse_unc_body(unc_rest);
    }
    if (raw.starts_with(r"\\?\") || raw.starts_with("//?/")) && has_windows_drive_prefix(&raw[4..])
    {
      return Self::parse_inner(&raw[4..], allow_forward_unc);
    }

    // UNC share `\\server\share\...` (or `//server/share/...` when allowed)
    let bytes = raw.as_bytes();
    let is_backslash_unc =
      bytes.len() >= 2 && bytes[0] == b'\\' && bytes[1] == b'\\' && bytes.get(2) != Some(&b'\\');
    let is_forward_unc = allow_forward_unc
      && bytes.len() >= 2
      && bytes[0] == b'/'
      && bytes[1] == b'/'
      && bytes.get(2) != Some(&b'/');
    if is_backslash_unc || is_forward_unc {
      let body = &raw[2..];
      let mut parts = body.split(['/', '\\']);
      if let (Some(server), Some(share)) = (parts.next(), parts.next())
        && !server.is_empty()
        && server != "."
        && server != ".."
        && !share.is_empty()
      {
        let mut out = Self {
          root: CrossRoot::Unc {
            server: server.to_string(),
            share: share.to_string(),
          },
          segments: Vec::new(),
        };
        for seg in parts {
          out.push_segment(seg);
        }
        return out;
      }
    }

    // Windows drive letter `C:\...` or `C:/...` or `C:`
    if has_windows_drive_prefix(raw) {
      let drive = bytes[0] as char;
      let rest = &raw[2..].trim_start_matches(['/', '\\']);
      let mut out = Self {
        root: CrossRoot::Drive(drive),
        segments: Vec::new(),
      };
      for seg in rest.split(['/', '\\']) {
        out.push_segment(seg);
      }
      return out;
    }

    // Rooted slash path `/...` or `\...`
    if bytes[0] == b'/' || bytes[0] == b'\\' {
      let sep = bytes[0] as char;
      let rest = raw.trim_start_matches(['/', '\\']);
      let mut out = Self {
        root: CrossRoot::Slash(sep),
        segments: Vec::new(),
      };
      for seg in rest.split(['/', '\\']) {
        out.push_segment(seg);
      }
      return out;
    }

    // Relative path
    let mut out = Self {
      root: CrossRoot::Relative,
      segments: Vec::new(),
    };
    for seg in raw.split(['/', '\\']) {
      out.push_segment(seg);
    }
    out
  }

  fn parse_unc_body(body: &str) -> Self {
    let mut parts = body.split(['/', '\\']);
    if let (Some(server), Some(share)) = (parts.next(), parts.next())
      && !server.is_empty()
      && !share.is_empty()
    {
      let mut out = Self {
        root: CrossRoot::Unc {
          server: server.to_string(),
          share: share.to_string(),
        },
        segments: Vec::new(),
      };
      for seg in parts {
        out.push_segment(seg);
      }
      return out;
    }
    Self {
      root: CrossRoot::Slash('\\'),
      segments: body
        .split(['/', '\\'])
        .filter(|s| !s.is_empty() && *s != ".")
        .map(ToString::to_string)
        .collect(),
    }
  }

  fn push_segment(&mut self, seg: &str) {
    if seg.is_empty() || seg == "." {
      return;
    }
    if seg == ".." {
      if self.segments.last().is_some_and(|last| last != "..") {
        self.segments.pop();
      } else if !self.has_root() {
        self.segments.push("..".to_string());
      }
    } else {
      self.segments.push(seg.to_string());
    }
  }

  fn join(&self, rhs: &Self) -> Self {
    match &rhs.root {
      CrossRoot::Drive(_) | CrossRoot::Unc { .. } => rhs.clone(),
      CrossRoot::Slash(sep) => match &self.root {
        CrossRoot::Drive(d) => {
          let mut out = Self {
            root: CrossRoot::Drive(*d),
            segments: Vec::new(),
          };
          for seg in &rhs.segments {
            out.push_segment(seg);
          }
          out
        }
        CrossRoot::Unc { server, share } => {
          let mut out = Self {
            root: CrossRoot::Unc {
              server: server.clone(),
              share: share.clone(),
            },
            segments: Vec::new(),
          };
          for seg in &rhs.segments {
            out.push_segment(seg);
          }
          out
        }
        _ => Self {
          root: CrossRoot::Slash(*sep),
          segments: rhs.segments.clone(),
        },
      },
      CrossRoot::Relative => {
        let mut out = self.clone();
        for seg in &rhs.segments {
          out.push_segment(seg);
        }
        out
      }
    }
  }

  fn join_segment(&self, seg: &str) -> Self {
    let mut out = self.clone();
    out.push_segment(seg);
    out
  }

  fn parent(&self) -> Option<Self> {
    if self.segments.is_empty() {
      return None;
    }
    if !self.has_root() && self.segments.last().is_some_and(|s| s == "..") {
      return None;
    }
    let mut out = self.clone();
    out.segments.pop();
    Some(out)
  }

  fn file_name(&self) -> Option<&str> {
    self
      .segments
      .last()
      .map(String::as_str)
      .filter(|s| *s != "..")
  }

  fn format(&self) -> String {
    match &self.root {
      CrossRoot::Drive(d) => {
        if self.segments.is_empty() {
          format!("{d}:\\")
        } else {
          format!("{d}:\\{}", self.segments.join("\\"))
        }
      }
      CrossRoot::Unc { server, share } => {
        if self.segments.is_empty() {
          format!(r"\\{server}\{share}")
        } else {
          format!(r"\\{server}\{share}\{}", self.segments.join("\\"))
        }
      }
      CrossRoot::Slash(sep) => {
        let sep_str = sep.to_string();
        if self.segments.is_empty() {
          sep_str
        } else {
          format!("{sep}{}", self.segments.join(&sep_str))
        }
      }
      CrossRoot::Relative => {
        if self.segments.is_empty() {
          ".".to_string()
        } else {
          let sep = std::path::MAIN_SEPARATOR.to_string();
          self.segments.join(&sep)
        }
      }
    }
  }
}

fn percent_decode_str(input: &str) -> String {
  if !input.contains('%') {
    return input.to_string();
  }
  let bytes = input.as_bytes();
  let mut out = Vec::with_capacity(bytes.len());
  let mut i = 0;
  while i < bytes.len() {
    if bytes[i] == b'%'
      && i + 2 < bytes.len()
      && let (Some(hi), Some(lo)) = (
        (bytes[i + 1] as char).to_digit(16),
        (bytes[i + 2] as char).to_digit(16),
      )
    {
      out.push(((hi << 4) | lo) as u8);
      i += 3;
      continue;
    }
    out.push(bytes[i]);
    i += 1;
  }
  String::from_utf8(out).unwrap_or_else(|_| input.to_string())
}

fn parse_file_uri_cross_path(uri: &str) -> CrossPath {
  let Some(raw_rest) = strip_ascii_prefix_ignore_case(uri.trim(), "file://") else {
    return CrossPath::parse(uri.trim());
  };
  let decoded = percent_decode_str(raw_rest);

  // `file:////server/share/...` or `file://\\server\share\...` -> Windows UNC path
  if decoded.starts_with("//") || decoded.starts_with(r"\\") {
    let trimmed = decoded[2..].trim_start_matches(['/', '\\']);
    return CrossPath::parse_allow_forward_unc(&format!(r"\\{trimmed}"));
  }

  // `file://localhost/...` -> strip `localhost` authority
  let after_host = if let Some(after_local) = strip_ascii_prefix_ignore_case(&decoded, "localhost")
    && (after_local.is_empty() || after_local.starts_with('/') || after_local.starts_with('\\'))
  {
    after_local
  } else {
    decoded.as_str()
  };

  // `file:///C:/...` or `file://\C:\...` -> strip leading slash before Windows drive letter
  if (after_host.starts_with('/') || after_host.starts_with('\\'))
    && has_windows_drive_prefix(&after_host[1..])
  {
    return CrossPath::parse(&after_host[1..]);
  }

  CrossPath::parse(after_host)
}

/// Lexically normalizes `.` and `..` path components without requiring filesystem existence.
///
/// Preserves leading `..` on relative paths, clamps `..` at filesystem roots, and handles
/// Windows drive prefixes, UNC shares, and Named Pipes cleanly across platforms.
pub fn normalize_lexical_path(path: &Path) -> PathBuf {
  if let Some(s) = path.to_str() {
    if is_windows_named_pipe(s) {
      return PathBuf::from(canonicalize_windows_named_pipe(s));
    }
    if has_windows_drive_prefix(s)
      || s.starts_with(r"\\")
      || strip_ascii_prefix_ignore_case(s, "//?/UNC/").is_some()
    {
      return PathBuf::from(CrossPath::parse(s).format());
    }
  }

  let mut out = PathBuf::new();
  for comp in path.components() {
    match comp {
      Component::Prefix(p) => out.push(p.as_os_str()),
      Component::RootDir => out.push(comp.as_os_str()),
      Component::CurDir => {}
      Component::ParentDir => {
        let can_pop = matches!(out.components().next_back(), Some(Component::Normal(_)));
        if can_pop {
          out.pop();
        } else if !out.has_root() {
          out.push(comp.as_os_str());
        }
      }
      Component::Normal(seg) => out.push(seg),
    }
  }
  if out.as_os_str().is_empty() {
    PathBuf::from(".")
  } else {
    out
  }
}

fn base_to_cross_path(base_dir: &Path) -> CrossPath {
  let lossy = base_dir.to_string_lossy();
  CrossPath::parse(&lossy)
}

fn cwd_cross_path() -> CrossPath {
  let cwd = std::env::current_dir().unwrap_or_default();
  CrossPath::parse(&cwd.to_string_lossy())
}

fn find_project_root_from_base(base_dir: &Path) -> Option<CrossPath> {
  let parsed = base_to_cross_path(base_dir);
  let norm = if parsed.has_root() {
    parsed
  } else {
    cwd_cross_path().join(&parsed)
  };

  if let Some(kind_parent) = norm.parent()
    && kind_parent
      .file_name()
      .is_some_and(|n| n.eq_ignore_ascii_case("App") || n.eq_ignore_ascii_case("Impl"))
    && let Some(project_root) = kind_parent.parent()
  {
    return Some(project_root);
  }

  let fs_path = PathBuf::from(norm.format());
  if fs_path.join("Project").is_dir() {
    return Some(norm.join_segment("Project"));
  }
  if fs_path.join("Impl").is_dir() || fs_path.join("App").is_dir() {
    return Some(norm);
  }
  None
}

fn parse_project_shorthand(raw: &str) -> Option<(&'static str, &str)> {
  let trimmed = raw.trim_end_matches(['/', '\\']);
  let (kind_raw, proj_name) = trimmed.split_once(['/', '\\'])?;
  let canonical_kind = if kind_raw == "Impl" {
    "Impl"
  } else if kind_raw == "App" {
    "App"
  } else {
    return None;
  };
  if proj_name.is_empty()
    || proj_name == "."
    || proj_name == ".."
    || proj_name.contains(['/', '\\'])
  {
    return None;
  }
  Some((canonical_kind, proj_name))
}

fn resolve_target_project_server_path(target_dir: &CrossPath) -> Option<String> {
  let dir_path = PathBuf::from(target_dir.format());
  let cfg_file = ["config.yml", "config.yaml"]
    .into_iter()
    .map(|name| dir_path.join(name))
    .find(|p| p.is_file())?;

  let raw = std::fs::read_to_string(cfg_file).ok()?;
  let doc: serde_yaml_ng::Value = serde_yaml_ng::from_str(&raw).ok()?;
  let philia = doc.get("philia")?;

  if let Some(path_val) = philia.get("path") {
    if let Some(s) = path_val.as_str() {
      let trimmed = s.trim();
      if !trimmed.is_empty() && parse_project_shorthand(trimmed).is_none() {
        return Some(resolve_non_shorthand_rpc_path(target_dir, trimmed));
      }
    } else if let Some(port) = path_val.as_u64()
      && let Ok(p) = u16::try_from(port)
      && p > 0
    {
      return Some(format!("tcp://127.0.0.1:{p}"));
    }
  }
  None
}

fn resolve_non_shorthand_rpc_path(base: &CrossPath, trimmed: &str) -> String {
  for scheme in ["tcp://", "ws://", "wss://", "http://", "https://"] {
    if let Some(rest) = strip_ascii_prefix_ignore_case(trimmed, scheme) {
      return format!("{scheme}{rest}");
    }
  }
  if trimmed.starts_with('\0') {
    return trimmed.to_string();
  }
  if is_windows_named_pipe(trimmed) {
    return canonicalize_windows_named_pipe(trimmed);
  }
  if let Some(rest) = strip_ascii_prefix_ignore_case(trimmed, "unix://") {
    let decoded = percent_decode_str(rest);
    let inner = if (decoded.starts_with('/') || decoded.starts_with('\\'))
      && has_windows_drive_prefix(&decoded[1..])
    {
      CrossPath::parse(&decoded[1..])
    } else {
      CrossPath::parse(&decoded)
    };
    let resolved = base.join(&inner);
    return format!("unix://{}", resolved.format());
  }
  if strip_ascii_prefix_ignore_case(trimmed, "file://").is_some() {
    let file_path = parse_file_uri_cross_path(trimmed);
    return base.join(&file_path).format();
  }

  let rel_or_abs = CrossPath::parse(trimmed);
  base.join(&rel_or_abs).format()
}

/// Resolves relative Socket paths, `file://` / `unix://` URIs, Windows Named Pipes, and
/// `Impl/<name>` (`Impl\<name>`) / `App/<name>` (`App\<name>`) shorthands against `base_dir`.
pub fn resolve_rpc_path_with_name(base_dir: &Path, raw: &str, rpc_name: &str) -> String {
  let trimmed = raw.trim();
  if trimmed.is_empty() {
    return base_to_cross_path(base_dir).format();
  }

  if let Some((kind_dir, proj_name)) = parse_project_shorthand(trimmed)
    && let Some(project_root) = find_project_root_from_base(base_dir)
  {
    let target_dir = project_root.join_segment(kind_dir).join_segment(proj_name);
    if let Some(configured) = resolve_target_project_server_path(&target_dir) {
      return configured;
    }
    let fallback_name = if rpc_name.trim().is_empty() {
      "Philia"
    } else {
      rpc_name.trim()
    };
    return target_dir.join_segment(fallback_name).format();
  }

  let base = base_to_cross_path(base_dir);
  resolve_non_shorthand_rpc_path(&base, trimmed)
}

/// Resolves relative Socket paths, `file://` / `unix://` URIs, Windows Named Pipes, and
/// `Impl/<name>` / `App/<name>` shorthands against the project directory using default `"Philia"`.
pub fn resolve_rpc_path(base_dir: &Path, raw: &str) -> String {
  resolve_rpc_path_with_name(base_dir, raw, "Philia")
}

fn normalize_socket_connect_target(target: &str) -> String {
  let trimmed = target.trim();
  if let Some(rest) = strip_ascii_prefix_ignore_case(trimmed, "tcp://") {
    return format!("tcp://{rest}");
  }
  if trimmed.starts_with('\0') {
    return trimmed.to_string();
  }
  if is_windows_named_pipe(trimmed) {
    return canonicalize_windows_named_pipe(trimmed);
  }

  let cwd = cwd_cross_path();
  if let Some(rest) = strip_ascii_prefix_ignore_case(trimmed, "unix://") {
    let decoded = percent_decode_str(rest);
    let inner = if (decoded.starts_with('/') || decoded.starts_with('\\'))
      && has_windows_drive_prefix(&decoded[1..])
    {
      CrossPath::parse(&decoded[1..])
    } else {
      CrossPath::parse(&decoded)
    };
    let resolved =
      if !inner.has_root() || (cfg!(windows) && matches!(inner.root, CrossRoot::Slash(_))) {
        cwd.join(&inner)
      } else {
        inner
      };
    return format!("unix://{}", resolved.format());
  }

  let parsed = if strip_ascii_prefix_ignore_case(trimmed, "file://").is_some() {
    parse_file_uri_cross_path(trimmed)
  } else {
    CrossPath::parse(trimmed)
  };

  let resolved =
    if !parsed.has_root() || (cfg!(windows) && matches!(parsed.root, CrossRoot::Slash(_))) {
      cwd.join(&parsed)
    } else {
      parsed
    };
  resolved.format()
}

#[cfg(unix)]
fn unix_filesystem_socket_path(target: &str) -> Option<PathBuf> {
  if target.starts_with("tcp://") || target.starts_with('\0') || is_windows_named_pipe(target) {
    return None;
  }
  if let Some(rest) = target.strip_prefix("unix://") {
    return Some(PathBuf::from(rest));
  }
  Some(PathBuf::from(target))
}

#[cfg(unix)]
pub(crate) fn cleanup_unix_socket_file(path: &Path) {
  use std::os::unix::fs::FileTypeExt as _;
  if let Ok(meta) = std::fs::symlink_metadata(path)
    && meta.file_type().is_socket()
  {
    let _ = std::fs::remove_file(path);
  }
}

async fn listen_socket_server(srv: &SocketServer, target: &str) -> Result<Option<PathBuf>> {
  #[cfg(unix)]
  let fs_sock = unix_filesystem_socket_path(target);
  #[cfg(not(unix))]
  let fs_sock: Option<PathBuf> = None;

  #[cfg(unix)]
  if let Some(ref sock_path) = fs_sock
    && (target.starts_with("unix://") || !cfg!(target_os = "linux"))
    && let Some(parent) = sock_path.parent()
    && !parent.as_os_str().is_empty()
  {
    let _ = std::fs::create_dir_all(parent);
  }

  match srv.listen(target).await {
    Ok(()) => Ok(fs_sock),
    Err(err) => {
      if let Some(stripped) = target.strip_prefix("unix://")
        && err.message.contains("unix:")
      {
        #[cfg(unix)]
        if let Some(parent) = Path::new(stripped).parent()
          && !parent.as_os_str().is_empty()
        {
          let _ = std::fs::create_dir_all(parent);
        }
        srv.listen(stripped).await?;
        return Ok(Some(PathBuf::from(stripped)));
      }
      #[cfg(target_os = "linux")]
      if !target.starts_with("tcp://")
        && !target.starts_with('\0')
        && !target.starts_with("unix://")
        && let Some(ref sock_path) = fs_sock
        && let Some(parent) = sock_path.parent()
        && !parent.as_os_str().is_empty()
        && !parent.exists()
      {
        let _ = std::fs::create_dir_all(parent);
        srv.listen(target).await?;
        return Ok(fs_sock);
      }
      Err(err)
    }
  }
}

async fn connect_socket_client(cli: &Arc<SocketClient>, target: &str) -> Result<()> {
  match cli.connect(target).await {
    Ok(()) => Ok(()),
    Err(err) => {
      if let Some(stripped) = target.strip_prefix("unix://")
        && (err.message.contains("unix:") || !Path::new(stripped).exists())
      {
        return cli.connect(stripped).await;
      }
      Err(err)
    }
  }
}

struct ParsedRpcOptions {
  connect: ConnectOptions,
  limit: Option<usize>,
  reconnect_enabled: bool,
  reconnect_delay: Duration,
}

fn parse_connect_options(cfg: &PhiliaRpcConfig, default_compress: bool) -> ParsedRpcOptions {
  let mut opts = ConnectOptions::default().with_compress(default_compress);
  opts.meta.name = cfg.name.clone();
  let mut limit = None;
  let mut reconnect_enabled = true;
  let mut reconnect_delay_ms = DEFAULT_RECONNECT_DELAY_MS;

  if let Some(Value::Object(map)) = &cfg.opts {
    if let Some(compress) = map.get("compress").and_then(Value::as_bool) {
      opts = opts.with_compress(compress);
    }
    if let Some(ack) = map.get("emit_async_ack").and_then(Value::as_bool) {
      opts = opts.with_emit_async_ack(ack);
    }
    if let Some(reconnect) = map.get("reconnect").and_then(Value::as_bool) {
      reconnect_enabled = reconnect;
    }
    if let Some(delay_ms) = map
      .get("reconnect_delay_ms")
      .or_else(|| map.get("reconnect_interval"))
      .and_then(Value::as_u64)
    {
      reconnect_delay_ms = delay_ms.max(MIN_RECONNECT_DELAY_MS);
    }
    if let Some(lim) = map.get("limit").and_then(Value::as_u64) {
      limit = usize::try_from(lim).ok().filter(|v| *v > 0);
    }
    if let Some(Value::Object(tmap)) = map.get("timeout") {
      let mut tc = TimeoutConfig::default();
      if let Some(ms) = tmap.get("send").and_then(Value::as_u64) {
        tc.send = Duration::from_millis(ms);
      }
      if let Some(ms) = tmap.get("wait").and_then(Value::as_u64) {
        tc.wait = Duration::from_millis(ms);
      }
      if let Some(ms) = tmap.get("idle").and_then(Value::as_u64) {
        tc.idle = Duration::from_millis(ms);
      }
      if let Some(retry) = tmap.get("retry").and_then(Value::as_u64) {
        tc.retry = retry as usize;
      }
      opts = opts.with_timeout(tc);
    }
    if let Some(Value::Object(mmap)) = map.get("meta") {
      let mut meta: MetaInfo = opts.meta.clone();
      if let Some(id) = mmap.get("id").and_then(Value::as_str)
        && !id.is_empty()
      {
        meta.id = id.to_string();
      }
      if let Some(name) = mmap.get("name").and_then(Value::as_str)
        && !name.is_empty()
      {
        meta.name = name.to_string();
      }
      if let Some(ver) = mmap.get("version").and_then(Value::as_u64) {
        meta.version = ver as u32;
      }
      if let Some(enc) = mmap.get("encode").and_then(Value::as_array) {
        let v: Vec<String> = enc
          .iter()
          .filter_map(|x| x.as_str().map(ToOwned::to_owned))
          .collect();
        if !v.is_empty() {
          meta.encode = v;
        }
      }
      if let Some(ver) = mmap.get("verify").and_then(Value::as_array) {
        let v: Vec<String> = ver
          .iter()
          .filter_map(|x| x.as_str().map(ToOwned::to_owned))
          .collect();
        if !v.is_empty() {
          meta.verify = v;
        }
      }
      opts = opts.with_meta(meta);
    }
  }

  ParsedRpcOptions {
    connect: opts,
    limit,
    reconnect_enabled,
    reconnect_delay: Duration::from_millis(reconnect_delay_ms),
  }
}

enum ServerTransport {
  Socket {
    server: Arc<SocketServer>,
    #[cfg_attr(not(unix), allow(dead_code))]
    unix_socket_file: Option<PathBuf>,
  },
  Ws(Arc<WsServer>),
}

impl ServerTransport {
  fn clients(&self) -> Vec<Arc<RpcSession>> {
    match self {
      Self::Socket { server, .. } => server.clients(),
      Self::Ws(s) => s.clients(),
    }
  }

  fn local_addr(&self) -> Option<SocketAddr> {
    match self {
      Self::Socket { server, .. } => server.local_addr(),
      Self::Ws(s) => s.local_addr(),
    }
  }

  async fn stop(&self) {
    match self {
      Self::Socket {
        server,
        unix_socket_file,
      } => {
        server.close().await;
        #[cfg(unix)]
        if let Some(path) = unix_socket_file {
          cleanup_unix_socket_file(path);
        }
        #[cfg(not(unix))]
        let _ = unix_socket_file;
      }
      Self::Ws(s) => s.close().await,
    }
  }
}

enum ClientTransport {
  Socket {
    target: String,
    client: Arc<SocketClient>,
  },
  Ws {
    target: String,
    client: Arc<WsClient>,
  },
  Http(Arc<HttpRpcClient>),
}

impl ClientTransport {
  fn as_endpoint(&self) -> Arc<dyn RpcEndpoint> {
    match self {
      Self::Socket { client, .. } => Arc::clone(client) as Arc<dyn RpcEndpoint>,
      Self::Ws { client, .. } => Arc::clone(client) as Arc<dyn RpcEndpoint>,
      Self::Http(c) => Arc::clone(c) as Arc<dyn RpcEndpoint>,
    }
  }

  fn supports_bidirectional_events(&self) -> bool {
    !matches!(self, Self::Http(_))
  }

  fn is_open(&self) -> bool {
    match self {
      Self::Socket { client, .. } => client.is_open(),
      Self::Ws { client, .. } => client.is_open(),
      Self::Http(_) => true,
    }
  }

  async fn reconnect(&mut self, handle: &HandleMap, cfg: &PhiliaRpcConfig) -> Result<()> {
    match self {
      Self::Socket { target, client } => {
        client.close().await;
        let parsed = parse_connect_options(cfg, false);
        let fresh = SocketClient::new(handle.clone(), parsed.connect);
        connect_socket_client(&fresh, target).await?;
        *client = fresh;
        Ok(())
      }
      Self::Ws { target, client } => {
        client.close().await;
        let parsed = parse_connect_options(cfg, true);
        let fresh = WsClient::new(handle.clone(), parsed.connect);
        fresh.connect(target).await?;
        *client = fresh;
        Ok(())
      }
      Self::Http(_) => Ok(()),
    }
  }

  async fn stop(&self) {
    match self {
      Self::Socket { client, .. } => client.close().await,
      Self::Ws { client, .. } => client.close().await,
      Self::Http(_) => {}
    }
  }
}

#[derive(Clone)]
struct DynEndpoint(Arc<dyn RpcEndpoint>);

#[async_trait]
impl RpcEndpoint for DynEndpoint {
  fn id(&self) -> &str {
    self.0.id()
  }

  fn is_open(&self) -> bool {
    self.0.is_open()
  }

  async fn request_raw(&self, method: &str, params: Value) -> Result<Value> {
    self.0.request_raw(method, params).await
  }
}

fn default_subscriptions() -> Vec<EventSubscription> {
  EVENT_TYPES
    .iter()
    .map(|kind| EventSubscription {
      event_type: (*kind).to_string(),
      handle: EVENT_HANDLE_METHOD.to_string(),
      scene: None,
      uid: None,
      gid: None,
    })
    .collect()
}

async fn attach_impl_endpoint(
  host: &PluginAppHost,
  connected_ids: &Mutex<HashSet<String>>,
  endpoint: Arc<dyn RpcEndpoint>,
  subscribe_events: bool,
) -> Result<String> {
  let client_id = endpoint.id().to_string();
  let already_attached = { connected_ids.lock().await.contains(&client_id) };
  if already_attached {
    return Ok(client_id);
  }

  let api: Arc<dyn PhiliaApi> = Arc::new(RpcApiClient::new(Arc::new(DynEndpoint(Arc::clone(
    &endpoint,
  )))));
  let self_info = api.get_self_info(false).await?;
  let should_connect = {
    let mut ids = connected_ids.lock().await;
    ids.insert(client_id.clone())
  };
  if should_connect {
    info!(
      client_id = %client_id,
      bot_id = %self_info.id,
      bot_name = %self_info.name,
      "connected to Philia implementation"
    );
    host
      .connect_client(client_id.clone(), Arc::clone(&api), self_info)
      .await;
  }

  if subscribe_events {
    let subs = default_subscriptions();
    if let Err(err) = endpoint
      .request_raw("receiveEvent", json!({ "event": subs }))
      .await
    {
      connected_ids.lock().await.remove(&client_id);
      host.disconnect_client(&client_id).await;
      return Err(err);
    }
  }

  Ok(client_id)
}

/// Application plugin project hosting [`PluginAppHost`] and bidirectional Philia RPC transports.
pub struct Project {
  pub config: AppProjectConfig,
  pub base_dir: PathBuf,
  pub host: Arc<PluginAppHost>,
  pub metrics: Arc<DataPlaneMetrics>,
  clients: Arc<Mutex<Vec<(String, ClientTransport)>>>,
  server: Mutex<Option<Arc<ServerTransport>>>,
  watcher_task: Mutex<Option<JoinHandle<()>>>,
  connected_ids: Arc<Mutex<HashSet<String>>>,
}

impl Project {
  /// Creates a project preloaded with all built-in template plugins.
  pub fn new(config: AppProjectConfig, base_dir: impl Into<PathBuf>) -> Result<Self> {
    Self::with_custom_plugins(config, base_dir, register_plugins)
  }

  /// Creates a project with a custom plugin registration callback.
  pub fn with_custom_plugins<F>(
    config: AppProjectConfig,
    base_dir: impl Into<PathBuf>,
    configure: F,
  ) -> Result<Self>
  where
    F: FnOnce(&mut PluginManager),
  {
    config.verify()?;
    let mut host = PluginAppHost::new(config.to_plugin_app_config())?;
    configure(&mut host.manager);
    Ok(Self {
      config,
      base_dir: base_dir.into(),
      host: Arc::new(host),
      metrics: DataPlaneMetrics::new(),
      clients: Arc::new(Mutex::new(Vec::new())),
      server: Mutex::new(None),
      watcher_task: Mutex::new(None),
      connected_ids: Arc::new(Mutex::new(HashSet::new())),
    })
  }

  /// Returns the bound local TCP/WebSocket address when running in `Server` role.
  pub async fn local_server_addr(&self) -> Option<SocketAddr> {
    self
      .server
      .lock()
      .await
      .as_ref()
      .and_then(|s| s.local_addr())
  }

  fn build_handle_map(&self) -> HandleMap {
    let host = Arc::clone(&self.host);
    let connected_ids = Arc::clone(&self.connected_ids);
    let handle = HandleMap::new();

    handle.set(
      EVENT_HANDLE_METHOD,
      move |params: Value, endpoint: Arc<dyn RpcEndpoint>| {
        let host = Arc::clone(&host);
        let connected_ids = Arc::clone(&connected_ids);
        async move {
          let client_id = endpoint.id().to_string();
          let is_known = { connected_ids.lock().await.contains(&client_id) };
          if !is_known {
            // Guard against an inbound event racing ahead of the Server watcher loop.
            let _ =
              attach_impl_endpoint(&host, &connected_ids, Arc::clone(&endpoint), false).await?;
          }
          let event: PhiliaEvent = serde_json::from_value(params)
            .map_err(|e| PhiliaError::msg(format!("invalid PhiliaEvent payload: {e}")))?;
          host.dispatch_event(&client_id, event).await;
          Ok(Value::Null)
        }
      },
    );

    handle
  }

  fn client_targets(&self) -> Result<Vec<String>> {
    match &self.config.philia.path {
      Some(PhiliaRpcPath::List(list)) if !list.is_empty() => Ok(
        list
          .iter()
          .map(|raw| resolve_rpc_path(&self.base_dir, raw))
          .collect(),
      ),
      Some(PhiliaRpcPath::Single(raw)) if !raw.trim().is_empty() => {
        Ok(vec![resolve_rpc_path(&self.base_dir, raw)])
      }
      _ => Err(PhiliaError::new(
        "TypeError",
        "Philia Client path must contain at least one target address",
      )),
    }
  }

  async fn rollback_clients(&self, started: Vec<ClientTransport>, attached: Vec<String>) {
    for cid in attached {
      self.connected_ids.lock().await.remove(&cid);
      self.host.disconnect_client(&cid).await;
    }
    for c in started {
      c.stop().await;
    }
  }

  async fn start_client_role(&self, handle: HandleMap) -> Result<()> {
    let targets = self.client_targets()?;
    let mut parsed_opts = parse_connect_options(
      &self.config.philia,
      self.config.philia.rpc_type == PhiliaRpcType::WebSocket,
    );
    parsed_opts.connect = parsed_opts
      .connect
      .with_frame_observer(self.metrics.make_frame_observer());
    let mut started: Vec<ClientTransport> = Vec::new();
    let mut attached: Vec<String> = Vec::new();

    for target in targets {
      let transport_res: Result<ClientTransport> = match self.config.philia.rpc_type {
        PhiliaRpcType::Socket => {
          let norm_target = normalize_socket_connect_target(&target);
          let cli = SocketClient::new(handle.clone(), parsed_opts.connect.clone());
          connect_socket_client(&cli, &norm_target)
            .await
            .map(|()| ClientTransport::Socket {
              target: norm_target,
              client: cli,
            })
        }
        PhiliaRpcType::WebSocket => {
          let cli = WsClient::new(handle.clone(), parsed_opts.connect.clone());
          cli.connect(&target).await.map(|()| ClientTransport::Ws {
            target: target.clone(),
            client: cli,
          })
        }
        PhiliaRpcType::Http => Ok(ClientTransport::Http(Arc::new(HttpRpcClient::new(
          target.clone(),
        )))),
      };

      let transport = match transport_res {
        Ok(t) => t,
        Err(err) => {
          self.rollback_clients(started, attached).await;
          return Err(err);
        }
      };

      let ep = transport.as_endpoint();
      let subscribe = transport.supports_bidirectional_events();
      started.push(transport);

      match attach_impl_endpoint(&self.host, &self.connected_ids, ep, subscribe).await {
        Ok(cid) => attached.push(cid),
        Err(err) => {
          self.rollback_clients(started, attached).await;
          return Err(err);
        }
      }
    }

    let paired: Vec<(String, ClientTransport)> = attached.into_iter().zip(started).collect();
    *self.clients.lock().await = paired;

    if parsed_opts.reconnect_enabled {
      // Spawn client reconnect supervisor so dropped Socket/WebSocket connections automatically
      // fire disconnect_client, reconnect, re-fetch selfInfo, and re-subscribe via receiveEvent.
      let clients_ref = Arc::clone(&self.clients);
      let host_ref = Arc::clone(&self.host);
      let ids_ref = Arc::clone(&self.connected_ids);
      let rpc_cfg = self.config.philia.clone();
      let delay = parsed_opts.reconnect_delay;
      let watcher = tokio::spawn(async move {
        let mut ticker = tokio::time::interval(delay);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
          ticker.tick().await;
          let mut guard = clients_ref.lock().await;
          for (current_id, transport) in guard.iter_mut() {
            if !transport.supports_bidirectional_events() || transport.is_open() {
              continue;
            }
            if !current_id.is_empty() {
              let prev = std::mem::take(current_id);
              if ids_ref.lock().await.remove(&prev) {
                host_ref.disconnect_client(&prev).await;
              }
            }
            if transport.reconnect(&handle, &rpc_cfg).await.is_ok() {
              let ep = transport.as_endpoint();
              if let Ok(new_id) = attach_impl_endpoint(&host_ref, &ids_ref, ep, true).await {
                *current_id = new_id;
              }
            }
          }
        }
      });
      *self.watcher_task.lock().await = Some(watcher);
    }

    Ok(())
  }

  async fn start_server_role(&self, handle: HandleMap) -> Result<()> {
    let server = match self.config.philia.rpc_type {
      PhiliaRpcType::Socket => {
        let listen_target = match &self.config.philia.path {
          Some(PhiliaRpcPath::Single(s)) => {
            normalize_socket_connect_target(&resolve_rpc_path(&self.base_dir, s))
          }
          Some(PhiliaRpcPath::Port(port)) => format!("tcp://127.0.0.1:{port}"),
          None => normalize_socket_connect_target(&resolve_rpc_path(
            &self.base_dir,
            &self.config.philia.name,
          )),
          _ => {
            return Err(PhiliaError::new(
              "TypeError",
              "invalid Philia Socket server path",
            ));
          }
        };
        let mut parsed = parse_connect_options(&self.config.philia, false);
        parsed.connect = parsed
          .connect
          .with_frame_observer(self.metrics.make_frame_observer());
        let srv = SocketServer::new(handle, parsed.connect, parsed.limit);
        let unix_socket_file = listen_socket_server(&srv, &listen_target).await?;
        Arc::new(ServerTransport::Socket {
          server: Arc::new(srv),
          unix_socket_file,
        })
      }
      PhiliaRpcType::WebSocket => {
        let bind_addr = match &self.config.philia.path {
          Some(PhiliaRpcPath::Port(port)) => format!("127.0.0.1:{port}"),
          Some(PhiliaRpcPath::Single(s)) => {
            let trimmed = s.trim();
            if let Ok(port) = trimmed.parse::<u16>() {
              format!("127.0.0.1:{port}")
            } else {
              trimmed.to_string()
            }
          }
          _ => {
            return Err(PhiliaError::new(
              "TypeError",
              "invalid Philia WebSocket server port",
            ));
          }
        };
        let mut parsed = parse_connect_options(&self.config.philia, true);
        parsed.connect = parsed
          .connect
          .with_frame_observer(self.metrics.make_frame_observer());
        let srv = WsServer::new(handle, parsed.connect, parsed.limit);
        srv.listen(&bind_addr).await?;
        Arc::new(ServerTransport::Ws(Arc::new(srv)))
      }
      PhiliaRpcType::Http => {
        return Err(PhiliaError::new(
          "TypeError",
          "HTTP transport cannot receive bidirectional events as an App Server",
        ));
      }
    };

    let srv_ref = Arc::clone(&server);
    let host_ref = Arc::clone(&self.host);
    let ids_ref = Arc::clone(&self.connected_ids);
    let watcher = tokio::spawn(async move {
      let mut ticker = tokio::time::interval(Duration::from_millis(25));
      ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
      loop {
        ticker.tick().await;
        let sessions = srv_ref.clients();
        let mut active_set = HashSet::with_capacity(sessions.len());

        for session in sessions {
          if !session.is_open() {
            continue;
          }
          let id = session.id().to_string();
          active_set.insert(id.clone());
          let known = { ids_ref.lock().await.contains(&id) };
          if !known {
            let ep: Arc<dyn RpcEndpoint> = Arc::new(SessionEndpoint(session));
            if let Err(err) = attach_impl_endpoint(&host_ref, &ids_ref, ep, true).await {
              warn!(client_id = %id, error = %err, "failed to initialize inbound Impl session");
            }
          }
        }

        let stale: Vec<String> = {
          let mut ids = ids_ref.lock().await;
          let removed: Vec<String> = ids
            .iter()
            .filter(|id| !active_set.contains(*id))
            .cloned()
            .collect();
          for id in &removed {
            ids.remove(id);
          }
          removed
        };
        for id in stale {
          host_ref.disconnect_client(&id).await;
        }
      }
    });

    *self.server.lock().await = Some(server);
    *self.watcher_task.lock().await = Some(watcher);
    Ok(())
  }
}

#[async_trait]
impl ManagedProject for Project {
  fn name(&self) -> &str {
    &self.config.name
  }

  fn verify_config(&self) -> Result<()> {
    self.config.verify()
  }

  fn data_plane_metrics(&self) -> Option<Arc<DataPlaneMetrics>> {
    Some(Arc::clone(&self.metrics))
  }

  async fn list_sub_plugins(&self) -> Vec<SubPluginInfo> {
    self.host.manager.list_sub_plugins()
  }

  async fn set_sub_plugin_enabled(
    &self,
    target: &str,
    enabled: bool,
  ) -> Result<Vec<SubPluginInfo>> {
    self
      .host
      .manager
      .set_sub_plugin_enabled(target, enabled)
      .await
  }

  async fn start(&self) -> Result<()> {
    self.config.verify()?;
    self.host.start().await;
    let handle = self.build_handle_map();

    let res = match self.config.philia.role {
      PhiliaRpcRole::Client => self.start_client_role(handle).await,
      PhiliaRpcRole::Server => self.start_server_role(handle).await,
    };

    if let Err(err) = res {
      self.host.stop().await;
      return Err(err);
    }
    Ok(())
  }

  async fn stop(&self) -> Result<()> {
    if let Some(task) = self.watcher_task.lock().await.take() {
      task.abort();
      let _ = task.await;
    }

    let ids: Vec<String> = self.connected_ids.lock().await.drain().collect();
    for id in ids {
      self.host.disconnect_client(&id).await;
    }

    if let Some(srv) = self.server.lock().await.take() {
      srv.stop().await;
    }

    let clients: Vec<(String, ClientTransport)> = self.clients.lock().await.drain(..).collect();
    for (_, c) in clients {
      c.stop().await;
    }

    self.host.stop().await;
    Ok(())
  }
}

/// Computes the normalized listen target for a standalone `<base_dir>/Manager` Socket RPC server.
pub fn resolve_manager_listen_target(manager: &ProjectManager, base_dir: &Path) -> String {
  let raw_mgr_path = match &manager.config.philia.path {
    Some(PhiliaRpcPath::Single(s)) => resolve_rpc_path(base_dir, s),
    Some(PhiliaRpcPath::Port(port)) => format!("tcp://127.0.0.1:{port}"),
    _ => resolve_rpc_path(base_dir, "Manager"),
  };
  normalize_socket_connect_target(&raw_mgr_path)
}

/// Bind a standalone `<base_dir>/Manager` Socket RPC server when running outside an external host
/// (`PHILIA_MANAGER_HOSTED` / `PHILIA_MANAGED` unset), enabling `philia-rs tui`/`stop` and
/// TypeScript `node . tui` to query logs, notices, `closeConsole`, and trigger graceful `stop`.
pub async fn start_standalone_manager_rpc(
  manager: &Arc<ProjectManager>,
  base_dir: &Path,
) -> Result<(SocketServer, Arc<Notify>)> {
  let stop_notify = Arc::new(Notify::new());
  let stop_signal = Arc::clone(&stop_notify);
  let dispatcher = manager.dispatcher();

  let handle = HandleMap::new();
  handle.set("closeConsole", |_params, _ep| async move {
    philia_util::close_stdout();
    Ok(Value::Null)
  });

  let disp_stop = dispatcher.clone();
  handle.set("stop", move |params, ep| {
    let disp = disp_stop.clone();
    let notify = Arc::clone(&stop_signal);
    async move {
      let res = disp.dispatch("stop", params, Some(ep)).await;
      notify.notify_one();
      res
    }
  });

  handle.set_default(move |method, params, ep| {
    let disp = dispatcher.clone();
    async move { disp.dispatch(&method, params, Some(ep)).await }
  });

  let listen_target = resolve_manager_listen_target(manager, base_dir);
  let parsed = parse_connect_options(&manager.config.philia, false);
  let server = SocketServer::new(handle, parsed.connect, parsed.limit);
  let _ = listen_socket_server(&server, &listen_target).await?;
  Ok((server, stop_notify))
}

/// Removes any filesystem Unix Domain Socket bound for the standalone Manager RPC server.
pub fn cleanup_standalone_manager_socket(manager: &ProjectManager, base_dir: &Path) {
  #[cfg(unix)]
  {
    let listen_target = resolve_manager_listen_target(manager, base_dir);
    if let Some(sock_path) = unix_filesystem_socket_path(&listen_target) {
      cleanup_unix_socket_file(&sock_path);
    }
  }
  #[cfg(not(unix))]
  {
    let _ = (manager, base_dir);
  }
}
