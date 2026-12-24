use std::collections::HashSet;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use philia_connect::{
  HandleMap, HttpRpcClient, RpcEndpoint, RpcSession, SessionEndpoint, SocketClient, SocketServer,
  WsClient, WsServer,
};
use philia_plugin::{CommandConfig, PluginAppConfig, PluginAppHost, PluginManager};
use philia_project::{
  LoggerConfig, ManagedProject, ManagerConfig, PhiliaRpcConfig, PhiliaRpcPath, PhiliaRpcRole,
  PhiliaRpcType,
};
use philia_protocol::{EventSubscription, PhiliaApi, PhiliaEvent, RpcApiClient};
use philia_util::{PhiliaError, Result, new_ulid};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::Mutex;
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

/// Registers all built-in template plugins onto the given [`PluginManager`].
pub fn register_plugins(manager: &mut PluginManager) {
  manager.register(middleware_plugin());
  manager.register(repeater_plugin());
  manager.register(command_plugin());
  manager.register_trait(&GreetingPlugin);
  manager.register(event_notice_plugin());
}

/// Application project configuration compatible with `Project/App/<name>/config.yml`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct AppProjectConfig {
  pub id: String,
  pub name: String,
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
    let path = match (rpc_type, role) {
      (PhiliaRpcType::Socket, PhiliaRpcRole::Server) => {
        Some(PhiliaRpcPath::Single(target.to_string()))
      }
      (PhiliaRpcType::WebSocket | PhiliaRpcType::Http, PhiliaRpcRole::Server) => {
        let port: u16 = target.parse().map_err(|_| {
          PhiliaError::new(
            "TypeError",
            format!("server port must be a valid u16 integer, got '{target}'"),
          )
        })?;
        Some(PhiliaRpcPath::Port(port))
      }
      (_, PhiliaRpcRole::Client) => {
        let list: Vec<String> = target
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
      name: name.clone(),
      command: CommandConfig::default(),
      philia: PhiliaRpcConfig {
        name: format!("{name}App"),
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
    self.to_plugin_app_config().verify_config()?;
    self.philia.verify()?;
    if let Some(ref mgr) = self.manager {
      mgr.verify()?;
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

/// Resolves relative Socket paths and `file://` URIs against the project directory.
pub fn resolve_rpc_path(base_dir: &Path, raw: &str) -> String {
  let trimmed = raw.trim();
  if trimmed.starts_with("tcp://")
    || trimmed.starts_with("ws://")
    || trimmed.starts_with("wss://")
    || trimmed.starts_with("http://")
    || trimmed.starts_with("https://")
  {
    return trimmed.to_string();
  }
  if trimmed.starts_with("file://") {
    let p = philia_util::file_uri_to_path(trimmed);
    if p.is_absolute() {
      return p.to_string_lossy().into_owned();
    }
    return base_dir.join(p).to_string_lossy().into_owned();
  }
  let p = Path::new(trimmed);
  if p.is_absolute() {
    trimmed.to_string()
  } else {
    base_dir.join(p).to_string_lossy().into_owned()
  }
}

enum ServerTransport {
  Socket(Arc<SocketServer>),
  Ws(Arc<WsServer>),
}

impl ServerTransport {
  fn clients(&self) -> Vec<Arc<RpcSession>> {
    match self {
      Self::Socket(s) => s.clients(),
      Self::Ws(s) => s.clients(),
    }
  }

  fn local_addr(&self) -> Option<SocketAddr> {
    match self {
      Self::Socket(s) => s.local_addr(),
      Self::Ws(s) => s.local_addr(),
    }
  }

  async fn stop(&self) {
    match self {
      Self::Socket(s) => s.close().await,
      Self::Ws(s) => s.close().await,
    }
  }
}

enum ClientTransport {
  Socket(Arc<SocketClient>),
  Ws(Arc<WsClient>),
  Http(Arc<HttpRpcClient>),
}

impl ClientTransport {
  fn as_endpoint(&self) -> Arc<dyn RpcEndpoint> {
    match self {
      Self::Socket(c) => Arc::clone(c) as Arc<dyn RpcEndpoint>,
      Self::Ws(c) => Arc::clone(c) as Arc<dyn RpcEndpoint>,
      Self::Http(c) => Arc::clone(c) as Arc<dyn RpcEndpoint>,
    }
  }

  fn supports_bidirectional_events(&self) -> bool {
    !matches!(self, Self::Http(_))
  }

  async fn stop(&self) {
    match self {
      Self::Socket(c) => c.close().await,
      Self::Ws(c) => c.close().await,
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
  clients: Mutex<Vec<ClientTransport>>,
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
      clients: Mutex::new(Vec::new()),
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
    self.host.stop().await;
  }

  async fn start_client_role(&self, handle: HandleMap) -> Result<()> {
    let targets = self.client_targets()?;
    let mut started: Vec<ClientTransport> = Vec::new();
    let mut attached: Vec<String> = Vec::new();

    for target in targets {
      let transport_res: Result<ClientTransport> = match self.config.philia.rpc_type {
        PhiliaRpcType::Socket => {
          let cli = SocketClient::from_defaults(handle.clone());
          cli
            .connect(&target)
            .await
            .map(|()| ClientTransport::Socket(cli))
        }
        PhiliaRpcType::WebSocket => {
          let cli = WsClient::from_defaults(handle.clone());
          cli
            .connect(&target)
            .await
            .map(|()| ClientTransport::Ws(cli))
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

    *self.clients.lock().await = started;
    Ok(())
  }

  async fn start_server_role(&self, handle: HandleMap) -> Result<()> {
    let server = match self.config.philia.rpc_type {
      PhiliaRpcType::Socket => {
        let listen_target = match &self.config.philia.path {
          Some(PhiliaRpcPath::Single(s)) => resolve_rpc_path(&self.base_dir, s),
          Some(PhiliaRpcPath::Port(port)) => format!("tcp://127.0.0.1:{port}"),
          None => resolve_rpc_path(&self.base_dir, "Philia"),
          _ => {
            return Err(PhiliaError::new(
              "TypeError",
              "invalid Philia Socket server path",
            ));
          }
        };
        let srv = SocketServer::from_defaults(handle);
        srv.listen(&listen_target).await?;
        Arc::new(ServerTransport::Socket(Arc::new(srv)))
      }
      PhiliaRpcType::WebSocket => {
        let bind_addr = match &self.config.philia.path {
          Some(PhiliaRpcPath::Port(port)) => format!("127.0.0.1:{port}"),
          Some(PhiliaRpcPath::Single(s)) => s.clone(),
          _ => {
            return Err(PhiliaError::new(
              "TypeError",
              "invalid Philia WebSocket server port",
            ));
          }
        };
        let srv = WsServer::from_defaults(handle);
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

    let clients: Vec<ClientTransport> = self.clients.lock().await.drain(..).collect();
    for c in clients {
      c.stop().await;
    }

    self.host.stop().await;
    Ok(())
  }
}
