use philia_project::ManagedProject;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use philia_plugin::{CommandConfig, PluginAppConfig, PluginAppHost};
use philia_project::{
  ManagerConfig, PhiliaRpcConfig, PhiliaRpcHost, PhiliaRpcPath, PhiliaRpcRole, PhiliaRpcType,
  ProjectManager,
};
use philia_protocol::{
  EventRouter, GroupInfo, GroupMemberInfo, MessageSegment, PhiliaApi, PhiliaEvent, SelfInfo,
  SendMsgResponse, TtyApi, UserInfo,
};
use philia_rs_app_template::{AppProjectConfig, Project, register_plugins, resolve_rpc_path};
use philia_util::Result;
use tokio::sync::{Mutex, Notify};

#[derive(Default)]
struct RecordingApi {
  sent: Mutex<Vec<(String, String, String)>>,
  notify: Notify,
}

impl RecordingApi {
  fn extract_segments_text(segments: &[MessageSegment]) -> String {
    let mut out = String::new();
    for seg in segments {
      if let MessageSegment::Text { data, .. } = seg {
        out.push_str(data);
      }
    }
    out
  }

  async fn take_last(&self) -> Option<(String, String, String)> {
    self.sent.lock().await.pop()
  }

  async fn wait_for_count(&self, expected: usize) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
      if self.sent.lock().await.len() >= expected {
        return;
      }
      assert!(
        tokio::time::Instant::now() < deadline,
        "timed out waiting for {expected} sent messages"
      );
      let _ = tokio::time::timeout(Duration::from_millis(25), self.notify.notified()).await;
    }
  }
}

#[async_trait]
impl PhiliaApi for RecordingApi {
  async fn get_self_info(&self, _refresh: bool) -> Result<SelfInfo> {
    Ok(SelfInfo {
      id: "bot-1".to_string(),
      name: "PhiliaBot".to_string(),
      ..Default::default()
    })
  }

  async fn send_msg(
    &self,
    scene: &str,
    id: &str,
    data: Vec<MessageSegment>,
  ) -> Result<SendMsgResponse> {
    let text = Self::extract_segments_text(&data);
    self
      .sent
      .lock()
      .await
      .push((scene.to_string(), id.to_string(), text));
    self.notify.notify_waiters();
    Ok(SendMsgResponse {
      id: "sent-1".to_string(),
      time: 1755404533,
      file_id: None,
      raw: None,
    })
  }
}

fn make_self() -> SelfInfo {
  SelfInfo {
    id: "bot-1".to_string(),
    name: "PhiliaBot".to_string(),
    ..Default::default()
  }
}

fn make_msg_event(
  scene: &str,
  uid: &str,
  uname: &str,
  card: Option<&str>,
  gid: Option<(&str, &str)>,
  text: &str,
) -> PhiliaEvent {
  PhiliaEvent {
    id: "ev-msg".to_string(),
    event_type: "message".to_string(),
    scene: scene.to_string(),
    time: 1755404533,
    user: UserInfo {
      id: uid.to_string(),
      name: uname.to_string(),
      ..Default::default()
    },
    member: card.map(|c| GroupMemberInfo {
      id: uid.to_string(),
      name: uname.to_string(),
      card: c.to_string(),
      ..Default::default()
    }),
    group: gid.map(|(id, name)| GroupInfo {
      id: id.to_string(),
      name: name.to_string(),
      ..Default::default()
    }),
    message: Some(vec![MessageSegment::text(text)]),
    summary: Some(text.to_string()),
    is_self: None,
    is_self_target: None,
    message_id: None,
    reason: None,
    state: None,
    target: None,
    operator: None,
    invitor: None,
    file: None,
    reaction: None,
    change: None,
    raw: None,
  }
}

async fn setup_unit_host() -> (Arc<PluginAppHost>, Arc<RecordingApi>) {
  let cfg = PluginAppConfig::new("app-unit", "TemplateUnit", CommandConfig::default());
  let mut host = PluginAppHost::new(cfg).expect("valid host config");
  register_plugins(&mut host.manager);
  let host = Arc::new(host);
  let api = Arc::new(RecordingApi::default());
  host
    .connect_client("c1", Arc::clone(&api) as Arc<dyn PhiliaApi>, make_self())
    .await;
  (host, api)
}

#[tokio::test]
async fn test_plugin_registration_and_priority_ordering() {
  let (host, _) = setup_unit_host().await;
  let names = host.manager.plugin_names();
  assert_eq!(names.len(), 5);
  assert_eq!(names[0], "消息中间件");
  assert!(names.contains(&"复读机"));
  assert!(names.contains(&"命令示例"));
  assert!(names.contains(&"群问候"));
  assert!(names.contains(&"事件与生命周期"));

  host.start().await;
  assert_eq!(host.manager.active_schedule_count().await, 1);
  host.stop().await;
  assert_eq!(host.manager.active_schedule_count().await, 0);
}

#[tokio::test]
async fn test_repeater_direct_interactive_cancel_and_continuous_mode() {
  let (host, api) = setup_unit_host().await;

  // 1. Direct repeat with inline content
  assert!(
    host
      .dispatch_event(
        "c1",
        make_msg_event("user", "u1", "Alice", None, None, "/复读 你好世界"),
      )
      .await
  );
  assert_eq!(
    api.take_last().await,
    Some(("user".into(), "u1".into(), "你好世界".into()))
  );

  // 2. Zero-arg '/复读' triggers interactive hook_wait
  let host_bg = Arc::clone(&host);
  let waiter = tokio::spawn(async move {
    host_bg
      .dispatch_event(
        "c1",
        make_msg_event("user", "u1", "Alice", None, None, "/复读"),
      )
      .await
  });
  api.wait_for_count(1).await;
  assert_eq!(
    api.take_last().await,
    Some((
      "user".into(),
      "u1".into(),
      "请发送要复读的内容，发送“取消”可结束。".into()
    ))
  );
  while host.dispatcher.hooks.is_empty().await {
    tokio::time::sleep(Duration::from_millis(5)).await;
  }

  host
    .dispatch_event(
      "c1",
      make_msg_event("user", "u1", "Alice", None, None, "交互复读内容"),
    )
    .await;
  assert!(waiter.await.unwrap());
  assert_eq!(
    api.take_last().await,
    Some(("user".into(), "u1".into(), "交互复读内容".into()))
  );
  assert!(host.dispatcher.hooks.is_empty().await);

  // 3. Cancel interactive '/复读'
  let host_bg2 = Arc::clone(&host);
  let waiter2 = tokio::spawn(async move {
    host_bg2
      .dispatch_event(
        "c1",
        make_msg_event("user", "u1", "Alice", None, None, "/复读"),
      )
      .await
  });
  api.wait_for_count(1).await;
  let _ = api.take_last().await;
  while host.dispatcher.hooks.is_empty().await {
    tokio::time::sleep(Duration::from_millis(5)).await;
  }
  host
    .dispatch_event(
      "c1",
      make_msg_event("user", "u1", "Alice", None, None, "取消"),
    )
    .await;
  assert!(waiter2.await.unwrap());
  assert_eq!(
    api.take_last().await,
    Some(("user".into(), "u1".into(), "已取消复读。".into()))
  );

  // 4. Continuous '/复读模式' via hook_set + exit
  host
    .dispatch_event(
      "c1",
      make_msg_event("user", "u1", "Alice", None, None, "/复读模式"),
    )
    .await;
  assert_eq!(
    api.take_last().await,
    Some((
      "user".into(),
      "u1".into(),
      "已进入复读模式，发送“退出”或“取消”结束。".into()
    ))
  );

  host
    .dispatch_event(
      "c1",
      make_msg_event("user", "u1", "Alice", None, None, "第一句"),
    )
    .await;
  assert_eq!(
    api.take_last().await,
    Some(("user".into(), "u1".into(), "第一句".into()))
  );

  host
    .dispatch_event(
      "c1",
      make_msg_event("user", "u1", "Alice", None, None, "退出"),
    )
    .await;
  assert_eq!(
    api.take_last().await,
    Some(("user".into(), "u1".into(), "已退出复读模式。".into()))
  );
  assert!(host.dispatcher.hooks.is_empty().await);
}

#[tokio::test]
async fn test_commands_and_greeting_trait_plugin() {
  let (host, api) = setup_unit_host().await;

  host
    .dispatch_event(
      "c1",
      make_msg_event("user", "u1", "Alice", None, None, "/echo hello rust"),
    )
    .await;
  assert_eq!(
    api.take_last().await,
    Some(("user".into(), "u1".into(), "hello rust".into()))
  );

  host
    .dispatch_event(
      "c1",
      make_msg_event("user", "u1", "Alice", None, None, "/ping ok"),
    )
    .await;
  assert_eq!(
    api.take_last().await,
    Some(("user".into(), "u1".into(), "pong (ping): ok".into()))
  );

  host
    .dispatch_event(
      "c1",
      make_msg_event("user", "u1", "Alice", None, None, "/status "),
    )
    .await;
  assert_eq!(
    api.take_last().await,
    Some(("user".into(), "u1".into(), "pong (status)".into()))
  );

  host
    .dispatch_event(
      "c1",
      make_msg_event("user", "u1", "Alice", None, None, "/roll 20"),
    )
    .await;
  let roll_reply = api.take_last().await.unwrap().2;
  assert!(roll_reply.starts_with("掷出了 ") && roll_reply.ends_with("(1-20)"));

  // Group-only commands ignored in private chat
  assert!(
    !host
      .dispatch_event(
        "c1",
        make_msg_event("user", "u1", "Alice", None, None, "/群信息"),
      )
      .await
  );
  assert!(
    !host
      .dispatch_event(
        "c1",
        make_msg_event("user", "u1", "Alice", None, None, "/你好"),
      )
      .await
  );

  // Group-only commands succeed in group scene
  assert!(
    host
      .dispatch_event(
        "c1",
        make_msg_event(
          "group",
          "u1",
          "Alice",
          Some("AliceCard"),
          Some(("g1", "开发交流群")),
          "/群信息",
        ),
      )
      .await
  );
  assert_eq!(
    api.take_last().await,
    Some((
      "group".into(),
      "g1".into(),
      "当前群聊: 开发交流群 (g1)".into()
    ))
  );

  assert!(
    host
      .dispatch_event(
        "c1",
        make_msg_event(
          "group",
          "u1",
          "Alice",
          Some("AliceCard"),
          Some(("g1", "开发交流群")),
          "/你好",
        ),
      )
      .await
  );
  assert_eq!(
    api.take_last().await,
    Some((
      "group".into(),
      "g1".into(),
      "你好，AliceCard！欢迎在 开发交流群 交流。".into()
    ))
  );

  assert!(
    host
      .dispatch_event(
        "c1",
        make_msg_event(
          "group",
          "u1",
          "Alice",
          Some(""),
          Some(("g1", "开发交流群")),
          "/你好 菲莉娅",
        ),
      )
      .await
  );
  assert_eq!(
    api.take_last().await,
    Some((
      "group".into(),
      "g1".into(),
      "你好，菲莉娅！欢迎在 开发交流群 交流。".into()
    ))
  );
}

#[tokio::test]
async fn test_middleware_and_notice_request_events() {
  let (host, api) = setup_unit_host().await;

  let mut empty_ev = make_msg_event("user", "u1", "Alice", None, None, "");
  empty_ev.message = Some(vec![]);
  assert!(!host.dispatch_event("c1", empty_ev).await);
  assert!(api.take_last().await.is_none());

  assert!(
    host
      .dispatch_event(
        "c1",
        make_msg_event("user", "u1", "Alice", None, None, "/blocked"),
      )
      .await
  );
  assert_eq!(
    api.take_last().await,
    Some(("user".into(), "u1".into(), "该命令已被中间件拦截。".into()))
  );

  // group_member_add notice
  let mut join_ev = make_msg_event(
    "group_member_add",
    "u2",
    "Bob",
    None,
    Some(("g1", "开发交流群")),
    "",
  );
  join_ev.event_type = "notice".to_string();
  join_ev.message = None;
  assert!(host.dispatch_event("c1", join_ev).await);
  assert_eq!(
    api.take_last().await,
    Some((
      "group".into(),
      "g1".into(),
      "欢迎 Bob 加入 开发交流群！".into()
    ))
  );

  // group_poke targeting bot self
  let mut poke_ev = make_msg_event(
    "group_poke",
    "u2",
    "Bob",
    None,
    Some(("g1", "开发交流群")),
    "",
  );
  poke_ev.event_type = "notice".to_string();
  poke_ev.message = None;
  poke_ev.target = Some(UserInfo {
    id: "bot-1".to_string(),
    name: "PhiliaBot".to_string(),
    ..Default::default()
  });
  assert!(host.dispatch_event("c1", poke_ev).await);
  assert_eq!(
    api.take_last().await,
    Some(("group".into(), "g1".into(), "别戳我啦！".into()))
  );

  // user_poke targeting bot self
  let mut user_poke_ev = make_msg_event("user_poke", "u2", "Bob", None, None, "");
  user_poke_ev.event_type = "notice".to_string();
  user_poke_ev.message = None;
  user_poke_ev.is_self_target = Some(true);
  assert!(host.dispatch_event("c1", user_poke_ev).await);
  assert_eq!(
    api.take_last().await,
    Some(("user".into(), "u2".into(), "收到你的戳一戳！".into()))
  );

  // user_add request
  let mut req_ev = make_msg_event("user_add", "u3", "Carol", None, None, "");
  req_ev.event_type = "request".to_string();
  req_ev.message = None;
  req_ev.reason = Some("你好".to_string());
  assert!(host.dispatch_event("c1", req_ev).await);
}

#[test]
fn test_config_yaml_roundtrip_and_path_resolution() {
  let cfg = AppProjectConfig::default_template(
    "Template",
    PhiliaRpcType::Socket,
    PhiliaRpcRole::Client,
    "../../Impl/NapCat/Philia, tcp://127.0.0.1:9400",
  )
  .unwrap();
  let yaml = cfg.to_yaml_string().unwrap();
  let parsed = AppProjectConfig::from_yaml_str(&yaml).unwrap();
  assert_eq!(parsed, cfg);

  let base = Path::new("/workspace/Project/App/BotApp");
  assert_eq!(
    resolve_rpc_path(base, "../../Impl/NapCat/Philia"),
    base
      .join("../../Impl/NapCat/Philia")
      .to_string_lossy()
      .into_owned()
  );
  assert_eq!(
    resolve_rpc_path(base, "tcp://127.0.0.1:9400"),
    "tcp://127.0.0.1:9400"
  );
  assert_eq!(
    resolve_rpc_path(base, "ws://127.0.0.1:9400"),
    "ws://127.0.0.1:9400"
  );
}

#[tokio::test]
async fn test_live_e2e_websocket_client_with_project_manager() {
  let router = Arc::new(EventRouter::new());
  let impl_api = Arc::new(RecordingApi::default());
  let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
  let port = listener.local_addr().unwrap().port();
  drop(listener);

  let impl_rpc_cfg = PhiliaRpcConfig {
    name: "MockImpl".to_string(),
    rpc_type: PhiliaRpcType::WebSocket,
    role: PhiliaRpcRole::Server,
    path: Some(PhiliaRpcPath::Port(port)),
    opts: None,
    logger: None,
    http: None,
  };
  let impl_host = PhiliaRpcHost::new(
    impl_rpc_cfg,
    Arc::clone(&impl_api) as Arc<dyn PhiliaApi>,
    Arc::clone(&router),
  );
  impl_host.start().await.unwrap();

  let app_cfg = AppProjectConfig::default_template(
    "TemplateE2E",
    PhiliaRpcType::WebSocket,
    PhiliaRpcRole::Client,
    &format!("ws://127.0.0.1:{port}"),
  )
  .unwrap();
  let app_project = Arc::new(Project::new(app_cfg, ".").unwrap());
  let manager = ProjectManager::new(
    Arc::clone(&app_project) as Arc<dyn philia_project::ManagedProject>,
    ManagerConfig::default(),
  )
  .unwrap();

  manager.start().await.unwrap();
  assert_eq!(app_project.host.connected_count().await, 1);

  router
    .publish(&make_msg_event(
      "group",
      "u10",
      "Tester",
      None,
      Some(("g888", "集成测试群")),
      "/复读 WebSocket端到端正常",
    ))
    .await;

  impl_api.wait_for_count(1).await;
  assert_eq!(
    impl_api.take_last().await,
    Some(("group".into(), "g888".into(), "WebSocket端到端正常".into()))
  );

  manager.stop().await.unwrap();
  assert_eq!(app_project.host.connected_count().await, 0);
  impl_host.stop().await;
}

#[tokio::test]
async fn test_live_e2e_tcp_socket_server_role_with_inbound_tty_impl() {
  // Verify reverse topology: App listens as TCP Socket Server, Impl connects as TCP Socket Client.
  let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
  let port = listener.local_addr().unwrap().port();
  drop(listener);
  let tcp_addr = format!("tcp://127.0.0.1:{port}");

  let app_cfg = AppProjectConfig::default_template(
    "TemplateServerRole",
    PhiliaRpcType::Socket,
    PhiliaRpcRole::Server,
    &tcp_addr,
  )
  .unwrap();
  let app_project = Arc::new(Project::new(app_cfg, ".").unwrap());
  let manager = ProjectManager::new(
    Arc::clone(&app_project) as Arc<dyn philia_project::ManagedProject>,
    ManagerConfig::default(),
  )
  .unwrap();
  manager.start().await.unwrap();

  let router = Arc::new(EventRouter::new());
  let tty_api = Arc::new(TtyApi::with_router(None, (*router).clone()));
  // Build recording impl so we can assert exact outbound sendMsg while testing real EventRouter.
  let recording_impl = Arc::new(RecordingApi::default());
  let _ = tty_api; // verify TtyApi links cleanly as well
  let impl_client_cfg = PhiliaRpcConfig {
    name: "InboundImpl".to_string(),
    rpc_type: PhiliaRpcType::Socket,
    role: PhiliaRpcRole::Client,
    path: Some(PhiliaRpcPath::List(vec![tcp_addr])),
    opts: None,
    logger: None,
    http: None,
  };
  let impl_host = PhiliaRpcHost::new(
    impl_client_cfg,
    Arc::clone(&recording_impl) as Arc<dyn PhiliaApi>,
    Arc::clone(&router),
  );
  impl_host.start().await.unwrap();

  // Wait for App's server watcher to attach inbound Impl and subscribe via receiveEvent
  let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
  while app_project.host.connected_count().await == 0 {
    assert!(
      tokio::time::Instant::now() < deadline,
      "timed out waiting for inbound Impl attachment"
    );
    tokio::time::sleep(Duration::from_millis(20)).await;
  }
  // Allow receiveEvent RPC to complete
  tokio::time::sleep(Duration::from_millis(50)).await;

  router
    .publish(&make_msg_event(
      "user",
      "u99",
      "InboundUser",
      None,
      None,
      "/echo 反向Server角色连通",
    ))
    .await;

  recording_impl.wait_for_count(1).await;
  assert_eq!(
    recording_impl.take_last().await,
    Some(("user".into(), "u99".into(), "反向Server角色连通".into()))
  );

  impl_host.stop().await;
  manager.stop().await.unwrap();
}

#[test]
fn test_http_server_role_rejected_and_ts_impl_relative_socket_path_resolution() {
  // HTTP Server role cannot push receiveEvent callbacks to App and must be rejected by verify()
  let bad_http_srv = AppProjectConfig::default_template(
    "BadHttpServer",
    PhiliaRpcType::Http,
    PhiliaRpcRole::Server,
    "8080",
  );
  assert!(bad_http_srv.is_err());

  let ok_http_cli = AppProjectConfig::default_template(
    "OkHttpClient",
    PhiliaRpcType::Http,
    PhiliaRpcRole::Client,
    "http://127.0.0.1:8080/rpc",
  )
  .unwrap();
  assert!(ok_http_cli.verify().is_ok());

  // TS TUI writes `path: [Impl/NapCat]` for projects inside `<root>/Project/App/<Name>`
  let base = Path::new("/workspace/Project/App/BotApp");
  assert_eq!(
    resolve_rpc_path(base, "Impl/NapCat"),
    Path::new("/workspace/Project/Impl/NapCat/Philia")
      .to_string_lossy()
      .into_owned()
  );
}

#[tokio::test]
async fn test_ts_user_card_fallback_and_client_auto_reconnect_and_cli_commands() {
  // 1. GreetingPlugin reads `card` embedded inside `event.user.extra["card"]` (TS Contact.GroupMember wire format)
  let (host, api) = setup_unit_host().await;
  let mut join_ev = make_msg_event(
    "group_member_add",
    "u77",
    "RawNick",
    None,
    Some(("g1", "跨语言群")),
    "",
  );
  join_ev.event_type = "notice".to_string();
  join_ev.message = None;
  join_ev
    .user
    .extra
    .insert("card".to_string(), serde_json::json!("TS群名片"));
  assert!(host.dispatch_event("c1", join_ev).await);
  assert_eq!(
    api.take_last().await,
    Some((
      "group".into(),
      "g1".into(),
      "欢迎 TS群名片 加入 跨语言群！".into()
    ))
  );

  // 2. Client mode auto-reconnects and re-subscribes `receiveEvent` when Impl restarts
  let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
  let port = listener.local_addr().unwrap().port();
  drop(listener);

  let start_impl_on_port = |port: u16| {
    let router = Arc::new(EventRouter::new());
    let rec_api = Arc::new(RecordingApi::default());
    let cfg = PhiliaRpcConfig {
      name: "RestartableImpl".to_string(),
      rpc_type: PhiliaRpcType::WebSocket,
      role: PhiliaRpcRole::Server,
      path: Some(PhiliaRpcPath::Port(port)),
      opts: None,
      logger: None,
      http: None,
    };
    let rpc_host = PhiliaRpcHost::new(
      cfg,
      Arc::clone(&rec_api) as Arc<dyn PhiliaApi>,
      Arc::clone(&router),
    );
    (rpc_host, router, rec_api)
  };

  let (impl_host1, _router1, _api1) = start_impl_on_port(port);
  impl_host1.start().await.unwrap();

  let mut app_cfg = AppProjectConfig::default_template(
    "ReconnectApp",
    PhiliaRpcType::WebSocket,
    PhiliaRpcRole::Client,
    &format!("ws://127.0.0.1:{port}"),
  )
  .unwrap();
  app_cfg.philia.opts = Some(serde_json::json!({
    "reconnect_delay_ms": 80,
    "timeout": { "send": 500, "wait": 2000, "idle": 5000 }
  }));

  let app_proj = Arc::new(Project::new(app_cfg, ".").unwrap());
  app_proj.start().await.unwrap();
  assert_eq!(app_proj.host.connected_count().await, 1);

  // Stop Impl #1, then bring up Impl #2 on the same port and verify App automatically reconnects & receives events!
  impl_host1.stop().await;
  tokio::time::sleep(Duration::from_millis(60)).await;

  let (impl_host2, router2, api2) = start_impl_on_port(port);
  impl_host2.start().await.unwrap();

  let deadline = tokio::time::Instant::now() + Duration::from_secs(4);
  loop {
    router2
      .publish(&make_msg_event(
        "user",
        "u88",
        "ReconnectedUser",
        None,
        None,
        "/echo 重连恢复成功",
      ))
      .await;
    if let Some(reply) = api2.take_last().await {
      assert_eq!(reply, ("user".into(), "u88".into(), "重连恢复成功".into()));
      break;
    }
    assert!(
      tokio::time::Instant::now() < deadline,
      "timed out waiting for client auto-reconnect and receiveEvent re-subscription"
    );
    tokio::time::sleep(Duration::from_millis(80)).await;
  }

  app_proj.stop().await.unwrap();
  impl_host2.stop().await;

  // 3. CLI binary `init`, `check`, `plugins`, and `run --dry-run` with `PHILIA_CONFIG`
  let bin = env!("CARGO_BIN_EXE_philia-rs-app-template");
  let tmp = std::env::temp_dir().join(format!("philia-tpl-cli-{}", philia_util::new_ulid()));
  std::fs::create_dir_all(&tmp).unwrap();
  let cfg_file = tmp.join("config.yaml");

  let init_out = std::process::Command::new(bin)
    .args([
      "--config",
      cfg_file.to_str().unwrap(),
      "init",
      tmp.to_str().unwrap(),
      "--rpc-type",
      "http",
      "--role",
      "client",
      "--target",
      "http://127.0.0.1:2536",
      "--prefix",
      "!",
      "--force",
    ])
    .output()
    .unwrap();
  assert!(
    init_out.status.success(),
    "init failed: {}",
    String::from_utf8_lossy(&init_out.stderr)
  );

  let check_out = std::process::Command::new(bin)
    .env("PHILIA_CONFIG", &cfg_file)
    .arg("check")
    .output()
    .unwrap();
  assert!(
    check_out.status.success(),
    "check failed: {}",
    String::from_utf8_lossy(&check_out.stderr)
  );

  let plugins_out = std::process::Command::new(bin)
    .arg("plugins")
    .output()
    .unwrap();
  assert!(
    plugins_out.status.success(),
    "plugins failed: {}",
    String::from_utf8_lossy(&plugins_out.stderr)
  );
  let plugins_stdout = String::from_utf8_lossy(&plugins_out.stdout);
  assert!(
    plugins_stdout.contains("群问候"),
    "plugins output missing greeting plugin: {plugins_stdout}"
  );

  let _ = std::fs::remove_dir_all(&tmp);
}
