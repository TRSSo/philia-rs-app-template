use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use philia_connect::{ConnectOptions, HandleMap, RpcEndpoint, SocketClient};
use philia_plugin::{CommandConfig, PluginAppConfig, PluginAppHost};
use philia_project::{
  ManagedProject, ManagerConfig, PhiliaRpcConfig, PhiliaRpcHost, PhiliaRpcPath, PhiliaRpcRole,
  PhiliaRpcType, ProjectManager,
};
use philia_protocol::{
  EventRouter, GroupInfo, GroupMemberInfo, MessageSegment, PhiliaApi, PhiliaEvent, SelfInfo,
  SendMsgResponse, TtyApi, UserInfo,
};
use philia_rs_app_template::app::cleanup_standalone_manager_socket;
use philia_rs_app_template::{
  AppProjectConfig, Project, is_windows_named_pipe, normalize_lexical_path, register_plugins,
  resolve_rpc_path, resolve_rpc_path_with_name, start_standalone_manager_rpc,
};
use philia_util::Result;
use serde_json::json;
use tokio::sync::{Mutex, Notify};

struct TempDirGuard(PathBuf);

impl TempDirGuard {
  fn new(prefix: &str) -> Self {
    let dir = std::env::temp_dir().join(format!("{prefix}-{}", philia_util::new_ulid()));
    std::fs::create_dir_all(&dir).expect("create temp test dir");
    Self(dir)
  }

  /// Short path suitable for Unix Domain Sockets on macOS (`sun_path` <= 104 bytes).
  #[cfg(unix)]
  fn new_short_uds() -> Self {
    let base = if Path::new("/tmp").is_dir() {
      PathBuf::from("/tmp")
    } else {
      std::env::temp_dir()
    };
    let ulid = philia_util::new_ulid();
    let suffix = &ulid[ulid.len().saturating_sub(10)..];
    let dir = base.join(format!("p-{suffix}"));
    std::fs::create_dir_all(&dir).expect("create short UDS temp dir");
    Self(dir)
  }

  fn path(&self) -> &Path {
    &self.0
  }
}

impl Drop for TempDirGuard {
  fn drop(&mut self) {
    let _ = std::fs::remove_dir_all(&self.0);
  }
}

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
    let deadline = tokio::time::Instant::now() + Duration::from_secs(4);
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
    seq: None,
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

async fn wait_for_non_empty_hooks(host: &PluginAppHost) {
  let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
  while host.dispatcher.hooks.is_empty().await {
    assert!(
      tokio::time::Instant::now() < deadline,
      "timed out waiting for interactive hook registration"
    );
    tokio::time::sleep(Duration::from_millis(5)).await;
  }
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
async fn test_repeater_direct_interactive_cancel_media_isolation_and_continuous_mode() {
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
  wait_for_non_empty_hooks(&host).await;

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
  wait_for_non_empty_hooks(&host).await;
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

  // 4. Continuous '/复读模式' via hook_set + media-summary isolation + exit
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

  // Non-text media message carrying summary="[图片]" must not echo "[图片]" or empty text
  let mut image_only = make_msg_event("user", "u1", "Alice", None, None, "");
  let img_seg: MessageSegment = serde_json::from_value(json!({
    "type": "image",
    "data": "url",
    "name": "pic.png",
    "url": "https://example.invalid/pic.png",
    "summary": "[图片]"
  }))
  .unwrap();
  image_only.message = Some(vec![img_seg]);
  image_only.summary = Some("[图片]".to_string());
  host.dispatch_event("c1", image_only).await;
  assert!(api.take_last().await.is_none());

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

  // user_add & group_add requests
  let mut req_ev = make_msg_event("user_add", "u3", "Carol", None, None, "");
  req_ev.event_type = "request".to_string();
  req_ev.message = None;
  req_ev.reason = Some("你好".to_string());
  assert!(host.dispatch_event("c1", req_ev).await);

  let mut grp_req_ev = make_msg_event(
    "group_add",
    "u4",
    "Dave",
    None,
    Some(("g1", "开发交流群")),
    "",
  );
  grp_req_ev.event_type = "request".to_string();
  grp_req_ev.message = None;
  grp_req_ev.reason = Some("申请入群".to_string());
  assert!(host.dispatch_event("c1", grp_req_ev).await);
}

#[test]
fn test_config_yaml_roundtrip_and_real_tempdir_path_resolution() {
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

  // Malformed tcp:// Socket endpoint is caught by AppProjectConfig::verify()
  assert!(
    AppProjectConfig::default_template(
      "BadTcp",
      PhiliaRpcType::Socket,
      PhiliaRpcRole::Client,
      "tcp://127.0.0.1:99999",
    )
    .is_err()
  );
  assert!(
    AppProjectConfig::default_template(
      "BadTcpMissingPort",
      PhiliaRpcType::Socket,
      PhiliaRpcRole::Server,
      "tcp://127.0.0.1",
    )
    .is_err()
  );

  // Real temporary filesystem workspace test across Windows, macOS, and Linux
  let tmp = TempDirGuard::new("philia-tpl-paths");
  let project_root = normalize_lexical_path(&tmp.path().join("Project"));
  let app_dir = project_root.join("App").join("BotApp");
  let impl_dir = project_root.join("Impl").join("NapCat");
  let custom_impl_dir = project_root.join("Impl").join("CustomImpl");
  let tcp_impl_dir = project_root.join("Impl").join("TcpImpl");
  std::fs::create_dir_all(&app_dir).unwrap();
  std::fs::create_dir_all(&impl_dir).unwrap();
  std::fs::create_dir_all(&custom_impl_dir).unwrap();
  std::fs::create_dir_all(&tcp_impl_dir).unwrap();

  let expected_napcat_sock = impl_dir.join("Philia").to_string_lossy().into_owned();

  assert_eq!(
    resolve_rpc_path(&app_dir, "../../Impl/NapCat/Philia"),
    expected_napcat_sock
  );
  assert_eq!(
    resolve_rpc_path(&app_dir, r"..\..\Impl\NapCat\Philia"),
    expected_napcat_sock
  );
  assert_eq!(
    resolve_rpc_path(&app_dir, "Impl/NapCat"),
    expected_napcat_sock
  );
  assert_eq!(
    resolve_rpc_path(&app_dir, r"Impl\NapCat"),
    expected_napcat_sock
  );
  assert_eq!(
    resolve_rpc_path_with_name(&app_dir, "Impl/NapCat", "CustomEndpoint"),
    impl_dir
      .join("CustomEndpoint")
      .to_string_lossy()
      .into_owned()
  );

  // Target Impl config.yml inspection (custom local socket filename and custom TCP endpoint)
  std::fs::write(
    custom_impl_dir.join("config.yml"),
    "id: i1\nname: CustomImpl\nphilia:\n  name: Philia\n  type: Socket\n  role: Server\n  path: CustomSock\n",
  )
  .unwrap();
  assert_eq!(
    resolve_rpc_path(&app_dir, "Impl/CustomImpl"),
    custom_impl_dir
      .join("CustomSock")
      .to_string_lossy()
      .into_owned()
  );

  std::fs::write(
    tcp_impl_dir.join("config.yaml"),
    "id: i2\nname: TcpImpl\nphilia:\n  name: Philia\n  type: Socket\n  role: Server\n  path: tcp://127.0.0.1:9555\n",
  )
  .unwrap();
  assert_eq!(
    resolve_rpc_path(&app_dir, r"Impl\TcpImpl"),
    "tcp://127.0.0.1:9555"
  );

  // Real file:// URI roundtrip (including spaces) and scheme preservation
  let spaced_sock = project_root.join("Impl").join("My Bot").join("Philia");
  if let Some(uri) = philia_util::path_to_file_uri(&spaced_sock) {
    assert_eq!(
      resolve_rpc_path(&app_dir, &uri),
      spaced_sock.to_string_lossy().into_owned()
    );
  }
  assert_eq!(
    resolve_rpc_path(&app_dir, "file://../../Impl/NapCat/Philia"),
    expected_napcat_sock
  );
  assert_eq!(
    resolve_rpc_path(&app_dir, "unix://../../Impl/NapCat/Philia"),
    format!("unix://{expected_napcat_sock}")
  );
  assert_eq!(
    resolve_rpc_path(&app_dir, "tcp://127.0.0.1:9400"),
    "tcp://127.0.0.1:9400"
  );
  assert_eq!(
    resolve_rpc_path(&app_dir, "TCP://[::1]:9400"),
    "tcp://[::1]:9400"
  );
  assert_eq!(
    resolve_rpc_path(&app_dir, "ws://127.0.0.1:9400"),
    "ws://127.0.0.1:9400"
  );
  assert_eq!(
    resolve_rpc_path(&app_dir, "wss://example.com/philia"),
    "wss://example.com/philia"
  );
}

#[test]
fn test_cross_platform_windows_and_posix_path_semantics() {
  // 1. POSIX-style rooted paths (previously failed on Windows x64 when current_dir() drive was prepended)
  let posix_base = Path::new("/workspace/Project/App/BotApp");
  assert_eq!(
    resolve_rpc_path(posix_base, "Impl/NapCat"),
    "/workspace/Project/Impl/NapCat/Philia"
  );
  assert_eq!(
    resolve_rpc_path(posix_base, r"Impl\NapCat"),
    "/workspace/Project/Impl/NapCat/Philia"
  );
  assert_eq!(
    resolve_rpc_path(posix_base, "App/PeerBot"),
    "/workspace/Project/App/PeerBot/Philia"
  );
  assert_eq!(
    resolve_rpc_path(posix_base, "../../Impl/NapCat/Philia"),
    "/workspace/Project/Impl/NapCat/Philia"
  );
  assert_eq!(
    resolve_rpc_path(posix_base, r"..\..\Impl\NapCat\Philia"),
    "/workspace/Project/Impl/NapCat/Philia"
  );
  assert_eq!(
    resolve_rpc_path(posix_base, "file:///var/run/philia%20bot/Philia"),
    "/var/run/philia bot/Philia"
  );
  assert_eq!(
    resolve_rpc_path(posix_base, "file://localhost/var/run/philia/Philia"),
    "/var/run/philia/Philia"
  );
  assert_eq!(
    resolve_rpc_path(posix_base, "unix:///tmp/philia.sock"),
    "unix:///tmp/philia.sock"
  );
  assert_eq!(
    resolve_rpc_path(posix_base, "\0/abstract/philia"),
    "\0/abstract/philia"
  );

  // 2. Windows drive-letter paths (backslash & mixed forward-slash separators)
  let win_base = Path::new(r"C:\workspace\Project\App\BotApp");
  let win_mixed_base = Path::new("C:/workspace/Project/App/BotApp");
  assert_eq!(
    resolve_rpc_path(win_base, "Impl/NapCat"),
    r"C:\workspace\Project\Impl\NapCat\Philia"
  );
  assert_eq!(
    resolve_rpc_path(win_base, r"Impl\NapCat"),
    r"C:\workspace\Project\Impl\NapCat\Philia"
  );
  assert_eq!(
    resolve_rpc_path(win_mixed_base, "Impl/NapCat"),
    r"C:\workspace\Project\Impl\NapCat\Philia"
  );
  assert_eq!(
    resolve_rpc_path(win_mixed_base, "../../Impl/NapCat/Philia"),
    r"C:\workspace\Project\Impl\NapCat\Philia"
  );
  assert_eq!(
    resolve_rpc_path(win_base, r"..\..\Impl\NapCat\Philia"),
    r"C:\workspace\Project\Impl\NapCat\Philia"
  );
  assert_eq!(
    resolve_rpc_path(win_base, r"D:\other\Philia"),
    r"D:\other\Philia"
  );
  assert_eq!(
    resolve_rpc_path(
      win_base,
      "file:///C:/Users/My%20Bot/Project/Impl/NapCat/Philia"
    ),
    r"C:\Users\My Bot\Project\Impl\NapCat\Philia"
  );
  assert_eq!(
    resolve_rpc_path(win_base, r"file://C:\Philia\custom.sock"),
    r"C:\Philia\custom.sock"
  );
  assert_eq!(
    resolve_rpc_path(win_base, "file://localhost/C:/Philia/custom.sock"),
    r"C:\Philia\custom.sock"
  );
  assert_eq!(
    resolve_rpc_path(win_base, "unix:///C:/Philia/uds.sock"),
    r"unix://C:\Philia\uds.sock"
  );

  // 3. Windows UNC network share paths
  let unc_base = Path::new(r"\\fileserver\philia\Project\App\BotApp");
  assert_eq!(
    resolve_rpc_path(unc_base, "Impl/NapCat"),
    r"\\fileserver\philia\Project\Impl\NapCat\Philia"
  );
  assert_eq!(
    resolve_rpc_path(unc_base, r"..\..\Impl\NapCat\Philia"),
    r"\\fileserver\philia\Project\Impl\NapCat\Philia"
  );
  assert_eq!(
    resolve_rpc_path(win_base, "file:////fileserver/philia/Impl/NapCat/Philia"),
    r"\\fileserver\philia\Impl\NapCat\Philia"
  );

  // 4. Windows Named Pipes (`\\.\pipe\...` and `\\?\pipe\...`)
  assert!(is_windows_named_pipe(r"\\.\pipe\philia-napcat"));
  assert!(is_windows_named_pipe(
    r"\\?\pipe\C:\workspace\Project\Impl\NapCat\Philia"
  ));
  assert!(is_windows_named_pipe("//./PIPE/philia-napcat"));
  assert!(!is_windows_named_pipe(r"\\.\pipe\"));
  assert!(!is_windows_named_pipe("Impl/NapCat"));

  assert_eq!(
    resolve_rpc_path(posix_base, r"\\.\pipe\philia-napcat"),
    r"\\.\pipe\philia-napcat"
  );
  assert_eq!(
    resolve_rpc_path(win_base, "//./pipe/philia-napcat"),
    r"\\.\pipe\philia-napcat"
  );
  assert_eq!(
    resolve_rpc_path(
      win_base,
      r"\\?\pipe\C:\workspace\Project\Impl\NapCat\Philia"
    ),
    r"\\?\pipe\C:\workspace\Project\Impl\NapCat\Philia"
  );

  // 5. Lexical root clamping & relative parent preservation
  assert_eq!(
    normalize_lexical_path(Path::new(r"C:\a\b\..\..\..\x")),
    PathBuf::from(r"C:\x")
  );
  #[cfg(unix)]
  {
    assert_eq!(
      normalize_lexical_path(Path::new("/a/b/../../../../x")),
      PathBuf::from("/x")
    );
    assert_eq!(
      normalize_lexical_path(Path::new("a/b/../../../x")),
      PathBuf::from("../x")
    );
  }
  #[cfg(windows)]
  {
    assert!(Path::new(&resolve_rpc_path(win_base, "Impl/NapCat")).is_absolute());
    assert!(Path::new(&resolve_rpc_path(unc_base, "Impl/NapCat")).is_absolute());
    assert_eq!(
      normalize_lexical_path(Path::new(r"a\b\..\..\..\x")),
      PathBuf::from(r"..\x")
    );
  }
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

  let tmp = TempDirGuard::new("philia-tpl-ws-e2e");
  let app_cfg = AppProjectConfig::default_template(
    "TemplateE2E",
    PhiliaRpcType::WebSocket,
    PhiliaRpcRole::Client,
    &format!("ws://127.0.0.1:{port}"),
  )
  .unwrap();
  let app_project = Arc::new(Project::new(app_cfg, tmp.path()).unwrap());
  let manager = ProjectManager::new(
    Arc::clone(&app_project) as Arc<dyn ManagedProject>,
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
async fn test_live_e2e_tcp_socket_server_role_and_standalone_manager_rpc() {
  // 1. Reverse topology: App listens as TCP Socket Server, Impl connects as TCP Socket Client.
  let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
  let port = listener.local_addr().unwrap().port();
  drop(listener);
  let tcp_addr = format!("tcp://127.0.0.1:{port}");

  let mgr_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
  let mgr_port = mgr_listener.local_addr().unwrap().port();
  drop(mgr_listener);
  let mgr_tcp_addr = format!("tcp://127.0.0.1:{mgr_port}");

  let tmp = TempDirGuard::new("philia-tpl-tcp-srv");
  let mut app_cfg = AppProjectConfig::default_template(
    "TemplateServerRole",
    PhiliaRpcType::Socket,
    PhiliaRpcRole::Server,
    &tcp_addr,
  )
  .unwrap();
  let mut mgr_cfg = ManagerConfig::default();
  mgr_cfg.philia.path = Some(PhiliaRpcPath::Single(mgr_tcp_addr.clone()));
  app_cfg.manager = Some(mgr_cfg.clone());

  let app_project = Arc::new(Project::new(app_cfg, tmp.path()).unwrap());
  let manager =
    ProjectManager::new(Arc::clone(&app_project) as Arc<dyn ManagedProject>, mgr_cfg).unwrap();
  manager.start().await.unwrap();

  let (mgr_srv, stop_notify) = start_standalone_manager_rpc(&manager, tmp.path())
    .await
    .unwrap();

  let router = Arc::new(EventRouter::new());
  let tty_api = Arc::new(TtyApi::with_router(None, (*router).clone()));
  let recording_impl = Arc::new(RecordingApi::default());
  let _ = tty_api;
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

  let deadline = tokio::time::Instant::now() + Duration::from_secs(6);
  while app_project.host.connected_count().await == 0 {
    assert!(
      tokio::time::Instant::now() < deadline,
      "timed out waiting for inbound Impl attachment"
    );
    tokio::time::sleep(Duration::from_millis(20)).await;
  }

  let msg_deadline = tokio::time::Instant::now() + Duration::from_secs(6);
  loop {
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
    let _ =
      tokio::time::timeout(Duration::from_millis(120), recording_impl.notify.notified()).await;
    if let Some(reply) = recording_impl.take_last().await {
      assert_eq!(
        reply,
        ("user".into(), "u99".into(), "反向Server角色连通".into())
      );
      break;
    }
    assert!(
      tokio::time::Instant::now() < msg_deadline,
      "timed out waiting for inbound Server-role message echo"
    );
  }

  // 2. Connect to standalone Manager RPC over TCP (works on Windows, macOS, and Linux) and trigger graceful stop
  let mgr_client = SocketClient::new(HandleMap::new(), ConnectOptions::default());
  mgr_client.connect(&mgr_tcp_addr).await.unwrap();
  let notified_wait = tokio::spawn({
    let n = Arc::clone(&stop_notify);
    async move {
      tokio::time::timeout(Duration::from_secs(3), n.notified())
        .await
        .expect("stop_notify should fire on Manager stop RPC");
    }
  });
  tokio::task::yield_now().await;
  let _ = mgr_client.request_raw("stop", json!({})).await.unwrap();
  notified_wait.await.unwrap();

  mgr_client.close().await;
  mgr_srv.close().await;
  cleanup_standalone_manager_socket(&manager, tmp.path());
  impl_host.stop().await;
  manager.stop().await.unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn test_unix_domain_socket_shorthand_and_explicit_unix_uri_e2e() {
  let tmp = TempDirGuard::new_short_uds();
  let impl_dir = tmp.path().join("Project").join("Impl").join("Nap");
  let app_dir = tmp.path().join("Project").join("App").join("Bot");
  std::fs::create_dir_all(&impl_dir).unwrap();
  std::fs::create_dir_all(&app_dir).unwrap();

  let impl_sock_path = impl_dir.join("Philia");
  let router = Arc::new(EventRouter::new());
  let impl_api = Arc::new(RecordingApi::default());
  let impl_cfg = PhiliaRpcConfig {
    name: "Philia".to_string(),
    rpc_type: PhiliaRpcType::Socket,
    role: PhiliaRpcRole::Server,
    path: Some(PhiliaRpcPath::Single(
      impl_sock_path.to_string_lossy().into_owned(),
    )),
    opts: None,
    logger: None,
    http: None,
  };
  let impl_host = PhiliaRpcHost::new(
    impl_cfg,
    Arc::clone(&impl_api) as Arc<dyn PhiliaApi>,
    Arc::clone(&router),
  );
  impl_host.start().await.unwrap();

  // App connects via `unix://../../Impl/Nap/Philia` and custom philia.name
  let mut app_cfg = AppProjectConfig::default_template(
    "UnixBot",
    PhiliaRpcType::Socket,
    PhiliaRpcRole::Client,
    "unix://../../Impl/Nap/Philia",
  )
  .unwrap();
  app_cfg.philia.name = "CustomAppMetaName".to_string();

  let app_proj = Arc::new(Project::new(app_cfg, &app_dir).unwrap());
  let manager = ProjectManager::new(
    Arc::clone(&app_proj) as Arc<dyn ManagedProject>,
    ManagerConfig::default(),
  )
  .unwrap();
  manager.start().await.unwrap();

  let (mgr_srv, _stop_notify) = start_standalone_manager_rpc(&manager, &app_dir)
    .await
    .unwrap();
  #[cfg(not(target_os = "linux"))]
  {
    let mgr_sock = app_dir.join("Manager");
    assert!(
      mgr_sock.exists(),
      "Manager UDS file should exist while running"
    );
  }
  let mgr_cli = philia_project::ManagerClient::connect(&app_dir)
    .await
    .unwrap();
  assert_eq!(mgr_cli.list_sub_plugins().await.unwrap().len(), 5);
  mgr_cli.close().await;

  router
    .publish(&make_msg_event(
      "user",
      "u42",
      "UnixUser",
      None,
      None,
      "/echo UDS连通正常",
    ))
    .await;

  impl_api.wait_for_count(1).await;
  assert_eq!(
    impl_api.take_last().await,
    Some(("user".into(), "u42".into(), "UDS连通正常".into()))
  );

  mgr_srv.close().await;
  cleanup_standalone_manager_socket(&manager, &app_dir);
  assert!(
    !app_dir.join("Manager").exists(),
    "Manager UDS socket file should be cleaned up on close"
  );

  manager.stop().await.unwrap();
  impl_host.stop().await;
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

  // TS TUI writes `path: [Impl/NapCat]` (or `Impl\NapCat` on Windows) for `<root>/Project/App/<Name>`
  let tmp = TempDirGuard::new("philia-tpl-shorthand");
  let project_root = normalize_lexical_path(&tmp.path().join("Project"));
  let base = project_root.join("App").join("BotApp");
  let expected = project_root
    .join("Impl")
    .join("NapCat")
    .join("Philia")
    .to_string_lossy()
    .into_owned();
  assert_eq!(resolve_rpc_path(&base, "Impl/NapCat"), expected);
  assert_eq!(resolve_rpc_path(&base, r"Impl\NapCat"), expected);
}

#[tokio::test]
async fn test_ts_user_card_fallback_and_client_auto_reconnect_and_cli_commands() {
  // 1. Greeting & notice plugins read `card` embedded inside `event.user.extra["card"]` (TS Contact.GroupMember wire format)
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
    .insert("card".to_string(), json!("TS群名片"));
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

  let tmp_rec = TempDirGuard::new("philia-tpl-reconnect");
  let mut app_cfg = AppProjectConfig::default_template(
    "ReconnectApp",
    PhiliaRpcType::WebSocket,
    PhiliaRpcRole::Client,
    &format!("ws://127.0.0.1:{port}"),
  )
  .unwrap();
  app_cfg.philia.opts = Some(json!({
    "reconnect_delay_ms": 60,
    "timeout": { "send": 500, "wait": 2000, "idle": 5000 }
  }));

  let app_proj = Arc::new(Project::new(app_cfg, tmp_rec.path()).unwrap());
  app_proj.start().await.unwrap();
  assert_eq!(app_proj.host.connected_count().await, 1);

  impl_host1.stop().await;
  tokio::time::sleep(Duration::from_millis(50)).await;

  let (impl_host2, router2, api2) = start_impl_on_port(port);
  for attempt in 0..60 {
    match impl_host2.start().await {
      Ok(()) => break,
      Err(err) if attempt < 59 => {
        let _ = err;
        tokio::time::sleep(Duration::from_millis(50)).await;
      }
      Err(err) => panic!("failed to rebind RestartableImpl on port {port}: {err}"),
    }
  }

  let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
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
    tokio::time::sleep(Duration::from_millis(60)).await;
  }

  app_proj.stop().await.unwrap();
  impl_host2.stop().await;

  // 3. CLI binary `init`, `check`, `plugins`, `run --dry-run`, env vars, and SIGTERM shutdown
  let bin = env!("CARGO_BIN_EXE_philia-rs-app-template");
  let tmp = TempDirGuard::new("philia-tpl-cli");
  let nested_dir = tmp.path().join("nested").join("project");
  let cfg_file = nested_dir.join("config.yaml");

  // `init` creates nested parent directories automatically when `--config` points to a new path
  let init_out = tokio::process::Command::new(bin)
    .args(["--config"])
    .arg(&cfg_file)
    .args([
      "init",
      "--rpc-type",
      "http",
      "--role",
      "client",
      "--target",
      "http://127.0.0.1:2536",
      "--prefix",
      "!",
    ])
    .output()
    .await
    .unwrap();
  assert!(
    init_out.status.success(),
    "init failed: {}",
    String::from_utf8_lossy(&init_out.stderr)
  );
  assert!(cfg_file.is_file());

  // Re-running `init` without `--force` refuses to overwrite existing config
  let init_dup = tokio::process::Command::new(bin)
    .args(["--config"])
    .arg(&cfg_file)
    .arg("init")
    .output()
    .await
    .unwrap();
  assert!(!init_dup.status.success());

  // `check` via `PHILIA_CONFIG`, via `PHILIA_CONFIG_PATH`, and via directory `config.yaml` discovery
  let check_env = tokio::process::Command::new(bin)
    .env("PHILIA_CONFIG", &cfg_file)
    .arg("check")
    .output()
    .await
    .unwrap();
  assert!(
    check_env.status.success(),
    "check with PHILIA_CONFIG failed: {}",
    String::from_utf8_lossy(&check_env.stderr)
  );

  let check_host_env = tokio::process::Command::new(bin)
    .env_remove("PHILIA_CONFIG")
    .env("PHILIA_CONFIG_PATH", &cfg_file)
    .arg("check")
    .output()
    .await
    .unwrap();
  assert!(
    check_host_env.status.success(),
    "check with PHILIA_CONFIG_PATH failed: {}",
    String::from_utf8_lossy(&check_host_env.stderr)
  );

  let check_dir = tokio::process::Command::new(bin)
    .arg("check")
    .arg(&nested_dir)
    .output()
    .await
    .unwrap();
  assert!(
    check_dir.status.success(),
    "check on directory containing config.yaml failed: {}",
    String::from_utf8_lossy(&check_dir.stderr)
  );

  // `run --dry-run` against a live mock WebSocket Impl with empty `PHILIA_LOG=""` and `PHILIA_MANAGED=1`
  let dry_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
  let dry_port = dry_listener.local_addr().unwrap().port();
  drop(dry_listener);
  let (dry_impl, _dry_router, _dry_api) = start_impl_on_port(dry_port);
  dry_impl.start().await.unwrap();

  let ws_dir = tmp.path().join("ws-app");
  let ws_init = tokio::process::Command::new(bin)
    .arg("init")
    .arg(&ws_dir)
    .args([
      "--rpc-type",
      "websocket",
      "--role",
      "client",
      "--target",
      &format!("ws://127.0.0.1:{dry_port}"),
      "--force",
    ])
    .output()
    .await
    .unwrap();
  assert!(ws_init.status.success());

  let dry_out = tokio::time::timeout(
    Duration::from_secs(20),
    tokio::process::Command::new(bin)
      .env("PHILIA_CONFIG", ws_dir.join("config.yml"))
      .env("PHILIA_LOG", "   ")
      .env("PHILIA_MANAGED", "1")
      .args(["run", "--dry-run"])
      .output(),
  )
  .await
  .expect("run --dry-run timed out")
  .unwrap();
  assert!(
    dry_out.status.success(),
    "run --dry-run failed: {}",
    String::from_utf8_lossy(&dry_out.stderr)
  );

  // On Unix, verify graceful `SIGTERM` handling exits cleanly with code 0
  #[cfg(unix)]
  {
    let mut child = tokio::process::Command::new(bin)
      .env("PHILIA_MANAGED", "1")
      .arg("run")
      .arg(&ws_dir)
      .stdout(std::process::Stdio::piped())
      .stderr(std::process::Stdio::piped())
      .kill_on_drop(true)
      .spawn()
      .unwrap();

    tokio::time::sleep(Duration::from_millis(250)).await;
    assert!(
      child.try_wait().unwrap().is_none(),
      "child process exited prematurely before SIGTERM"
    );

    let pid = child.id().expect("child pid");
    let kill_status = tokio::process::Command::new("kill")
      .args(["-TERM", &pid.to_string()])
      .status()
      .await
      .unwrap();
    assert!(kill_status.success());

    let exit_status = tokio::time::timeout(Duration::from_secs(4), child.wait())
      .await
      .expect("timed out waiting for graceful SIGTERM shutdown")
      .unwrap();
    assert!(
      exit_status.success(),
      "expected exit code 0 on graceful SIGTERM shutdown, got {exit_status}"
    );
  }

  dry_impl.stop().await;

  let plugins_out = tokio::process::Command::new(bin)
    .arg("plugins")
    .output()
    .await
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
}

#[tokio::test]
async fn command_plugin_kv_and_permission_via_test_host() {
  use philia_plugin::testing::TestHost;
  use philia_protocol::{GroupMemberInfo, MemberRole};

  let host =
    TestHost::new().with_plugin_def(philia_rs_app_template::app::command::command_plugin());

  // Persistent KV counter
  host
    .send_message("group", "u1", Some("g1"), "/count ")
    .await;
  host
    .send_message("group", "u1", Some("g1"), "/count ")
    .await;
  let sent = host.sent_messages();
  assert_eq!(sent.len(), 2);
  let last_text = format!("{:?}", sent[1].message);
  assert!(
    last_text.contains("计数: 2"),
    "expected incremented counter in reply, got: {last_text}"
  );

  // Admin-only command denied for regular member, allowed for admin
  let member = GroupMemberInfo {
    id: "u1".to_string(),
    name: "Member".to_string(),
    card: String::new(),
    role: Some(MemberRole::Member),
    avatar: None,
    title: None,
    remark: None,
    block: None,
    mute_time: None,
    extra: Default::default(),
  };
  let admin = GroupMemberInfo {
    id: "u2".to_string(),
    name: "Admin".to_string(),
    card: String::new(),
    role: Some(MemberRole::Admin),
    avatar: None,
    title: None,
    remark: None,
    block: None,
    mute_time: None,
    extra: Default::default(),
  };
  host
    .send_group_message_with_member("u1", "g1", member, "/admin-ping ")
    .await;
  assert_eq!(host.sent_messages().len(), 2);

  host
    .send_group_message_with_member("u2", "g1", admin, "/admin-ping ")
    .await;
  assert_eq!(host.sent_messages().len(), 3);
}
