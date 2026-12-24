use philia_plugin::{Plugin, PluginBuilder};
use philia_protocol::MessageSegment;
use regex::Regex;
use tracing::info;

/// Struct-based plugin implementing [`philia_plugin::Plugin`] (Rust counterpart to class plugins).
#[derive(Debug, Default, Clone, Copy)]
pub struct GreetingPlugin;

impl Plugin for GreetingPlugin {
  fn name(&self) -> &str {
    "群问候"
  }

  fn desc(&self) -> &str {
    "在群聊中发送 /你好 [昵称] 获得问候。"
  }

  fn configure(&self, builder: PluginBuilder) -> PluginBuilder {
    let greet_re = Regex::new(r"^你好(?:\s+(.*))?$").expect("valid greeting regex");
    builder.command_regex(greet_re, Some("group"), |ctx, caps| async move {
      let arg_target = caps
        .get(1)
        .and_then(|v| v.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty());

      let default_name = ctx
        .event
        .member
        .as_ref()
        .map(|m| m.card.trim())
        .filter(|c| !c.is_empty())
        .unwrap_or(ctx.event.user.name.as_str());

      let target = arg_target.unwrap_or(default_name);
      let group_name = ctx
        .event
        .group
        .as_ref()
        .map(|g| g.name.as_str())
        .unwrap_or("本群");
      let group_id = ctx
        .event
        .group
        .as_ref()
        .map(|g| g.id.as_str())
        .unwrap_or("");

      info!(group_id = %group_id, user_id = %ctx.event.user.id, target = %target, "问候");
      ctx
        .reply(vec![MessageSegment::text(format!(
          "你好，{target}！欢迎在 {group_name} 交流。"
        ))])
        .await?;
      Ok(())
    })
  }
}
