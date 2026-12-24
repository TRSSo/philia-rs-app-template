use philia_plugin::{Plugin, PluginBuilder};
use philia_protocol::MessageSegment;
use regex::Regex;
use serde_json::Value;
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

      // Check both Rust `event.member.card` and TypeScript `event.user.card` (`Contact.GroupMember`).
      let member_card = ctx
        .event
        .member
        .as_ref()
        .map(|m| m.card.trim())
        .filter(|c| !c.is_empty())
        .or_else(|| {
          ctx
            .event
            .user
            .extra
            .get("card")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|c| !c.is_empty())
        });
      let default_name = member_card.unwrap_or(ctx.event.user.name.as_str());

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
