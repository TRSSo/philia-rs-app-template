use std::time::Instant;

use philia_plugin::{PluginBuilder, PluginDef, extract_text_message};
use philia_protocol::MessageSegment;
use tracing::{debug, info};

/// High-priority message middleware demonstrating empty-message filtering, short-circuiting, and timing.
pub fn middleware_plugin() -> PluginDef {
  PluginBuilder::new(
    "消息中间件",
    "记录消息处理耗时，并拦截空消息或 /blocked 命令。",
  )
  .priority(-100)
  .middleware("message", None, |ctx, next| async move {
    let has_segments = ctx
      .event
      .message
      .as_ref()
      .is_some_and(|segments| !segments.is_empty());
    if !has_segments {
      return Ok(false);
    }

    let text = extract_text_message(&ctx.event);
    if text.trim() == "/blocked" {
      info!(user_id = %ctx.event.user.id, "已拦截受限命令");
      ctx
        .reply(vec![MessageSegment::text("该命令已被中间件拦截。")])
        .await?;
      return Ok(true);
    }

    let started = Instant::now();
    let handled = next().await?;
    debug!(
      event_id = %ctx.event.id,
      handled,
      elapsed_ms = started.elapsed().as_millis() as u64,
      "message pipeline completed"
    );
    Ok(handled)
  })
  .build()
}
