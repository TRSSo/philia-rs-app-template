use std::time::Duration;

use philia_plugin::{PluginBuilder, PluginDef};
use philia_protocol::MessageSegment;
use tracing::info;

/// Notice, request, periodic schedule, and lifecycle callback example plugin.
pub fn event_notice_plugin() -> PluginDef {
  PluginBuilder::new(
    "事件与生命周期",
    "演示群成员加入、戳一戳、加好友/加群请求、定时任务与启停/连接回调。",
  )
  .on_event("notice", Some("group_member_add"), |ctx| async move {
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
    info!(group_id = %group_id, user_id = %ctx.event.user.id, "新成员加入");
    let display_name = ctx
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
          .and_then(serde_json::Value::as_str)
          .map(str::trim)
          .filter(|c| !c.is_empty())
      })
      .unwrap_or(ctx.event.user.name.as_str());
    ctx
      .reply(vec![MessageSegment::text(format!(
        "欢迎 {display_name} 加入 {group_name}！"
      ))])
      .await?;
    Ok(())
  })
  .on_event("notice", Some("group_poke"), |ctx| async move {
    let target_id = ctx.event.target.as_ref().map(|t| t.id.as_str());
    info!(
      user_id = %ctx.event.user.id,
      target_id = ?target_id,
      "群戳一戳"
    );
    if target_id == Some(ctx.self_info.id.as_str()) {
      ctx.reply(vec![MessageSegment::text("别戳我啦！")]).await?;
    }
    Ok(())
  })
  .on_event("notice", Some("user_poke"), |ctx| async move {
    info!(user_id = %ctx.event.user.id, "私聊戳一戳");
    if ctx.event.is_self_target == Some(true) {
      ctx
        .reply(vec![MessageSegment::text("收到你的戳一戳！")])
        .await?;
    }
    Ok(())
  })
  .on_event("request", Some("user_add"), |ctx| async move {
    info!(
      user_id = %ctx.event.user.id,
      reason = %ctx.event.reason.as_deref().unwrap_or(""),
      "收到好友请求"
    );
    // 按需取消注释以自动审批好友请求：
    // ctx.approve_request(true, None, false).await?;
    Ok(())
  })
  .on_event("request", Some("group_add"), |ctx| async move {
    let group_id = ctx
      .event
      .group
      .as_ref()
      .map(|g| g.id.as_str())
      .unwrap_or("");
    info!(
      group_id = %group_id,
      user_id = %ctx.event.user.id,
      reason = %ctx.event.reason.as_deref().unwrap_or(""),
      "收到加群请求"
    );
    // 按需取消注释以自动审批加群请求：
    // ctx.approve_request(true, None, false).await?;
    Ok(())
  })
  .schedule_interval(Duration::from_secs(3600), |global_ctx| async move {
    let count = global_ctx.client_ids().await.len();
    info!(connected_clients = count, "定时任务触发");
    Ok(())
  })
  .on_start(|_ctx| async move {
    info!("插件已启动");
    Ok(())
  })
  .on_stop(|_ctx| async move {
    info!("插件正在关闭");
    Ok(())
  })
  .on_connect(|base| async move {
    info!(
      bot_id = %base.self_info.id,
      bot_name = %base.self_info.name,
      "机器人已连接"
    );
    Ok(())
  })
  .on_close(|base| async move {
    info!(
      bot_id = %base.self_info.id,
      bot_name = %base.self_info.name,
      "机器人已断开"
    );
    Ok(())
  })
  .build()
}
