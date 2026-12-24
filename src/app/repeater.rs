use std::sync::Arc;
use std::time::Duration;

use philia_plugin::{HookCancelHandle, PluginBuilder, PluginDef, extract_text_message};
use philia_protocol::{MessageSegment, PhiliaEvent};
use regex::Regex;
use tokio::sync::Mutex;
use tracing::info;

fn extract_event_text(event: &PhiliaEvent) -> String {
  if event.message.is_some() {
    extract_text_message(event)
  } else {
    event.summary.clone().unwrap_or_default()
  }
}

/// Repeater example plugin demonstrating one-shot `hook_wait` and continuous `hook_set`.
pub fn repeater_plugin() -> PluginDef {
  let repeat_re = Regex::new(r"^复读(?:\s+([\s\S]*))?$").expect("valid repeat regex");
  let mode_re = Regex::new(r"^复读模式$").expect("valid repeat mode regex");

  PluginBuilder::new(
    "复读机",
    "发送 /复读 [内容] 单次复读，或发送 /复读模式 进入持续复读。",
  )
  .command_regex(repeat_re, None, |ctx, caps| async move {
    let inline = caps
      .get(1)
      .and_then(|v| v.as_deref())
      .map(str::trim)
      .unwrap_or("");

    if !inline.is_empty() {
      info!(user_id = %ctx.event.user.id, text = %inline, "复读");
      ctx.reply(vec![MessageSegment::text(inline)]).await?;
      return Ok(());
    }

    ctx
      .reply(vec![MessageSegment::text(
        "请发送要复读的内容，发送“取消”可结束。",
      )])
      .await?;

    match ctx.hook_wait(None, Some(Duration::from_secs(60))).await {
      Ok(next_ctx) => {
        let text = extract_event_text(&next_ctx.event);
        let trimmed = text.trim();
        if trimmed == "取消" {
          next_ctx
            .reply(vec![MessageSegment::text("已取消复读。")])
            .await?;
        } else if !trimmed.is_empty() {
          info!(user_id = %next_ctx.event.user.id, text = %trimmed, "复读");
          next_ctx.reply(vec![MessageSegment::text(trimmed)]).await?;
        }
      }
      Err(_) => {
        ctx
          .reply(vec![MessageSegment::text("等待复读内容超时，已自动结束。")])
          .await?;
      }
    }
    Ok(())
  })
  .command_regex(mode_re, None, |ctx, _caps| async move {
    ctx
      .reply(vec![MessageSegment::text(
        "已进入复读模式，发送“退出”或“取消”结束。",
      )])
      .await?;

    let slot: Arc<Mutex<Option<HookCancelHandle>>> = Arc::new(Mutex::new(None));
    let slot_ref = Arc::clone(&slot);
    let handle = ctx
      .hook_set(
        Arc::new(move |next_ctx| {
          let slot_ref = Arc::clone(&slot_ref);
          Box::pin(async move {
            let text = extract_event_text(&next_ctx.event);
            let trimmed = text.trim();
            if trimmed == "退出" || trimmed == "取消" {
              if let Some(cancel_handle) = slot_ref.lock().await.take() {
                cancel_handle.cancel().await;
              }
              next_ctx
                .reply(vec![MessageSegment::text("已退出复读模式。")])
                .await?;
              return Ok(true);
            }
            if !trimmed.is_empty() {
              info!(user_id = %next_ctx.event.user.id, text = %trimmed, "复读模式");
              next_ctx.reply(vec![MessageSegment::text(trimmed)]).await?;
            }
            Ok(true)
          })
        }),
        None,
      )
      .await;
    *slot.lock().await = Some(handle);
    Ok(())
  })
  .build()
}
