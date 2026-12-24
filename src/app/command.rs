use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use philia_plugin::{PluginBuilder, PluginDef};
use philia_protocol::MessageSegment;
use regex::Regex;

static ROLL_NONCE: AtomicU64 = AtomicU64::new(1);

fn roll_dice(sides: u32) -> u32 {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map(|d| d.as_nanos() as u64)
    .unwrap_or(0);
  let seq = ROLL_NONCE.fetch_add(1, Ordering::Relaxed);
  // SplitMix64 mixing step for lightweight, dependency-free dice rolls.
  let mut z = nanos.wrapping_add(seq.wrapping_mul(0x9E37_79B9_7F4A_7C15));
  z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
  z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
  z ^= z >> 31;
  ((z % u64::from(sides)) as u32) + 1
}

/// Command example plugin demonstrating exact, multi-alias, regex, and group-scoped commands.
pub fn command_plugin() -> PluginDef {
  let roll_re = Regex::new(r"(?i)^roll(?:\s+(\d+))?$").expect("valid roll regex");
  let group_info_re = Regex::new(r"^群信息$").expect("valid group info regex");

  PluginBuilder::new(
    "命令示例",
    "演示 /echo、/ping、/status、/roll 与群聊限定命令 /群信息。",
  )
  .command_exact("echo", None, |ctx, args| async move {
    let reply = if args.is_empty() {
      "用法: /echo <内容>".to_string()
    } else {
      args
    };
    ctx.reply(vec![MessageSegment::text(reply)]).await?;
    Ok(())
  })
  .command_multi(
    vec!["ping".to_string(), "status".to_string()],
    None,
    |ctx, cmd, args| async move {
      let reply = if args.is_empty() {
        format!("pong ({cmd})")
      } else {
        format!("pong ({cmd}): {args}")
      };
      ctx.reply(vec![MessageSegment::text(reply)]).await?;
      Ok(())
    },
  )
  .command_regex(roll_re, None, |ctx, caps| async move {
    let parsed = caps
      .get(1)
      .and_then(|v| v.as_deref())
      .and_then(|s| s.parse::<u32>().ok())
      .unwrap_or(6);
    let sides = parsed.clamp(2, 1000);
    let value = roll_dice(sides);
    ctx
      .reply(vec![MessageSegment::text(format!(
        "掷出了 {value} (1-{sides})"
      ))])
      .await?;
    Ok(())
  })
  .command_regex(group_info_re, Some("group"), |ctx, _caps| async move {
    if let Some(ref group) = ctx.event.group {
      ctx
        .reply(vec![MessageSegment::text(format!(
          "当前群聊: {} ({})",
          group.name, group.id
        ))])
        .await?;
    }
    Ok(())
  })
  .build()
}
