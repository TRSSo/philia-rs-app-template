# philia-rs-app-template

菲莉娅（[Philia](https://github.com/TRSSo/Philia)）通用聊天应用接口标准的官方 Rust 应用端插件模板，基于 [`TRSSo/philia-rs`](https://github.com/TRSSo/philia-rs)（Rust Edition 2024），与 TypeScript 版模板 [`TRSSo/Philia-App-Template`](https://github.com/TRSSo/Philia-App-Template) 保持 `config.yml` 配置格式与插件功能语义一一对应。

本项目同时支持**作为独立可执行程序运行**（连接任意 TypeScript 或 Rust 实现端）以及**作为 Rust 库（Library Crate）嵌入**自有宿主工程。

详细协议规范与开发指南请参阅 [Philia 官方文档](https://github.com/TRSSo/PhiliaDocs)。

## 环境要求

- [Rust](https://www.rust-lang.org/tools/install) 工具链（支持 Edition 2024，推荐最新 `stable`）
- [Git](https://git-scm.com/downloads)

## 快速开始

### 方式一：下载预编译二进制（GitHub Releases）

前往本仓库 Releases 页面下载对应平台的可执行文件：

- `philia-rs-app-template-windows-x64.exe`
- `philia-rs-app-template-macos-arm64`
- `philia-rs-app-template-linux-x64`
- `philia-rs-app-template-linux-arm64`

### 方式二：从源码编译运行

```sh
git clone https://github.com/TRSSo/philia-rs-app-template
cd philia-rs-app-template
cargo build -r
```

生成默认配置并启动：

```sh
# 1. 在 Project/App/Template 下生成默认 config.yml（带自动生成的 ULID）
cargo run -r -- init Project/App/Template --rpc-type websocket --role client --target ws://127.0.0.1:9400

# 2. 校验配置文件合法性
cargo run -r -- check Project/App/Template/config.yml

# 3. 启动应用端项目（按 Ctrl+C 优雅停止）
cargo run -r -- run Project/App/Template
```

## 目录结构

```text
philia-rs-app-template
├── .github/workflows/
│   └── build.yml              # 4 平台矩阵构建、Clippy/测试门禁、产物附件与标签 Release 发布
├── src/
│   ├── lib.rs                 # 库导出入口（导出 AppProjectConfig、Project、register_plugins 等）
│   ├── main.rs                # 独立命令行入口（run / check / init / plugins）
│   ├── app.rs                 # 应用端项目配置与双向 RPC 运行时（支持 Socket / WebSocket 的 Client 与 Server 角色）
│   └── app/                   # 内置示例插件模块（与 TypeScript 模板一一对应）
│       ├── repeater.rs        # 复读机：演示单次 hook_wait 与持续 hook_set 会话钩子
│       ├── command.rs         # 命令示例：精确命令、多别名命令、正则命令与群聊场景限定命令
│       ├── greeting.rs        # 结构体插件示例：实现 philia_plugin::Plugin trait（对应 TS 类插件）
│       ├── middleware.rs      # 中间件示例：高优先级空消息过滤、耗时统计与短路拦截
│       └── event_notice.rs    # 事件与生命周期：群通知、请求事件、周期定时任务与启停/连接回调
├── tests/
│   └── template_tests.rs      # 单元测试与 WebSocket / TCP Socket 双向 RPC 端到端集成测试
├── Cargo.toml
└── rustfmt.toml               # Rust 格式化规范（tab_spaces = 2）
```

## 命令行（CLI）参考

| 命令 | 说明 |
| --- | --- |
| `philia-rs-app-template run [dir] [--dry-run]` | 从指定目录（含 `config.yml`）或配置文件启动应用端；传入 `--dry-run` 时执行启动自检后立即优雅停止 |
| `philia-rs-app-template check [config.yml]` | 校验 `config.yml` 字段与通信地址格式合法性 |
| `philia-rs-app-template init [dir] [选项]` | 在目标目录生成带新 ULID 的 `config.yml`（支持 `--name`、`--rpc-type`、`--role`、`--target`、`--force`） |
| `philia-rs-app-template plugins` | 按优先级顺序列出当前已注册的所有内置插件 |

## 项目配置（`config.yml`）

配置文件与 `TRSSo/Philia` 及 `TRSSo/philia-rs` 完全通用，可跨语言直连任意实现端（OneBotv11、Milky 1.3、ICQQ、TTY）：

```yaml
id: 01JSRP00000000000000000001
name: Template
command:
  prefix: "/"
  split: " "
philia:
  name: TemplateApp
  type: Socket # 可选 Socket | WebSocket | Http（Http 仅支持单向 Client 调用）
  role: Client # 可选 Client | Server（与所连实现端角色互补）
  path:
    - ../../Impl/NapCat/Philia # Windows 平台跨进程请使用 tcp://127.0.0.1:<端口> 或 WebSocket
```

## 内置示例插件一览

| 模块 | 插件名称 | 优先级 | 触发方式 / 事件 | 功能说明 |
| --- | --- | --- | --- | --- |
| `src/app/middleware.rs` | `消息中间件` | `-100` | `message` 中间件 | 过滤空消息段、短路拦截 `/blocked`，并统计下游处理耗时 |
| `src/app/repeater.rs` | `复读机` | `0` | `/复读 [内容]`、`/复读模式` | 无参数时通过 `ctx.hook_wait()` 等待下一条消息（60 秒超时，支持发送“取消”中止）；`/复读模式` 通过 `ctx.hook_set()` 持续复读直至发送“退出”或“取消” |
| `src/app/command.rs` | `命令示例` | `0` | `/echo <内容>`、`/ping `、`/status `、`/roll [面数]`、`/群信息` | 演示 `command_exact`、`command_multi`、`command_regex` 与 `Some("group")` 场景限定 |
| `src/app/greeting.rs` | `群问候` | `0` | 群聊 `/你好 [昵称]` | 演示实现 `philia_plugin::Plugin` 特征的结构体插件写法 |
| `src/app/event_notice.rs` | `事件与生命周期` | `0` | `group_member_add`、`group_poke`、`user_poke`、`user_add`、`group_add`、`schedule_interval` | 演示入群欢迎、戳一戳回应、好友/加群请求监听、周期任务与 `on_start`/`on_stop`/`on_connect`/`on_close` 回调 |

## 插件编写速览

### 1. 函数式构建器（`PluginBuilder`）

```rust
use philia_plugin::{PluginBuilder, PluginDef};
use philia_protocol::MessageSegment;
use regex::Regex;

pub fn hello_plugin() -> PluginDef {
  let re = Regex::new(r"(?i)^hello(?:\s+(.*))?$").expect("valid regex");
  PluginBuilder::new("示例插件", "插件功能描述")
    .command_regex(re, None, |ctx, caps| async move {
      let target = caps
        .get(1)
        .and_then(|m| m.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(ctx.event.user.name.as_str());
      ctx
        .reply(vec![MessageSegment::text(format!("Hello, {target}!"))])
        .await?;
      Ok(())
    })
    .build()
}
```

### 2. 结构体特征（`impl Plugin`）

```rust
use philia_plugin::{Plugin, PluginBuilder};
use philia_protocol::MessageSegment;
use regex::Regex;

pub struct HiPlugin;

impl Plugin for HiPlugin {
  fn name(&self) -> &str {
    "结构体插件示例"
  }

  fn desc(&self) -> &str {
    "仅在群聊响应 /hi"
  }

  fn configure(&self, builder: PluginBuilder) -> PluginBuilder {
    let re = Regex::new(r"^hi$").expect("valid regex");
    builder.command_regex(re, Some("group"), |ctx, _caps| async move {
      ctx.reply(vec![MessageSegment::text("Hi!")]).await?;
      Ok(())
    })
  }
}
```

### 3. 作为库嵌入自定义工程

```rust
use philia_rs_app_template::{AppProjectConfig, Project, register_plugins};

let config = AppProjectConfig::load_from_file("config.yml".as_ref())?;
let project = Project::with_custom_plugins(config, ".", |manager| {
  register_plugins(manager);
  // manager.register(my_extra_plugin());
})?;
```

## 开发与校验命令

```sh
cargo fmt --all --check
cargo clippy -r --all-targets -- -D warnings
cargo test -r
cargo build -r
```

## 开源许可

本项目基于 [LGPL-3.0](./LICENSE) 许可证开源。
