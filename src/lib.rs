pub mod app;

pub use app::{
  AppProjectConfig, Project, cleanup_standalone_manager_socket, is_windows_named_pipe,
  normalize_lexical_path, register_plugins, resolve_manager_listen_target, resolve_rpc_path,
  resolve_rpc_path_with_name, start_standalone_manager_rpc,
};
