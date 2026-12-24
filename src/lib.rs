pub mod app;

pub use app::{
  AppProjectConfig, Project, normalize_lexical_path, register_plugins, resolve_rpc_path,
  resolve_rpc_path_with_name, start_standalone_manager_rpc,
};
