use std::sync::Arc;

use philia_project::{
  ConfigSchemaProvider, JSON_SCHEMA_DRAFT_2020_12, ManagedProject, PhiliaRpcRole, PhiliaRpcType,
  sync_schema_into_philia_yml,
};
use philia_rs_app_template::{AppProjectConfig, Project};

#[tokio::test]
async fn config_schema_provider_exports_draft_2020_12_and_project_toggles_sub_plugins() {
  let schema = AppProjectConfig::config_schema("Template");
  assert_eq!(schema["$schema"], JSON_SCHEMA_DRAFT_2020_12);
  assert_eq!(schema["type"], "object");
  assert!(schema["properties"]["command"].is_object());
  assert!(schema["properties"]["philia"].is_object());

  let tmp = std::env::temp_dir().join(format!("philia-rs-tpl-test-{}", philia_util::new_ulid()));
  std::fs::create_dir_all(&tmp).unwrap();
  let yml_path = tmp.join("philia.yml");
  std::fs::write(
    &yml_path,
    "name: philia-rs-app-template\nruntime: rust\ntype: app\nrole: app\n",
  )
  .unwrap();
  sync_schema_into_philia_yml(&yml_path, &schema).unwrap();
  let synced_raw = std::fs::read_to_string(&yml_path).unwrap();
  assert!(synced_raw.contains("https://json-schema.org/draft/2020-12/schema"));

  // CLI `export-schema --sync` and `export-schema --manifest --check` preserve line-1 schema header
  let bin = env!("CARGO_BIN_EXE_philia-rs-app-template");
  let sync_out = tokio::process::Command::new(bin)
    .args(["export-schema", "--sync", "--manifest-path"])
    .arg(&yml_path)
    .output()
    .await
    .unwrap();
  assert!(
    sync_out.status.success(),
    "export-schema --sync failed: {}",
    String::from_utf8_lossy(&sync_out.stderr)
  );
  let with_header = std::fs::read_to_string(&yml_path).unwrap();
  assert!(
    with_header.starts_with(
      "# yaml-language-server: $schema=https://p.trss.me/schema/philia-manifest.schema.json\n"
    ),
    "expected yaml-language-server header on line 1"
  );

  let check_out = tokio::process::Command::new(bin)
    .args(["export-schema", "--manifest", "--check", "--manifest-path"])
    .arg(&yml_path)
    .output()
    .await
    .unwrap();
  assert!(
    check_out.status.success(),
    "export-schema --manifest --check failed: {}",
    String::from_utf8_lossy(&check_out.stderr)
  );

  let cfg = AppProjectConfig::default_template(
    "Template",
    PhiliaRpcType::Socket,
    PhiliaRpcRole::Server,
    "Philia",
  )
  .unwrap();
  let proj = Arc::new(Project::new(cfg, &tmp).unwrap());
  let initial = proj.list_sub_plugins().await;
  assert_eq!(initial.len(), 5);
  assert!(initial.iter().all(|p| p.enabled));

  let target_name = initial[1].name.clone();
  let toggled = proj
    .set_sub_plugin_enabled(&target_name, false)
    .await
    .unwrap();
  let rep = toggled.iter().find(|p| p.name == target_name).unwrap();
  assert!(!rep.enabled);

  let restored = proj.set_sub_plugin_enabled(&rep.id, true).await.unwrap();
  assert!(
    restored
      .iter()
      .find(|p| p.name == target_name)
      .unwrap()
      .enabled
  );

  let metrics = proj.data_plane_metrics();
  assert!(metrics.is_some());

  let _ = std::fs::remove_dir_all(&tmp);
}
