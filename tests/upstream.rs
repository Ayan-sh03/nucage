use nucage::ToolRegistry;
use serde_json::json;
use std::fs;

#[test]
fn loads_and_calls_a_real_stdio_upstream() {
    let binary = env!("CARGO_BIN_EXE_nucage");
    let dir = std::env::temp_dir().join(format!("nucage-upstream-test-{}", std::process::id()));
    fs::create_dir_all(&dir).unwrap();
    let config_path = dir.join("upstreams.json");
    let config = json!({
        "servers": {
            "mock": {
                "type": "stdio",
                "command": [binary, "mcp", "--mode", "direct"]
            }
        }
    });
    fs::write(&config_path, serde_json::to_string(&config).unwrap()).unwrap();

    let (registry, catalog) =
        ToolRegistry::load_with_upstreams(Some(&config_path)).expect("connect upstream");

    assert_eq!(catalog.tools.len(), 10);
    let tool = catalog
        .tools
        .iter()
        .find(|tool| tool.command == "mock list-prs")
        .expect("list-prs mapped");
    assert_eq!(tool.op, "mock_list_prs");

    let args = json!({ "repo": "acme/api", "state": "open" })
        .as_object()
        .cloned()
        .unwrap();
    let value = registry.call(&tool.op, &args).expect("upstream call");
    assert!(value.as_array().unwrap().len() > 0);

    fs::remove_dir_all(&dir).ok();
}
