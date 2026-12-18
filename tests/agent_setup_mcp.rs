use std::fs;

use holy_render::agent_setup::{inspect_targets, run_batch_setup, EnvRoots, MCP_SERVER_NAME};
use holy_render::mcp::handle_mcp_request;
use serde_json::json;

#[test]
fn agent_setup_install_and_clean_uninstall_preserves_existing_mcp_servers_and_comments() {
    let tmp = tempfile::tempdir().unwrap();
    let roots = EnvRoots {
        home_dir: tmp.path().join("home"),
        appdata_dir: tmp.path().join("appdata"),
    };
    let fake_exe = tmp.path().join("holy-render.exe");
    fs::write(&fake_exe, b"exe").unwrap();

    // Seed pre-existing configs with unrelated MCP servers & TOML comments!
    let ag_cfg = roots
        .home_dir
        .join(".gemini")
        .join("antigravity")
        .join("mcp_config.json");
    fs::create_dir_all(ag_cfg.parent().unwrap()).unwrap();
    let ag_original_content = serde_json::to_string_pretty(&json!({
        "mcpServers": {
            "existing-postgres": {
                "command": "npx",
                "args": ["-y", "@modelcontextprotocol/server-postgres"]
            }
        },
        "unrelatedFlag": true
    }))
    .unwrap();
    fs::write(&ag_cfg, &ag_original_content).unwrap();

    let vscode_cfg = roots.appdata_dir.join("Code").join("User").join("mcp.json");
    fs::create_dir_all(vscode_cfg.parent().unwrap()).unwrap();
    fs::write(
        &vscode_cfg,
        serde_json::to_string_pretty(&json!({
            "servers": {
                "existing-github": {
                    "type": "stdio",
                    "command": "github-mcp",
                    "args": []
                }
            }
        }))
        .unwrap(),
    )
    .unwrap();

    let codex_cfg = roots.home_dir.join(".codex").join("config.toml");
    fs::create_dir_all(codex_cfg.parent().unwrap()).unwrap();
    fs::write(
        &codex_cfg,
        "# Keep my personal comment\nmodel = \"o3\"\n\n[mcp_servers.my_other_tool]\ncommand = \"other\"\nargs = [\"--serve\"]\n",
    )
    .unwrap();

    // 1. Auto-detect should find the 3 seeded IDEs
    let before = inspect_targets(&roots);
    assert!(
        before
            .iter()
            .find(|t| t.id == "antigravity")
            .unwrap()
            .detected
    );
    assert!(before.iter().find(|t| t.id == "vscode").unwrap().detected);
    assert!(before.iter().find(|t| t.id == "codex").unwrap().detected);
    assert!(!before.iter().find(|t| t.id == "cursor").unwrap().detected);

    // 2. Install into ALL 10 targets
    let outcomes = run_batch_setup(&roots, &fake_exe, "all", None, false).unwrap();
    assert_eq!(outcomes.len(), 10);
    assert!(outcomes.iter().all(|o| o.ok));

    // Verify Antigravity JSON: holy-render added, existing-postgres & unrelatedFlag preserved, backup created
    let ag_after: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&ag_cfg).unwrap()).unwrap();
    assert_eq!(ag_after["unrelatedFlag"], true);
    assert!(ag_after["mcpServers"]["existing-postgres"].is_object());
    assert_eq!(
        ag_after["mcpServers"][MCP_SERVER_NAME]["command"],
        fake_exe.to_string_lossy().as_ref()
    );
    assert_eq!(
        ag_after["mcpServers"][MCP_SERVER_NAME]["args"],
        json!(["mcp"])
    );
    assert!(
        std::path::PathBuf::from(format!("{}.holy-render.bak", ag_cfg.display())).is_file(),
        "backup file must be created before editing existing config"
    );

    // Verify VS Code uses top-level `"servers"` with `"type": "stdio"`
    let vs_after: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&vscode_cfg).unwrap()).unwrap();
    assert!(vs_after["servers"]["existing-github"].is_object());
    assert_eq!(vs_after["servers"][MCP_SERVER_NAME]["type"], "stdio");
    assert_eq!(
        vs_after["servers"][MCP_SERVER_NAME]["command"],
        fake_exe.to_string_lossy().as_ref()
    );

    // Verify Codex TOML preserved comment, model, and my_other_tool while adding holy-render
    let codex_text = fs::read_to_string(&codex_cfg).unwrap();
    assert!(codex_text.contains("# Keep my personal comment"));
    assert!(codex_text.contains("my_other_tool"));
    assert!(codex_text.contains("holy-render"));

    // Verify Skills were written
    let ag_skill = roots
        .home_dir
        .join(".gemini")
        .join("antigravity")
        .join("skills")
        .join("holy-render")
        .join("SKILL.md");
    assert!(ag_skill.is_file());

    // Inspect reports ALL 10 installed
    let mid = inspect_targets(&roots);
    assert!(mid.iter().all(|t| t.mcp_installed));

    // 3. Clean UNINSTALL from ALL 10 targets
    let rm_outcomes = run_batch_setup(&roots, &fake_exe, "all", None, true).unwrap();
    assert_eq!(rm_outcomes.len(), 10);

    let after = inspect_targets(&roots);
    assert!(
        after.iter().all(|t| !t.mcp_installed && !t.skill_installed),
        "all holy-render entries and skills must be removed"
    );

    // Verify original pre-install backup was NOT overwritten during uninstall!
    let orig_bak = std::path::PathBuf::from(format!("{}.holy-render.bak", ag_cfg.display()));
    assert_eq!(
        fs::read_to_string(&orig_bak).unwrap(),
        ag_original_content,
        "original pre-install backup must remain completely untouched after uninstall"
    );
    let uninstall_bak =
        std::path::PathBuf::from(format!("{}.holy-render.uninstall.bak", ag_cfg.display()));
    assert!(uninstall_bak.is_file());

    // Verify existing unrelated servers and comments survived uninstall completely intact!
    let ag_final: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&ag_cfg).unwrap()).unwrap();
    assert!(ag_final["mcpServers"]["existing-postgres"].is_object());
    assert!(ag_final["mcpServers"].get(MCP_SERVER_NAME).is_none());
    assert_eq!(ag_final["unrelatedFlag"], true);

    let vs_final: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&vscode_cfg).unwrap()).unwrap();
    assert!(vs_final["servers"]["existing-github"].is_object());
    assert!(vs_final["servers"].get(MCP_SERVER_NAME).is_none());

    let codex_final = fs::read_to_string(&codex_cfg).unwrap();
    assert!(codex_final.contains("# Keep my personal comment"));
    assert!(codex_final.contains("my_other_tool"));
    assert!(!codex_final.contains("holy-render"));
    assert!(!ag_skill.exists());
}

#[tokio::test]
async fn mcp_jsonrpc_protocol_initialize_list_and_call() {
    let init = handle_mcp_request(
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": { "protocolVersion": "2024-11-05" }
        }),
        &[],
    )
    .await
    .unwrap();
    assert_eq!(init["id"], 1);
    assert_eq!(init["result"]["serverInfo"]["name"], "holy-render");
    assert_eq!(init["result"]["protocolVersion"], "2024-11-05");

    // Notification returns None (both `notifications/*` AND any id-less JSON-RPC 2.0 notification!)
    let notif = handle_mcp_request(
        json!({
            "jsonrpc": "2.0",
            "method": "notifications/initialized"
        }),
        &[],
    )
    .await;
    assert!(notif.is_none());

    let custom_notif = handle_mcp_request(
        json!({
            "jsonrpc": "2.0",
            "method": "custom/event"
        }),
        &[],
    )
    .await;
    assert!(
        custom_notif.is_none(),
        "JSON-RPC 2.0 requires NO response for ANY notification without an id field"
    );

    let list = handle_mcp_request(
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/list"
        }),
        &[],
    )
    .await
    .unwrap();
    let tools = list["result"]["tools"].as_array().unwrap();
    let names: Vec<&str> = tools.iter().filter_map(|t| t["name"].as_str()).collect();
    for expected in [
        "holy_status",
        "holy_connect",
        "holy_render_blender",
        "holy_render_ffmpeg",
        "holy_render_custom",
        "holy_engines",
    ] {
        assert!(names.contains(&expected), "missing MCP tool {expected}");
    }
    // Verify holy_render_blender exposes sync_dir for external textures/VDBs
    let blender_tool = tools
        .iter()
        .find(|t| t["name"] == "holy_render_blender")
        .unwrap();
    assert!(blender_tool["inputSchema"]["properties"]["sync_dir"].is_object());

    let engines_call = handle_mcp_request(
        json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": "holy_engines",
                "arguments": { "action": "list" }
            }
        }),
        &[],
    )
    .await
    .unwrap();
    assert_eq!(engines_call["result"]["isError"], false);
    assert_eq!(engines_call["result"]["structuredContent"]["ok"], true);

    let unknown = handle_mcp_request(
        json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "nonexistent/method"
        }),
        &[],
    )
    .await
    .unwrap();
    assert_eq!(unknown["error"]["code"], -32601);
}

#[test]
fn agent_setup_parses_vscode_jsonc_with_comments_urls_and_trailing_commas() {
    use holy_render::agent_setup::{install_mcp_json, uninstall_mcp_json};

    let tmp = tempfile::tempdir().unwrap();
    let cfg = tmp.path().join("mcp.json");
    let exe = tmp.path().join("holy-render.exe");
    fs::write(&exe, b"exe").unwrap();

    // Real-world VS Code JSONC with line comments, block comments, // inside URL strings, and trailing commas
    let jsonc = r#"{
        // User VS Code MCP servers
        "servers": {
            /* Existing remote server */
            "docs": {
                "type": "http",
                "url": "https://example.com//api/mcp", // inline comment
            },
        },
    }"#;
    fs::write(&cfg, jsonc).unwrap();

    install_mcp_json(&cfg, "servers", true, &exe).expect("JSONC install must succeed");
    let parsed: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&cfg).unwrap()).unwrap();
    assert_eq!(
        parsed["servers"]["docs"]["url"],
        "https://example.com//api/mcp"
    );
    assert_eq!(parsed["servers"]["holy-render"]["type"], "stdio");

    assert!(uninstall_mcp_json(&cfg, "servers").unwrap());
    let after: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&cfg).unwrap()).unwrap();
    assert!(after["servers"].get("holy-render").is_none());
    assert_eq!(
        after["servers"]["docs"]["url"],
        "https://example.com//api/mcp"
    );
}
