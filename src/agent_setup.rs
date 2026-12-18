use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use toml_edit::{Array, DocumentMut, Item, Table, Value};

use crate::client::verify_cluster_connection;

pub const EMBEDDED_SKILL_MD: &str = include_str!("../assets/kit/SKILL.md");
pub const MCP_SERVER_NAME: &str = "holy-render";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ConfigFormat {
    /// JSON object with `"mcpServers": { "holy-render": { "command": ..., "args": ["mcp"] } }`
    JsonMcpServers,
    /// VS Code native MCP JSON with `"servers": { "holy-render": { "type": "stdio", "command": ..., "args": ["mcp"] } }`
    JsonVsCodeServers,
    /// Codex TOML with `[mcp_servers.holy-render]`
    TomlCodex,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentTargetSpec {
    pub id: String,
    pub display_name: String,
    pub config_path: PathBuf,
    pub detect_dir: PathBuf,
    pub format: ConfigFormat,
    pub skill_path: Option<PathBuf>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentTargetStatus {
    pub id: String,
    pub display_name: String,
    pub config_path: String,
    pub detected: bool,
    pub mcp_installed: bool,
    pub skill_installed: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SetupActionOutcome {
    pub target_id: String,
    pub display_name: String,
    pub action: String,
    pub ok: bool,
    pub config_path: String,
    pub backup_path: Option<String>,
    pub skill_path: Option<String>,
    pub detail: String,
}

/// Injectable environment paths so automated tests can exercise every IDE target cleanly in a sandbox.
#[derive(Debug, Clone)]
pub struct EnvRoots {
    pub home_dir: PathBuf,
    pub appdata_dir: PathBuf,
}

impl EnvRoots {
    pub fn current() -> Result<Self> {
        let base = directories::BaseDirs::new().context("Cannot determine user home directory")?;
        let home_dir = base.home_dir().to_path_buf();
        let appdata_dir = base.config_dir().to_path_buf();
        Ok(Self {
            home_dir,
            appdata_dir,
        })
    }
}

pub fn known_targets(roots: &EnvRoots) -> Vec<AgentTargetSpec> {
    let h = &roots.home_dir;
    let a = &roots.appdata_dir;

    vec![
        AgentTargetSpec {
            id: "antigravity".into(),
            display_name: "Antigravity".into(),
            config_path: h
                .join(".gemini")
                .join("antigravity")
                .join("mcp_config.json"),
            detect_dir: h.join(".gemini").join("antigravity"),
            format: ConfigFormat::JsonMcpServers,
            skill_path: Some(
                h.join(".gemini")
                    .join("antigravity")
                    .join("skills")
                    .join("holy-render")
                    .join("SKILL.md"),
            ),
        },
        AgentTargetSpec {
            id: "claude-desktop".into(),
            display_name: "Claude Desktop".into(),
            config_path: a.join("Claude").join("claude_desktop_config.json"),
            detect_dir: a.join("Claude"),
            format: ConfigFormat::JsonMcpServers,
            skill_path: None,
        },
        AgentTargetSpec {
            id: "claude-code".into(),
            display_name: "Claude Code".into(),
            config_path: h.join(".claude.json"),
            detect_dir: h.join(".claude"),
            format: ConfigFormat::JsonMcpServers,
            skill_path: Some(
                h.join(".claude")
                    .join("skills")
                    .join("holy-render")
                    .join("SKILL.md"),
            ),
        },
        AgentTargetSpec {
            id: "cursor".into(),
            display_name: "Cursor".into(),
            config_path: h.join(".cursor").join("mcp.json"),
            detect_dir: h.join(".cursor"),
            format: ConfigFormat::JsonMcpServers,
            skill_path: None,
        },
        AgentTargetSpec {
            id: "windsurf".into(),
            display_name: "Windsurf".into(),
            config_path: h.join(".codeium").join("windsurf").join("mcp_config.json"),
            detect_dir: h.join(".codeium").join("windsurf"),
            format: ConfigFormat::JsonMcpServers,
            skill_path: None,
        },
        AgentTargetSpec {
            id: "vscode".into(),
            display_name: "VS Code (Copilot Native MCP)".into(),
            config_path: a.join("Code").join("User").join("mcp.json"),
            detect_dir: a.join("Code").join("User"),
            format: ConfigFormat::JsonVsCodeServers,
            skill_path: None,
        },
        AgentTargetSpec {
            id: "cline".into(),
            display_name: "Cline (VS Code Extension)".into(),
            config_path: a
                .join("Code")
                .join("User")
                .join("globalStorage")
                .join("saoudrizwan.claude-dev")
                .join("settings")
                .join("cline_mcp_settings.json"),
            detect_dir: a
                .join("Code")
                .join("User")
                .join("globalStorage")
                .join("saoudrizwan.claude-dev"),
            format: ConfigFormat::JsonMcpServers,
            skill_path: None,
        },
        AgentTargetSpec {
            id: "roo-code".into(),
            display_name: "Roo Code (VS Code Extension)".into(),
            config_path: a
                .join("Code")
                .join("User")
                .join("globalStorage")
                .join("rooveterinaryinc.roo-cline")
                .join("settings")
                .join("mcp_settings.json"),
            detect_dir: a
                .join("Code")
                .join("User")
                .join("globalStorage")
                .join("rooveterinaryinc.roo-cline"),
            format: ConfigFormat::JsonMcpServers,
            skill_path: None,
        },
        AgentTargetSpec {
            id: "codex".into(),
            display_name: "OpenAI Codex CLI".into(),
            config_path: h.join(".codex").join("config.toml"),
            detect_dir: h.join(".codex"),
            format: ConfigFormat::TomlCodex,
            skill_path: Some(
                h.join(".agents")
                    .join("skills")
                    .join("holy-render")
                    .join("SKILL.md"),
            ),
        },
        AgentTargetSpec {
            id: "gemini-cli".into(),
            display_name: "Gemini CLI".into(),
            config_path: h.join(".gemini").join("settings.json"),
            detect_dir: h.join(".gemini"),
            format: ConfigFormat::JsonMcpServers,
            skill_path: Some(
                h.join(".agents")
                    .join("skills")
                    .join("holy-render")
                    .join("SKILL.md"),
            ),
        },
    ]
}

pub fn inspect_targets(roots: &EnvRoots) -> Vec<AgentTargetStatus> {
    known_targets(roots)
        .into_iter()
        .map(|spec| {
            let detected = spec.detect_dir.exists() || spec.config_path.exists();
            let mcp_installed = is_mcp_installed(&spec.config_path, spec.format);
            let skill_installed = spec
                .skill_path
                .as_ref()
                .map(|p| p.is_file())
                .unwrap_or(false);
            AgentTargetStatus {
                id: spec.id,
                display_name: spec.display_name,
                config_path: spec.config_path.to_string_lossy().to_string(),
                detected,
                mcp_installed,
                skill_installed,
            }
        })
        .collect()
}

/// Strip JSONC single-line `//`, multi-line `/* ... */` comments, and trailing commas
/// outside string literals so VS Code / Cursor / Cline JSONC configs parse seamlessly.
pub fn strip_jsonc(raw: &str) -> String {
    let raw = raw.trim_start_matches('\u{feff}');
    let bytes = raw.as_bytes();
    let mut no_comments = String::with_capacity(raw.len());
    let mut i = 0;
    let mut in_str = false;
    let mut escaped = false;

    while i < bytes.len() {
        let ch = raw[i..].chars().next().expect("nonempty UTF-8 suffix");
        if in_str {
            no_comments.push(ch);
            if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                in_str = false;
            }
            i += ch.len_utf8();
            continue;
        }
        if ch == '"' {
            in_str = true;
            no_comments.push(ch);
            i += 1;
        } else if ch == '/' && i + 1 < bytes.len() && bytes[i + 1] == b'/' {
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
        } else if ch == '/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
            i += 2;
            while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            if i + 1 >= bytes.len() {
                // Keep invalid JSONC invalid so installation cannot overwrite it.
                return raw.to_owned();
            }
            no_comments.push(' ');
            i += 2;
        } else {
            no_comments.push(ch);
            i += ch.len_utf8();
        }
    }

    // Second pass: remove trailing commas before `}` or `]` outside strings
    let chars: Vec<char> = no_comments.chars().collect();
    let mut out = String::with_capacity(no_comments.len());
    let mut j = 0;
    in_str = false;
    escaped = false;
    while j < chars.len() {
        let c = chars[j];
        if in_str {
            out.push(c);
            if escaped {
                escaped = false;
            } else if c == '\\' {
                escaped = true;
            } else if c == '"' {
                in_str = false;
            }
            j += 1;
            continue;
        }
        if c == '"' {
            in_str = true;
            out.push(c);
            j += 1;
            continue;
        }
        if c == ',' {
            let mut k = j + 1;
            while k < chars.len() && chars[k].is_whitespace() {
                k += 1;
            }
            if k < chars.len() && (chars[k] == '}' || chars[k] == ']') {
                j += 1;
                continue;
            }
        }
        out.push(c);
        j += 1;
    }
    out
}

pub fn parse_json_or_jsonc(raw: &str) -> Result<serde_json::Value> {
    if let Ok(v) = serde_json::from_str::<serde_json::Value>(raw) {
        return Ok(v);
    }
    let cleaned = strip_jsonc(raw);
    Ok(serde_json::from_str(&cleaned)?)
}

pub fn is_mcp_installed(config_path: &Path, format: ConfigFormat) -> bool {
    let Ok(text) = fs::read_to_string(config_path) else {
        return false;
    };
    match format {
        ConfigFormat::JsonMcpServers => parse_json_or_jsonc(&text)
            .ok()
            .and_then(|v| v.get("mcpServers")?.get(MCP_SERVER_NAME).cloned())
            .is_some(),
        ConfigFormat::JsonVsCodeServers => parse_json_or_jsonc(&text)
            .ok()
            .and_then(|v| v.get("servers")?.get(MCP_SERVER_NAME).cloned())
            .is_some(),
        ConfigFormat::TomlCodex => text
            .parse::<DocumentMut>()
            .ok()
            .and_then(|doc| {
                doc.get("mcp_servers")?
                    .as_table()?
                    .get(MCP_SERVER_NAME)
                    .map(|_| true)
            })
            .unwrap_or(false),
    }
}

/// Create a pre-install backup without ever overwriting an existing original `.holy-render.bak`.
/// For uninstalls, writes a distinct `.holy-render.uninstall.bak` so the original pre-install state stays intact.
fn create_backup_if_exists(path: &Path, is_uninstall: bool) -> Result<Option<PathBuf>> {
    if !path.is_file() {
        return Ok(None);
    }
    let bak = if is_uninstall {
        PathBuf::from(format!("{}.holy-render.uninstall.bak", path.display()))
    } else {
        let orig_bak = PathBuf::from(format!("{}.holy-render.bak", path.display()));
        if orig_bak.is_file() {
            // Preserve the user's true original pre-install backup untouched!
            return Ok(Some(orig_bak));
        }
        orig_bak
    };
    fs::copy(path, &bak)
        .with_context(|| format!("Failed to create config backup {}", bak.display()))?;
    Ok(Some(bak))
}

pub fn install_target(spec: &AgentTargetSpec, exe_path: &Path) -> Result<SetupActionOutcome> {
    let backup = create_backup_if_exists(&spec.config_path, false)?;

    match spec.format {
        ConfigFormat::JsonMcpServers => {
            install_mcp_json(&spec.config_path, "mcpServers", false, exe_path)?;
        }
        ConfigFormat::JsonVsCodeServers => {
            install_mcp_json(&spec.config_path, "servers", true, exe_path)?;
        }
        ConfigFormat::TomlCodex => {
            install_mcp_toml(&spec.config_path, exe_path)?;
        }
    }

    let skill_installed = if let Some(ref sp) = spec.skill_path {
        if let Some(parent) = sp.parent() {
            fs::create_dir_all(parent)?;
        }
        create_backup_if_exists(sp, false)?;
        crate::config::atomic_write_string(sp, EMBEDDED_SKILL_MD)?;
        Some(sp.to_string_lossy().to_string())
    } else {
        None
    };

    Ok(SetupActionOutcome {
        target_id: spec.id.clone(),
        display_name: spec.display_name.clone(),
        action: "install".into(),
        ok: true,
        config_path: spec.config_path.to_string_lossy().to_string(),
        backup_path: backup.map(|p| p.to_string_lossy().to_string()),
        skill_path: skill_installed,
        detail: "MCP server registered cleanly".into(),
    })
}

pub fn uninstall_target(spec: &AgentTargetSpec) -> Result<SetupActionOutcome> {
    let mut removed_mcp = false;
    let mut backup = None;

    if spec.config_path.is_file() && is_mcp_installed(&spec.config_path, spec.format) {
        backup = create_backup_if_exists(&spec.config_path, true)?;
        removed_mcp = match spec.format {
            ConfigFormat::JsonMcpServers => uninstall_mcp_json(&spec.config_path, "mcpServers")?,
            ConfigFormat::JsonVsCodeServers => uninstall_mcp_json(&spec.config_path, "servers")?,
            ConfigFormat::TomlCodex => uninstall_mcp_toml(&spec.config_path)?,
        };
    }

    let mut removed_skill_path = None;
    if let Some(ref sp) = spec.skill_path {
        if sp.is_file() && fs::read(sp)? == EMBEDDED_SKILL_MD.as_bytes() {
            fs::remove_file(sp)?;
            if let Some(parent) = sp.parent() {
                let _ = fs::remove_dir(parent); // remove if empty
            }
            removed_skill_path = Some(sp.to_string_lossy().to_string());
        }
    }

    let detail = if removed_mcp || removed_skill_path.is_some() {
        "Removed holy-render cleanly (other MCP servers untouched)".to_string()
    } else {
        "holy-render was not installed in this target".to_string()
    };

    Ok(SetupActionOutcome {
        target_id: spec.id.clone(),
        display_name: spec.display_name.clone(),
        action: "uninstall".into(),
        ok: true,
        config_path: spec.config_path.to_string_lossy().to_string(),
        backup_path: backup.map(|p| p.to_string_lossy().to_string()),
        skill_path: removed_skill_path,
        detail,
    })
}

pub fn install_mcp_json(
    config_path: &Path,
    top_key: &str,
    include_stdio_type: bool,
    exe_path: &Path,
) -> Result<()> {
    if let Some(parent) = config_path.parent() {
        fs::create_dir_all(parent)?;
    }

    let mut root: serde_json::Value = if config_path.is_file() {
        let raw = fs::read_to_string(config_path)?;
        if raw.trim().is_empty() {
            serde_json::json!({})
        } else {
            parse_json_or_jsonc(&raw).with_context(|| {
                format!(
                    "Existing MCP config {} is not valid JSON/JSONC; refusing to overwrite",
                    config_path.display()
                )
            })?
        }
    } else {
        serde_json::json!({})
    };

    let obj = root
        .as_object_mut()
        .context("MCP JSON root must be a JSON object")?;
    let servers = obj
        .entry(top_key.to_string())
        .or_insert_with(|| serde_json::json!({}));
    let servers_obj = servers.as_object_mut().with_context(|| {
        format!(
            "'{top_key}' in {} must be a JSON object",
            config_path.display()
        )
    })?;

    let exe_str = exe_path.to_string_lossy().to_string();
    let entry = if include_stdio_type {
        serde_json::json!({
            "type": "stdio",
            "command": exe_str,
            "args": ["mcp"]
        })
    } else {
        serde_json::json!({
            "command": exe_str,
            "args": ["mcp"]
        })
    };

    servers_obj.insert(MCP_SERVER_NAME.to_string(), entry);
    crate::config::atomic_write_string(
        config_path,
        &(serde_json::to_string_pretty(&root)? + "\n"),
    )?;
    Ok(())
}

pub fn uninstall_mcp_json(config_path: &Path, top_key: &str) -> Result<bool> {
    if !config_path.is_file() {
        return Ok(false);
    }
    let raw = fs::read_to_string(config_path)?;
    if raw.trim().is_empty() {
        return Ok(false);
    }
    let mut root: serde_json::Value = parse_json_or_jsonc(&raw).with_context(|| {
        format!(
            "Cannot parse {} as JSON/JSONC during uninstall",
            config_path.display()
        )
    })?;

    let removed = root
        .get_mut(top_key)
        .and_then(|v| v.as_object_mut())
        .and_then(|m| m.remove(MCP_SERVER_NAME))
        .is_some();

    if removed {
        crate::config::atomic_write_string(
            config_path,
            &(serde_json::to_string_pretty(&root)? + "\n"),
        )?;
    }
    Ok(removed)
}

pub fn install_mcp_toml(config_path: &Path, exe_path: &Path) -> Result<()> {
    if let Some(parent) = config_path.parent() {
        fs::create_dir_all(parent)?;
    }
    let raw = if config_path.is_file() {
        fs::read_to_string(config_path)?
    } else {
        String::new()
    };
    let mut doc: DocumentMut = raw.parse().with_context(|| {
        format!(
            "Existing Codex config {} is not valid TOML",
            config_path.display()
        )
    })?;

    if !doc.contains_key("mcp_servers") {
        let mut t = Table::new();
        t.set_implicit(true);
        doc["mcp_servers"] = Item::Table(t);
    }

    let mut entry = Table::new();
    entry["command"] = toml_edit::value(exe_path.to_string_lossy().to_string());
    let mut args = Array::new();
    args.push(Value::from("mcp"));
    entry["args"] = Item::Value(Value::Array(args));

    let servers = doc["mcp_servers"]
        .as_table_mut()
        .context("Codex mcp_servers must be a TOML table")?;
    servers.insert(MCP_SERVER_NAME, Item::Table(entry));
    crate::config::atomic_write_string(config_path, &doc.to_string())?;
    Ok(())
}

pub fn uninstall_mcp_toml(config_path: &Path) -> Result<bool> {
    if !config_path.is_file() {
        return Ok(false);
    }
    let raw = fs::read_to_string(config_path)?;
    let mut doc: DocumentMut = raw.parse()?;
    let removed = doc
        .get_mut("mcp_servers")
        .and_then(|i| i.as_table_mut())
        .and_then(|t| t.remove(MCP_SERVER_NAME))
        .is_some();

    if removed {
        crate::config::atomic_write_string(config_path, &doc.to_string())?;
    }
    Ok(removed)
}

#[cfg(windows)]
fn write_user_path_preserving_type(
    env: &winreg::RegKey,
    new_path: &str,
    use_expand_sz: bool,
) -> Result<()> {
    use winreg::enums::RegType;
    use winreg::RegValue;

    if use_expand_sz || new_path.contains('%') {
        let mut wide: Vec<u16> = new_path.encode_utf16().collect();
        wide.push(0);
        let bytes: Vec<u8> = wide.into_iter().flat_map(|w| w.to_le_bytes()).collect();
        let val = RegValue {
            bytes,
            vtype: RegType::REG_EXPAND_SZ,
        };
        env.set_raw_value("Path", &val)?;
    } else {
        env.set_value("Path", &new_path)?;
    }
    Ok(())
}

#[cfg(windows)]
pub fn add_dir_to_user_path(dir: &Path) -> Result<bool> {
    use winreg::enums::*;
    use winreg::RegKey;

    let dir_str = dir.to_string_lossy().trim_end_matches('\\').to_string();
    let hkcu = RegKey::predef(HKEY_CURRENT_USER);
    let (env, _) = hkcu.create_subkey("Environment")?;
    let was_expand = env
        .get_raw_value("Path")
        .map(|rv| rv.vtype == RegType::REG_EXPAND_SZ)
        .unwrap_or(false);
    let current: String = match env.get_value("Path") {
        Ok(value) => value,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => String::new(),
        Err(e) => return Err(e.into()),
    };

    let exists = current.split(';').any(|p| {
        p.trim()
            .trim_end_matches('\\')
            .eq_ignore_ascii_case(&dir_str)
    });
    if exists {
        return Ok(false);
    }

    let updated = if current.trim().is_empty() {
        dir_str
    } else if current.ends_with(';') {
        format!("{current}{dir_str}")
    } else {
        format!("{current};{dir_str}")
    };
    write_user_path_preserving_type(&env, &updated, was_expand)?;
    Ok(true)
}

#[cfg(not(windows))]
pub fn add_dir_to_user_path(_dir: &Path) -> Result<bool> {
    Ok(false)
}

#[cfg(windows)]
pub fn remove_dir_from_user_path(dir: &Path) -> Result<bool> {
    use winreg::enums::*;
    use winreg::RegKey;

    let dir_str = dir.to_string_lossy().trim_end_matches('\\').to_string();
    let hkcu = RegKey::predef(HKEY_CURRENT_USER);
    let Ok(env) = hkcu.open_subkey_with_flags("Environment", KEY_READ | KEY_WRITE) else {
        return Ok(false);
    };
    let was_expand = env
        .get_raw_value("Path")
        .map(|rv| rv.vtype == RegType::REG_EXPAND_SZ)
        .unwrap_or(false);
    let current: String = match env.get_value("Path") {
        Ok(value) => value,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => String::new(),
        Err(e) => return Err(e.into()),
    };
    let parts: Vec<&str> = current
        .split(';')
        .filter(|p| !p.trim().is_empty())
        .collect();
    let filtered: Vec<&str> = parts
        .iter()
        .copied()
        .filter(|p| {
            !p.trim()
                .trim_end_matches('\\')
                .eq_ignore_ascii_case(&dir_str)
        })
        .collect();

    if filtered.len() == parts.len() {
        return Ok(false);
    }
    write_user_path_preserving_type(&env, &filtered.join(";"), was_expand)?;
    Ok(true)
}

#[cfg(not(windows))]
pub fn remove_dir_from_user_path(_dir: &Path) -> Result<bool> {
    Ok(false)
}

/// Non-interactive setup execution (used by AI agents & CLI automation).
pub fn run_batch_setup(
    roots: &EnvRoots,
    exe_path: &Path,
    targets_csv: &str,
    custom_json: Option<&Path>,
    uninstall: bool,
) -> Result<Vec<SetupActionOutcome>> {
    let all_specs = known_targets(roots);
    let mut selected: Vec<AgentTargetSpec> = Vec::new();

    if let Some(custom_path) = custom_json {
        selected.push(AgentTargetSpec {
            id: "custom".into(),
            display_name: "Custom MCP JSON".into(),
            config_path: custom_path.to_path_buf(),
            detect_dir: custom_path
                .parent()
                .unwrap_or_else(|| Path::new("."))
                .to_path_buf(),
            format: ConfigFormat::JsonMcpServers,
            skill_path: None,
        });
    } else {
        let tokens: Vec<String> = targets_csv
            .split(',')
            .map(|s| s.trim().to_lowercase())
            .filter(|s| !s.is_empty())
            .collect();

        if tokens.iter().any(|t| t == "all") {
            selected = all_specs;
        } else if tokens.is_empty() || tokens.iter().any(|t| t == "auto") {
            for spec in all_specs {
                let is_detected = spec.detect_dir.exists() || spec.config_path.exists();
                let is_installed = is_mcp_installed(&spec.config_path, spec.format);
                if uninstall {
                    if is_installed
                        || spec
                            .skill_path
                            .as_ref()
                            .map(|p| p.is_file())
                            .unwrap_or(false)
                    {
                        selected.push(spec);
                    }
                } else if is_detected {
                    selected.push(spec);
                }
            }
        } else {
            for tok in tokens {
                let found = all_specs
                    .iter()
                    .find(|s| s.id.eq_ignore_ascii_case(&tok))
                    .cloned()
                    .ok_or_else(|| {
                        anyhow::anyhow!(
                            "Unknown agent target '{tok}'. Valid targets: auto, all, {}",
                            all_specs
                                .iter()
                                .map(|s| s.id.as_str())
                                .collect::<Vec<_>>()
                                .join(", ")
                        )
                    })?;
                selected.push(found);
            }
        }
    }

    let mut outcomes = Vec::new();
    for spec in &selected {
        let res = if uninstall {
            uninstall_target(spec)?
        } else {
            install_target(spec, exe_path)?
        };
        outcomes.push(res);
    }
    Ok(outcomes)
}

/// Interactive console wizard launched by `Setup-AI-Agent.bat` or `holy-render.exe agent-setup --interactive`.
pub async fn run_interactive_wizard(exe_path: &Path, config_paths: &[PathBuf]) -> Result<()> {
    let roots = EnvRoots::current()?;
    let exe_canon = crate::config::clean_canonical_path(exe_path);
    let exe_dir = exe_canon
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .to_path_buf();

    loop {
        let specs = known_targets(&roots);
        let statuses = inspect_targets(&roots);

        println!("\n======================================================================");
        println!("   HOLY RENDER — Interactive AI Agent / IDE MCP Setup & Uninstaller");
        println!("======================================================================");
        println!("   Binary : {}", exe_canon.display());
        println!("----------------------------------------------------------------------");
        println!("   #  | Status        | IDE / AI Agent");
        println!("----------------------------------------------------------------------");

        for (i, st) in statuses.iter().enumerate() {
            let badge = if st.mcp_installed {
                "[INSTALLED  ]"
            } else if st.detected {
                "[Detected   ]"
            } else {
                "[Not found  ]"
            };
            println!("  {:>2}  | {} | {}", i + 1, badge, st.display_name);
        }

        println!("----------------------------------------------------------------------");
        println!("  Actions:");
        println!("   [1-10]  Install into specific IDE(s) (e.g. `1` or `1,4,6`)");
        println!("   [A]     Install into ALL detected IDEs + add to user PATH");
        println!("   [C]     Install into a Custom MCP JSON file path");
        println!("   [U]     Uninstall from specific IDE(s)");
        println!("   [UA]    CLEAN UNINSTALL from ALL IDEs + remove skills & PATH");
        println!("   [T]     Test instant LAN connection to your paired powerful PC");
        println!("   [Q]     Exit");
        println!("----------------------------------------------------------------------");

        let choice = prompt_line("Select action > ")?;
        let trimmed = choice.trim();
        let upper = trimmed.to_uppercase();

        if upper.is_empty() {
            continue;
        }
        if upper == "Q" || upper == "EXIT" {
            println!("Bye!");
            break;
        }

        if upper == "T" {
            println!("\nProbing LAN cluster...");
            match verify_cluster_connection(config_paths, &[], 4).await {
                Ok(rep) => {
                    println!("Cluster ID : {}", rep.cluster_id);
                    println!(
                        "Local PC   : {} ({} pts)",
                        rep.local_node.hostname, rep.local_node.compute_score
                    );
                    if rep.hosts.is_empty() {
                        println!("Result     : No remote Host PC responded yet.");
                        println!("Tip        : Start `holy-render.exe host` on your powerful PC on the same LAN.");
                    } else {
                        for h in &rep.hosts {
                            println!(
                                "CONNECTED  : {} @ {} ({} ms, {} pts, GPU: {})",
                                h.hostname,
                                h.address,
                                h.latency_ms,
                                h.hardware.compute_score,
                                h.hardware.gpu_summary()
                            );
                        }
                    }
                }
                Err(e) => println!("Connection check error: {e}"),
            }
            let _ = prompt_line("\nPress Enter to continue...");
            continue;
        }

        if upper == "A" {
            let outcomes = run_batch_setup(&roots, &exe_canon, "auto", None, false)?;
            if outcomes.is_empty() {
                println!("No installed IDEs were auto-detected. Choose a number 1-10 or [C] for a custom path.");
            } else {
                for o in &outcomes {
                    println!("  [OK] {} -> {}", o.display_name, o.config_path);
                }
                if add_dir_to_user_path(&exe_dir).unwrap_or(false) {
                    println!("  [OK] Added {} to user PATH.", exe_dir.display());
                }
            }
            let _ = prompt_line("\nDone! Restart your IDE/agent to load MCP. Press Enter...");
            continue;
        }

        if upper == "C" {
            let p = prompt_line("Enter full path to MCP JSON config file > ")?;
            let p = p.trim().trim_matches('"');
            if !p.is_empty() {
                let pb = PathBuf::from(p);
                let backup = create_backup_if_exists(&pb, false)?;
                match install_mcp_json(&pb, "mcpServers", false, &exe_canon) {
                    Ok(()) => {
                        println!("  [OK] Installed holy-render into {}", pb.display());
                        if let Some(b) = backup {
                            println!("       Backup saved at {}", b.display());
                        }
                    }
                    Err(e) => println!("  [ERR] {e}"),
                }
            }
            let _ = prompt_line("\nPress Enter to continue...");
            continue;
        }

        if upper == "UA" {
            let confirm =
                prompt_line("Remove holy-render from ALL IDEs, skills, and user PATH? (y/N) > ")?;
            if confirm.trim().eq_ignore_ascii_case("y") {
                let outcomes = run_batch_setup(&roots, &exe_canon, "all", None, true)?;
                for o in &outcomes {
                    if o.detail.starts_with("Removed") {
                        println!("  [REMOVED] {} ({})", o.display_name, o.config_path);
                    }
                }
                if remove_dir_from_user_path(&exe_dir).unwrap_or(false) {
                    println!("  [REMOVED] {} from user PATH.", exe_dir.display());
                }
                println!("Clean uninstall finished. All other MCP servers were preserved.");
            }
            let _ = prompt_line("\nPress Enter to continue...");
            continue;
        }

        if upper == "U" {
            let picks =
                prompt_line("Enter IDE number(s) to uninstall (e.g. 1,4) or C for custom path > ")?;
            let picks_t = picks.trim();
            if picks_t.eq_ignore_ascii_case("c") {
                let p = prompt_line("Enter full path to MCP JSON config file > ")?;
                let pb = PathBuf::from(p.trim().trim_matches('"'));
                match uninstall_mcp_json(&pb, "mcpServers") {
                    Ok(true) => println!("  [REMOVED] holy-render removed from {}", pb.display()),
                    Ok(false) => {
                        println!("  [INFO] holy-render was not present in {}", pb.display())
                    }
                    Err(e) => println!("  [ERR] {e}"),
                }
            } else {
                for idx in parse_index_list(picks_t, specs.len()) {
                    match uninstall_target(&specs[idx]) {
                        Ok(o) => println!("  [OK] {}: {}", o.display_name, o.detail),
                        Err(e) => println!("  [ERR] {}: {e}", specs[idx].display_name),
                    }
                }
            }
            let _ = prompt_line("\nPress Enter to continue...");
            continue;
        }

        // Otherwise treat input as comma-separated IDE numbers to install
        let indices = parse_index_list(trimmed, specs.len());
        if indices.is_empty() {
            println!("Unrecognized selection '{trimmed}'.");
            continue;
        }
        for idx in indices {
            match install_target(&specs[idx], &exe_canon) {
                Ok(o) => {
                    println!(
                        "  [OK] Installed into {} -> {}",
                        o.display_name, o.config_path
                    );
                    if let Some(bak) = o.backup_path {
                        println!("       Backup saved: {bak}");
                    }
                    if let Some(sk) = o.skill_path {
                        println!("       Skill saved : {sk}");
                    }
                }
                Err(e) => println!("  [ERR] {}: {e}", specs[idx].display_name),
            }
        }
        let add_p = prompt_line("Also add holy-render folder to user PATH? (Y/n) > ")?;
        if !add_p.trim().eq_ignore_ascii_case("n")
            && add_dir_to_user_path(&exe_dir).unwrap_or(false)
        {
            println!("  [OK] Added {} to user PATH.", exe_dir.display());
        }
        let _ = prompt_line("\nDone! Restart your IDE/agent to load MCP. Press Enter...");
    }

    Ok(())
}

fn parse_index_list(input: &str, max: usize) -> Vec<usize> {
    let mut out = Vec::new();
    for part in input.split(|c: char| c == ',' || c.is_whitespace()) {
        if let Ok(n) = part.trim().parse::<usize>() {
            if n >= 1 && n <= max {
                let idx = n - 1;
                if !out.contains(&idx) {
                    out.push(idx);
                }
            }
        }
    }
    out
}

fn prompt_line(prompt: &str) -> Result<String> {
    print!("{prompt}");
    io::stdout().flush()?;
    let mut buf = String::new();
    let n = io::stdin().read_line(&mut buf)?;
    if n == 0 {
        bail!("EOF on stdin");
    }
    Ok(buf)
}
