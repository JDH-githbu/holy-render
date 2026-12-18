#[cfg(windows)]
use std::process::Command;

use anyhow::Result;
use serde::{Deserialize, Serialize};

use crate::config::{app_data_dir, enumerate_lan_interfaces, LanInterface};
#[cfg(windows)]
use crate::config::{DEFAULT_DISCOVERY_PORT, DEFAULT_TCP_PORT};
use crate::engines::provision::detect_all_engines;
use crate::hardware::NodeHardware;
use crate::protocol::EngineInstall;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DoctorReport {
    pub version: String,
    pub git_hash: String,
    pub target: String,
    pub data_dir: String,
    pub hardware: NodeHardware,
    pub lan_interfaces: Vec<LanInterface>,
    pub engines: Vec<EngineInstall>,
    pub firewall_rules_present: bool,
    pub firewall_note: String,
}

pub fn run_doctor() -> DoctorReport {
    let hw = NodeHardware::probe();
    let lan_interfaces = enumerate_lan_interfaces();
    let engines = detect_all_engines();
    let (fw_present, fw_note) = check_windows_firewall();

    DoctorReport {
        version: env!("CARGO_PKG_VERSION").to_string(),
        git_hash: option_env!("HOLY_RENDER_GIT_HASH")
            .unwrap_or("dev")
            .to_string(),
        target: option_env!("HOLY_RENDER_TARGET")
            .unwrap_or("unknown")
            .to_string(),
        data_dir: app_data_dir().to_string_lossy().to_string(),
        hardware: hw,
        lan_interfaces,
        engines,
        firewall_rules_present: fw_present,
        firewall_note: fw_note,
    }
}

#[cfg(windows)]
fn check_windows_firewall() -> (bool, String) {
    let out = Command::new("netsh")
        .args([
            "advfirewall",
            "firewall",
            "show",
            "rule",
            "name=Holy Render Host TCP",
        ])
        .output();
    match out {
        Ok(o) if o.status.success() => {
            let stdout = String::from_utf8_lossy(&o.stdout);
            if stdout.contains("26.0.0.0") {
                (
                    true,
                    "Inbound LAN + Mesh-VPN firewall rules for Holy Render Host are configured."
                        .into(),
                )
            } else {
                (
                    false,
                    "Legacy Windows Firewall rule detected (LAN LocalSubnet only; Mesh-VPN ranges like Radmin/Tailscale missing). Run `holy-render.exe doctor --fix-firewall` once to upgrade the rules cleanly."
                        .into(),
                )
            }
        }
        _ => (
            false,
            "No dedicated Windows Firewall rule detected yet. On the Host PC, run `holy-render.exe doctor --fix-firewall` once (not needed on the client laptop).".into(),
        ),
    }
}

#[cfg(not(windows))]
fn check_windows_firewall() -> (bool, String) {
    (
        true,
        "Non-Windows OS: ensure local LAN ports TCP 47920 & UDP 47919 are allowed on the Host PC."
            .into(),
    )
}

#[cfg(windows)]
pub fn fix_windows_firewall(tcp_port: u16, discovery_port: u16) -> Result<String> {
    let tcp_p = if tcp_port == 0 {
        DEFAULT_TCP_PORT
    } else {
        tcp_port
    };
    let udp_p = if discovery_port == 0 {
        DEFAULT_DISCOVERY_PORT
    } else {
        discovery_port
    };

    // Allow LocalSubnet + private RFC1918 + Mesh VPN ranges (Radmin VPN 26/8, Tailscale 100.64/10, Hamachi 25/8),
    // while keeping the public internet blocked!
    let remote_scope =
        "LocalSubnet,26.0.0.0/8,100.64.0.0/10,25.0.0.0/8,10.0.0.0/8,172.16.0.0/12,192.168.0.0/16";

    // Remove any legacy rules with the same names first so upgrading from v0.1.0 never leaves stale duplicates.
    let delete_cmds = [
        vec![
            "advfirewall",
            "firewall",
            "delete",
            "rule",
            "name=Holy Render Host TCP",
        ],
        vec![
            "advfirewall",
            "firewall",
            "delete",
            "rule",
            "name=Holy Render Host UDP Discovery",
        ],
    ];
    for args in &delete_cmds {
        let _ = Command::new("netsh").args(args).output();
    }

    let cmds = [
        vec![
            "advfirewall".to_string(),
            "firewall".to_string(),
            "add".to_string(),
            "rule".to_string(),
            "name=Holy Render Host TCP".to_string(),
            "dir=in".to_string(),
            "action=allow".to_string(),
            "protocol=TCP".to_string(),
            "profile=any".to_string(),
            format!("localport={tcp_p}"),
            format!("remoteip={remote_scope}"),
        ],
        vec![
            "advfirewall".to_string(),
            "firewall".to_string(),
            "add".to_string(),
            "rule".to_string(),
            "name=Holy Render Host UDP Discovery".to_string(),
            "dir=in".to_string(),
            "action=allow".to_string(),
            "protocol=UDP".to_string(),
            "profile=any".to_string(),
            format!("localport={udp_p}"),
            format!("remoteip={remote_scope}"),
        ],
    ];

    let mut all_ok = true;
    for args in &cmds {
        let out = Command::new("netsh").args(args).output()?;
        if !out.status.success() {
            all_ok = false;
        }
    }

    if all_ok {
        return Ok(format!(
            "Configured LAN + Mesh-VPN Windows Firewall rules for TCP {tcp_p} and UDP {udp_p} (replaced any legacy rules)."
        ));
    }

    // Attempt UAC elevation for netsh commands (delete legacy rules first, then add clean rules)
    let script = format!(
        "netsh advfirewall firewall delete rule name=\"Holy Render Host TCP\" | Out-Null; \
         netsh advfirewall firewall delete rule name=\"Holy Render Host UDP Discovery\" | Out-Null; \
         netsh advfirewall firewall add rule name=\"Holy Render Host TCP\" dir=in action=allow protocol=TCP profile=any localport={tcp_p} remoteip={remote_scope}; if ($LASTEXITCODE) {{ exit $LASTEXITCODE }}; \
         netsh advfirewall firewall add rule name=\"Holy Render Host UDP Discovery\" dir=in action=allow protocol=UDP profile=any localport={udp_p} remoteip={remote_scope}; exit $LASTEXITCODE"
    );
    use base64::Engine;
    let script_bytes: Vec<_> = script.encode_utf16().flat_map(u16::to_le_bytes).collect();
    let encoded = base64::engine::general_purpose::STANDARD.encode(script_bytes);
    let elev = Command::new("powershell")
        .args([
            "-NoProfile",
            "-Command",
            &format!(
                "$ErrorActionPreference='Stop'; $p=Start-Process powershell -Verb RunAs -Wait -PassThru -WindowStyle Hidden -ArgumentList '-NoProfile','-EncodedCommand','{encoded}'; exit $p.ExitCode"
            ),
        ])
        .status();

    match elev {
        Ok(s) if s.success() => Ok(format!(
            "Requested elevation and updated LAN + Mesh-VPN Windows Firewall rules for TCP {tcp_p} and UDP {udp_p}."
        )),
        _ => anyhow::bail!(
            "Administrator privileges required to update firewall rules. Run an elevated PowerShell and execute:\n  {script}"
        ),
    }
}

#[cfg(not(windows))]
pub fn fix_windows_firewall(_tcp_port: u16, _discovery_port: u16) -> Result<String> {
    Ok("Firewall auto-configuration is Windows-specific; allow LAN TCP 47920 and UDP 47919 via ufw/firewalld.".into())
}
