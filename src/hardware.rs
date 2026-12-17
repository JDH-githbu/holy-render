use std::process::Command;

use serde::{Deserialize, Serialize};
use sysinfo::System;

use crate::config::machine_hostname;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GpuInfo {
    pub name: String,
    pub vendor: String,
    pub vram_mb: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeHardware {
    pub hostname: String,
    pub os: String,
    pub arch: String,
    pub cpu_brand: String,
    pub physical_cores: usize,
    pub logical_cores: usize,
    pub total_ram_mb: u64,
    pub used_ram_mb: u64,
    pub cpu_usage_pct: f32,
    pub ram_usage_pct: f32,
    pub gpus: Vec<GpuInfo>,
    pub gpu_backends: Vec<String>,
    pub compute_score: u32,
}

impl NodeHardware {
    pub fn probe() -> Self {
        let mut sys = System::new_all();
        sys.refresh_cpu_usage();
        sys.refresh_memory();

        let hostname = machine_hostname();
        let logical_cores = sys.cpus().len().max(1);
        let physical_cores = sys.physical_core_count().unwrap_or(logical_cores).max(1);
        let cpu_brand = sys
            .cpus()
            .first()
            .map(|c| c.brand().trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "Unknown CPU".to_string());

        let total_ram_mb = sys.total_memory() / (1024 * 1024);
        let used_ram_mb = sys.used_memory() / (1024 * 1024);
        let ram_usage_pct = if total_ram_mb > 0 {
            (used_ram_mb as f32 / total_ram_mb as f32) * 100.0
        } else {
            0.0
        };
        let cpu_usage_pct = if !sys.cpus().is_empty() {
            sys.cpus().iter().map(|c| c.cpu_usage()).sum::<f32>() / sys.cpus().len() as f32
        } else {
            0.0
        };

        let gpus = detect_gpus();
        let gpu_backends = infer_gpu_backends(&gpus);
        let compute_score = calculate_compute_score(physical_cores, logical_cores, total_ram_mb, &gpus);

        Self {
            hostname,
            os: std::env::consts::OS.to_string(),
            arch: std::env::consts::ARCH.to_string(),
            cpu_brand,
            physical_cores,
            logical_cores,
            total_ram_mb,
            used_ram_mb,
            cpu_usage_pct,
            ram_usage_pct,
            gpus,
            gpu_backends,
            compute_score,
        }
    }

    pub fn gpu_summary(&self) -> String {
        if self.gpus.is_empty() {
            format!("CPU ({} threads)", self.logical_cores)
        } else {
            self.gpus
                .iter()
                .map(|g| {
                    if g.vram_mb >= 1024 {
                        format!("{} ({:.0}GB)", g.name, g.vram_mb as f64 / 1024.0)
                    } else {
                        g.name.clone()
                    }
                })
                .collect::<Vec<_>>()
                .join(", ")
        }
    }

    pub fn has_nvidia_gpu(&self) -> bool {
        self.gpus
            .iter()
            .any(|g| g.vendor.eq_ignore_ascii_case("nvidia"))
    }
}

fn detect_gpus() -> Vec<GpuInfo> {
    let mut gpus = detect_nvidia_smi();
    if gpus.is_empty() {
        gpus = detect_windows_gpus();
    }
    gpus
}

fn detect_nvidia_smi() -> Vec<GpuInfo> {
    let output = Command::new("nvidia-smi")
        .args(["--query-gpu=name,memory.total", "--format=csv,noheader,nounits"])
        .output();

    let Ok(out) = output else {
        return Vec::new();
    };
    if !out.status.success() {
        return Vec::new();
    }

    let text = String::from_utf8_lossy(&out.stdout);
    let mut res = Vec::new();
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let mut parts = line.splitn(2, ',');
        let name = parts.next().unwrap_or("").trim().to_string();
        let vram_mb = parts
            .next()
            .and_then(|s| s.trim().parse::<u64>().ok())
            .unwrap_or(0);
        if !name.is_empty() {
            res.push(GpuInfo {
                name,
                vendor: "NVIDIA".to_string(),
                vram_mb,
            });
        }
    }
    res
}

#[cfg(windows)]
fn detect_windows_gpus() -> Vec<GpuInfo> {
    use std::os::windows::process::CommandExt;
    const CREATE_NO_WINDOW: u32 = 0x0800_0000;

    let output = Command::new("powershell")
        .creation_flags(CREATE_NO_WINDOW)
        .args([
            "-NoProfile",
            "-NonInteractive",
            "-Command",
            "Get-CimInstance Win32_VideoController | ForEach-Object { \"$($_.Name)|$($_.AdapterRAM)\" }",
        ])
        .output();

    let Ok(out) = output else {
        return Vec::new();
    };
    if !out.status.success() {
        return Vec::new();
    }

    let text = String::from_utf8_lossy(&out.stdout);
    let mut res = Vec::new();
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let mut parts = line.splitn(2, '|');
        let name = parts.next().unwrap_or("").trim().to_string();
        if name.is_empty() || name.to_lowercase().contains("microsoft basic") {
            continue;
        }
        let vram_bytes = parts
            .next()
            .and_then(|s| s.trim().parse::<u64>().ok())
            .unwrap_or(0);
        let lower = name.to_lowercase();
        let vendor = if lower.contains("nvidia") || lower.contains("geforce") || lower.contains("rtx") || lower.contains("gtx") {
            "NVIDIA"
        } else if lower.contains("amd") || lower.contains("radeon") {
            "AMD"
        } else if lower.contains("intel") {
            "Intel"
        } else {
            "Other"
        };
        res.push(GpuInfo {
            name,
            vendor: vendor.to_string(),
            vram_mb: vram_bytes / (1024 * 1024),
        });
    }
    res
}

#[cfg(not(windows))]
fn detect_windows_gpus() -> Vec<GpuInfo> {
    Vec::new()
}

fn infer_gpu_backends(gpus: &[GpuInfo]) -> Vec<String> {
    let mut backends = Vec::new();
    for g in gpus {
        let lower = g.name.to_lowercase();
        if g.vendor == "NVIDIA" {
            if lower.contains("rtx") && !backends.contains(&"OPTIX".to_string()) {
                backends.push("OPTIX".to_string());
            }
            if !backends.contains(&"CUDA".to_string()) {
                backends.push("CUDA".to_string());
            }
            if !backends.contains(&"NVENC".to_string()) {
                backends.push("NVENC".to_string());
            }
        } else if g.vendor == "AMD" {
            if !backends.contains(&"HIP".to_string()) {
                backends.push("HIP".to_string());
            }
        } else if g.vendor == "Intel" && lower.contains("arc") {
            if !backends.contains(&"ONEAPI".to_string()) {
                backends.push("ONEAPI".to_string());
            }
        }
    }
    backends.push("CPU".to_string());
    backends
}

pub fn calculate_compute_score(
    physical_cores: usize,
    logical_cores: usize,
    total_ram_mb: u64,
    gpus: &[GpuInfo],
) -> u32 {
    let cpu_score = (physical_cores as u32 * 8) + (logical_cores as u32 * 3);
    let ram_bonus = ((total_ram_mb / 1024).min(128) as u32) * 2;
    let mut gpu_score = 0u32;

    for g in gpus {
        let l = g.name.to_lowercase();
        let base = if l.contains("rtx 5090") || l.contains("rtx 4090") {
            2400
        } else if l.contains("rtx 5080") || l.contains("rtx 4080") || l.contains("rtx 5070") {
            1700
        } else if l.contains("rtx 4070") || l.contains("rtx 3090") {
            1350
        } else if l.contains("rtx 4060") || l.contains("rtx 3080") || l.contains("rtx 3070") {
            950
        } else if l.contains("rtx") {
            650
        } else if l.contains("gtx") || l.contains("rx 7900") || l.contains("rx 7800") || l.contains("rx 6900") {
            450
        } else if l.contains("radeon") && !l.contains("graphics") {
            300
        } else if l.contains("arc") {
            350
        } else {
            // Integrated GPU
            40
        };
        let vram_bonus = ((g.vram_mb / 1024).min(48) as u32) * 20;
        gpu_score = gpu_score.saturating_add(base + vram_bonus);
    }

    (cpu_score + ram_bonus + gpu_score).max(25)
}
