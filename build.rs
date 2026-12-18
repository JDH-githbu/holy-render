use std::process::Command;

fn main() {
    let git_hash = Command::new("git")
        .args(["rev-parse", "--short", "HEAD"])
        .output()
        .ok()
        .filter(|o| o.status.success())
        .and_then(|o| String::from_utf8(o.stdout).ok())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "dev".to_string());

    println!("cargo:rustc-env=HOLY_RENDER_GIT_HASH={git_hash}");
    println!(
        "cargo:rustc-env=HOLY_RENDER_TARGET={}",
        std::env::var("TARGET").unwrap_or_else(|_| "unknown".to_string())
    );
    // A release built after tagging must report the commit being packaged.
    for reference in ["HEAD", "packed-refs"] {
        watch_git_path(reference);
    }
    if let Ok(output) = Command::new("git")
        .args(["symbolic-ref", "-q", "HEAD"])
        .output()
    {
        if output.status.success() {
            watch_git_path(String::from_utf8_lossy(&output.stdout).trim());
        }
    }
    println!("cargo:rerun-if-changed=assets/");
    println!("cargo:rerun-if-changed=build.rs");
}
fn watch_git_path(reference: &str) {
    if let Ok(out) = Command::new("git")
        .args(["rev-parse", "--git-path", reference])
        .output()
    {
        let path = String::from_utf8_lossy(&out.stdout);
        if out.status.success() && std::path::Path::new(path.trim()).exists() {
            println!("cargo:rerun-if-changed={}", path.trim());
        }
    }
}
