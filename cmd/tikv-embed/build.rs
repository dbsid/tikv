// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

fn link_cpp(tool: &cc::Tool) {
    let stdlib = if tool.is_like_gnu() {
        "libstdc++.a"
    } else if tool.is_like_clang() {
        "libc++.a"
    } else {
        // Don't link to c++ statically on windows.
        return;
    };
    link_sys_lib(stdlib, tool)
}

fn link_sys_lib(lib: &str, tool: &cc::Tool) {
    let output = tool
        .to_command()
        .arg("--print-file-name")
        .arg(lib)
        .output()
        .unwrap();
    if !output.status.success() || output.stdout.is_empty() {
        // fallback to dynamically
        return;
    }
    let path = match std::str::from_utf8(&output.stdout) {
        Ok(path) => std::path::PathBuf::from(path),
        Err(_) => return,
    };
    if !path.is_absolute() {
        return;
    }
    // remove lib prefix and .a postfix.
    let libname = &lib[3..lib.len() - 2];
    // Get around the issue "the linking modifiers `+bundle` and `+whole-archive`
    // are not compatible with each other when generating rlibs"
    println!(
        "cargo:rustc-link-lib=static:-bundle,+whole-archive={}",
        &libname
    );
    println!(
        "cargo:rustc-link-search=native={}",
        path.parent().unwrap().display()
    );
}

fn rerun_if_git_path_exists(git_rel_path: &str) {
    if let Ok(out) = std::process::Command::new("git")
        .args(["rev-parse", "--git-path", git_rel_path])
        .output()
    {
        if out.status.success() {
            let p = String::from_utf8_lossy(&out.stdout).trim().to_owned();
            if !p.is_empty() && std::path::Path::new(&p).exists() {
                println!("cargo:rerun-if-changed={p}");
            }
        }
    }
}

fn emit_git_hash() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-env-changed=TIKV_BUILD_GIT_HASH");
    if let Some(explicit_hash) = std::env::var("TIKV_BUILD_GIT_HASH")
        .ok()
        .filter(|v| !v.trim().is_empty())
    {
        println!(
            "cargo:rustc-env=TIKV_BUILD_GIT_HASH={}",
            explicit_hash.trim()
        );
        return;
    }

    for git_path in ["HEAD", "packed-refs", "logs/HEAD"] {
        rerun_if_git_path_exists(git_path);
    }
    if let Ok(out) = std::process::Command::new("git")
        .args(["symbolic-ref", "-q", "HEAD"])
        .output()
    {
        if out.status.success() {
            let symref = String::from_utf8_lossy(&out.stdout).trim().to_owned();
            if !symref.is_empty() {
                rerun_if_git_path_exists(&symref);
            }
        }
    }

    let git_hash = std::process::Command::new("git")
        .args(["rev-parse", "HEAD"])
        .output()
        .ok()
        .filter(|o| o.status.success())
        .and_then(|o| String::from_utf8(o.stdout).ok())
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "unknown".to_owned());
    println!("cargo:rustc-env=TIKV_BUILD_GIT_HASH={git_hash}");
}

fn main() {
    println!(
        "cargo:rustc-env=TIKV_BUILD_TIME={}",
        time::OffsetDateTime::now_utc().format("%Y-%m-%d %H:%M:%S")
    );
    let tool = cc::Build::default().get_compiler();
    link_cpp(&tool);
    emit_git_hash();
}
