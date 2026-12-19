use nucage::os_sandbox::{self, OsSandboxConfig, OsSandboxMode};
use std::io::ErrorKind;
use std::path::Path;
use std::process::Command;

const CHILD_ENV: &str = "NUCAGE_OS_SANDBOX_CHILD";

fn run_in_child(test_name: &str) {
    let exe = std::env::current_exe().expect("current_exe");
    let output = Command::new(exe)
        .arg("--exact")
        .arg(test_name)
        .arg("--nocapture")
        .env(CHILD_ENV, "1")
        .output()
        .expect("spawn child test process");

    if !output.status.success() {
        panic!(
            "child test `{test_name}` failed (status: {:?})\n--- stdout ---\n{}\n--- stderr ---\n{}",
            output.status,
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr),
        );
    }
}

fn is_child() -> bool {
    std::env::var_os(CHILD_ENV).as_deref() == Some(std::ffi::OsStr::new("1"))
}

#[test]
fn parse_os_sandbox_modes() {
    assert_eq!(OsSandboxMode::parse("auto").unwrap(), OsSandboxMode::Auto);
    assert_eq!(OsSandboxMode::parse(" AUTO ").unwrap(), OsSandboxMode::Auto);
    assert_eq!(
        OsSandboxMode::parse("strict").unwrap(),
        OsSandboxMode::Strict
    );
    assert_eq!(OsSandboxMode::parse("off").unwrap(), OsSandboxMode::Off);
    assert_eq!(OsSandboxMode::parse("none").unwrap(), OsSandboxMode::Off);
    assert_eq!(OsSandboxMode::parse("FALSE").unwrap(), OsSandboxMode::Off);
    assert!(OsSandboxMode::parse("bogus").is_err());
}

#[test]
fn off_mode_reports_disabled_and_does_not_restrict() {
    if !is_child() {
        run_in_child("off_mode_reports_disabled_and_does_not_restrict");
        return;
    }

    assert!(os_sandbox::current_report().is_none());

    let report = os_sandbox::apply(&OsSandboxConfig {
        mode: OsSandboxMode::Off,
        allow_network: false,
    })
    .expect("apply Off");

    assert!(!report.enabled);
    assert_eq!(report.landlock, "disabled");
    assert_eq!(report.seccomp, "disabled");

    let current = os_sandbox::current_report().expect("current_report after Off");
    assert!(!current.enabled);
    assert_eq!(current.landlock, "disabled");
    assert_eq!(current.seccomp, "disabled");

    // Filesystem reads and process spawning must remain unrestricted.
    let cargo_toml = format!("{}/Cargo.toml", env!("CARGO_MANIFEST_DIR"));
    let content = std::fs::read_to_string(&cargo_toml).expect("read Cargo.toml when Off");
    assert!(content.contains("nucage"));

    #[cfg(target_os = "linux")]
    {
        let status = Command::new("/bin/sh")
            .arg("-c")
            .arg("true")
            .status()
            .expect("spawn /bin/sh when Off");
        assert!(status.success());
    }
}

#[cfg(target_os = "linux")]
#[test]
fn strict_no_network_blocks_fs_and_execve() {
    if !is_child() {
        run_in_child("strict_no_network_blocks_fs_and_execve");
        return;
    }

    let report = os_sandbox::apply(&OsSandboxConfig {
        mode: OsSandboxMode::Strict,
        allow_network: false,
    })
    .expect("apply Strict (allow_network=false)");

    assert!(report.enabled, "expected sandbox enabled: {report:?}");
    assert!(
        report.landlock.starts_with("enforced (abi v") && report.landlock.contains("fs=none"),
        "unexpected landlock report: {}",
        report.landlock
    );
    assert!(
        report.seccomp.starts_with("enforced (arch="),
        "unexpected seccomp report: {}",
        report.seccomp
    );

    // Idempotency: second call returns the same report without error.
    let report2 = os_sandbox::apply(&OsSandboxConfig {
        mode: OsSandboxMode::Strict,
        allow_network: false,
    })
    .expect("idempotent second apply");
    assert_eq!(report2.enabled, report.enabled);
    assert_eq!(report2.landlock, report.landlock);
    assert_eq!(report2.seccomp, report.seccomp);

    let current = os_sandbox::current_report().expect("current_report");
    assert_eq!(current.landlock, report.landlock);
    assert_eq!(current.seccomp, report.seccomp);

    // 1) Reading /etc/passwd must fail with EACCES (PermissionDenied) via Landlock.
    let read_err =
        std::fs::read_to_string("/etc/passwd").expect_err("expected /etc/passwd read to be denied");
    assert_eq!(
        read_err.kind(),
        ErrorKind::PermissionDenied,
        "expected PermissionDenied reading /etc/passwd, got {read_err:?}"
    );
    assert_eq!(read_err.raw_os_error(), Some(libc::EACCES));

    // 2) Writing to /tmp must fail with EACCES (PermissionDenied) via Landlock.
    let tmp_path = format!("/tmp/nucage_os_sandbox_denied_{}.tmp", std::process::id());
    let write_err =
        std::fs::write(&tmp_path, b"blocked").expect_err("expected /tmp write to be denied");
    assert_eq!(
        write_err.kind(),
        ErrorKind::PermissionDenied,
        "expected PermissionDenied writing {tmp_path}, got {write_err:?}"
    );
    assert_eq!(write_err.raw_os_error(), Some(libc::EACCES));

    // 3) Spawning /bin/sh (execve) must fail with EPERM (PermissionDenied) via seccomp-bpf.
    let exec_err = Command::new("/bin/sh")
        .arg("-c")
        .arg("echo escaped")
        .status()
        .expect_err("expected /bin/sh spawn to be denied");
    assert_eq!(
        exec_err.kind(),
        ErrorKind::PermissionDenied,
        "expected PermissionDenied spawning /bin/sh, got {exec_err:?}"
    );
    assert_eq!(exec_err.raw_os_error(), Some(libc::EPERM));

    // 4) Direct dangerous syscalls (execve, fork, ptrace, unshare, io_uring_setup) must return EPERM via seccomp.
    unsafe {
        let bin_sh = std::ffi::CString::new("/bin/sh").unwrap();
        let argv = [bin_sh.as_ptr(), std::ptr::null()];
        let envp = [std::ptr::null::<libc::c_char>()];
        let rc = libc::syscall(
            libc::SYS_execve,
            bin_sh.as_ptr(),
            argv.as_ptr(),
            envp.as_ptr(),
        );
        assert_eq!(rc, -1);
        assert_eq!(
            std::io::Error::last_os_error().raw_os_error(),
            Some(libc::EPERM)
        );

        #[cfg(target_arch = "x86_64")]
        {
            let rc = libc::syscall(libc::SYS_fork);
            assert_eq!(rc, -1);
            assert_eq!(
                std::io::Error::last_os_error().raw_os_error(),
                Some(libc::EPERM)
            );
        }

        let rc = libc::syscall(libc::SYS_ptrace, libc::PTRACE_TRACEME, 0, 0, 0);
        assert_eq!(rc, -1);
        assert_eq!(
            std::io::Error::last_os_error().raw_os_error(),
            Some(libc::EPERM)
        );

        let rc = libc::syscall(libc::SYS_unshare, libc::CLONE_NEWUSER);
        assert_eq!(rc, -1);
        assert_eq!(
            std::io::Error::last_os_error().raw_os_error(),
            Some(libc::EPERM)
        );

        let rc = libc::syscall(libc::SYS_io_uring_setup, 1u32, std::ptr::null_mut::<u8>());
        assert_eq!(rc, -1);
        assert_eq!(
            std::io::Error::last_os_error().raw_os_error(),
            Some(libc::EPERM)
        );
    }

    // 5) Calling Off after Strict must stay enforced (cannot un-sandbox kernel confinement).
    let after_off = os_sandbox::apply(&OsSandboxConfig {
        mode: OsSandboxMode::Off,
        allow_network: false,
    })
    .expect("Off after Strict stays idempotent");
    assert!(after_off.enabled);
    assert_eq!(after_off.landlock, report.landlock);
    assert_eq!(after_off.seccomp, report.seccomp);

    // 6) Normal thread creation (clone/clone3 + futex) must remain allowed for Tokio/Rayon.
    let joined = std::thread::spawn(|| 21 * 2)
        .join()
        .expect("worker thread under sandbox");
    assert_eq!(joined, 42);
}

#[cfg(target_os = "linux")]
#[test]
fn strict_allow_network_allows_resolver_only_and_blocks_rest() {
    if !is_child() {
        run_in_child("strict_allow_network_allows_resolver_only_and_blocks_rest");
        return;
    }

    let resolv_exists_before = Path::new("/etc/resolv.conf").exists();
    let cargo_toml = format!("{}/Cargo.toml", env!("CARGO_MANIFEST_DIR"));

    let report = os_sandbox::apply(&OsSandboxConfig {
        mode: OsSandboxMode::Strict,
        allow_network: true,
    })
    .expect("apply Strict (allow_network=true)");

    assert!(report.enabled, "expected sandbox enabled: {report:?}");
    assert!(
        report.landlock.starts_with("enforced (abi v")
            && report.landlock.contains("fs=net-minimal"),
        "unexpected landlock report: {}",
        report.landlock
    );
    assert!(
        report.seccomp.starts_with("enforced (arch="),
        "unexpected seccomp report: {}",
        report.seccomp
    );

    // 1) Reading /etc/resolv.conf and listing /etc/ssl (if present) must succeed under allow_network=true.
    if resolv_exists_before {
        let resolv = std::fs::read_to_string("/etc/resolv.conf")
            .expect("reading /etc/resolv.conf should work when allow_network=true");
        assert!(
            !resolv.is_empty(),
            "expected non-empty /etc/resolv.conf content"
        );
    }
    if Path::new("/etc/ssl").is_dir() {
        let entries: Vec<_> = std::fs::read_dir("/etc/ssl")
            .expect("listing /etc/ssl should work when allow_network=true")
            .collect();
        assert!(!entries.is_empty());
    }
    // Listing /tmp must still fail with EACCES.
    let tmp_dir_err =
        std::fs::read_dir("/tmp").expect_err("expected /tmp directory listing to be denied");
    assert_eq!(tmp_dir_err.kind(), ErrorKind::PermissionDenied);
    assert_eq!(tmp_dir_err.raw_os_error(), Some(libc::EACCES));

    // 2) Reading /etc/passwd must still fail with EACCES.
    let passwd_err =
        std::fs::read_to_string("/etc/passwd").expect_err("expected /etc/passwd read to be denied");
    assert_eq!(passwd_err.kind(), ErrorKind::PermissionDenied);
    assert_eq!(passwd_err.raw_os_error(), Some(libc::EACCES));

    // 3) Reading workspace Cargo.toml must fail with EACCES.
    let cargo_err = std::fs::read_to_string(&cargo_toml)
        .expect_err("expected workspace Cargo.toml read to be denied");
    assert_eq!(cargo_err.kind(), ErrorKind::PermissionDenied);
    assert_eq!(cargo_err.raw_os_error(), Some(libc::EACCES));

    // 4) Writing to /tmp must fail with EACCES.
    let tmp_path = format!(
        "/tmp/nucage_os_sandbox_net_denied_{}.tmp",
        std::process::id()
    );
    let write_err =
        std::fs::write(&tmp_path, b"blocked").expect_err("expected /tmp write to be denied");
    assert_eq!(write_err.kind(), ErrorKind::PermissionDenied);
    assert_eq!(write_err.raw_os_error(), Some(libc::EACCES));

    // 5) Writing to an allowed read-only path (/etc/resolv.conf) must also fail with EACCES.
    if resolv_exists_before {
        let ro_write_err = std::fs::OpenOptions::new()
            .write(true)
            .open("/etc/resolv.conf")
            .expect_err("expected write open on /etc/resolv.conf to be denied");
        assert_eq!(ro_write_err.kind(), ErrorKind::PermissionDenied);
        assert_eq!(ro_write_err.raw_os_error(), Some(libc::EACCES));
    }

    // 6) execve (/bin/sh) must fail with EPERM via seccomp-bpf.
    let exec_err = Command::new("/bin/sh")
        .arg("-c")
        .arg("echo escaped")
        .status()
        .expect_err("expected /bin/sh spawn to be denied");
    assert_eq!(exec_err.kind(), ErrorKind::PermissionDenied);
    assert_eq!(exec_err.raw_os_error(), Some(libc::EPERM));
}

#[cfg(target_os = "linux")]
#[test]
fn auto_mode_enforces_on_supported_linux_kernel() {
    if !is_child() {
        run_in_child("auto_mode_enforces_on_supported_linux_kernel");
        return;
    }

    let report = os_sandbox::apply(&OsSandboxConfig {
        mode: OsSandboxMode::Auto,
        allow_network: false,
    })
    .expect("apply Auto");

    assert!(report.enabled);
    assert!(report.landlock.starts_with("enforced (abi v"));
    assert!(report.seccomp.starts_with("enforced (arch="));

    let err = std::fs::read_to_string("/etc/passwd").expect_err("denied under Auto");
    assert_eq!(err.kind(), ErrorKind::PermissionDenied);
}
