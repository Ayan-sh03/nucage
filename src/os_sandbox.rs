//! Linux Landlock + seccomp-bpf defense-in-depth OS sandbox.
//!
//! Provides irreversible, kernel-enforced filesystem confinement (Landlock) and
//! syscall filtering (seccomp-bpf) via raw `libc::syscall` / `libc::prctl` calls
//! with zero external sandboxing crates.

use anyhow::Result;
use serde::Serialize;
use std::sync::{Mutex, OnceLock};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OsSandboxMode {
    #[default]
    Auto,
    Strict,
    Off,
}

impl OsSandboxMode {
    pub fn parse(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "auto" => Ok(Self::Auto),
            "strict" => Ok(Self::Strict),
            "off" | "none" | "false" => Ok(Self::Off),
            other => {
                anyhow::bail!("invalid --os-sandbox mode `{other}` (expected auto, strict, or off)")
            }
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct OsSandboxConfig {
    pub mode: OsSandboxMode,
    pub allow_network: bool,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct OsSandboxReport {
    pub enabled: bool,
    pub landlock: String,
    pub seccomp: String,
}

#[derive(Debug, Clone)]
struct AppliedState {
    report: OsSandboxReport,
    landlock_active: bool,
    seccomp_active: bool,
}

static APPLIED: OnceLock<Mutex<Option<AppliedState>>> = OnceLock::new();

fn state_lock() -> &'static Mutex<Option<AppliedState>> {
    APPLIED.get_or_init(|| Mutex::new(None))
}

/// Apply OS-level confinement according to `config`.
///
/// Idempotent once confinement is active: subsequent calls return the recorded
/// [`OsSandboxReport`] without stacking duplicate Landlock rulesets or BPF
/// filters. If `Strict` is requested after an earlier degraded `Auto` call, an
/// error is returned.
pub fn apply(config: &OsSandboxConfig) -> Result<OsSandboxReport> {
    apply_with_rw_dir(config, None)
}

/// Apply OS-level confinement, optionally granting Landlock read-write access
/// ONLY to a single pre-created directory (e.g. HTTP disk cache dir in `Auto` mode).
/// Ignored in `Strict` mode so strict never permits any filesystem writes.
pub fn apply_with_rw_dir(
    config: &OsSandboxConfig,
    allow_rw_dir: Option<&std::path::Path>,
) -> Result<OsSandboxReport> {
    let mut guard = state_lock().lock().unwrap_or_else(|e| e.into_inner());

    if let Some(existing) = guard.as_ref() {
        if existing.report.enabled {
            if config.mode == OsSandboxMode::Strict
                && !(existing.landlock_active && existing.seccomp_active)
            {
                anyhow::bail!(
                    "OS sandbox already applied in degraded state (landlock: {}, seccomp: {}); strict mode requires both",
                    existing.report.landlock,
                    existing.report.seccomp
                );
            }
            return Ok(existing.report.clone());
        }
        if config.mode == OsSandboxMode::Off {
            return Ok(existing.report.clone());
        }
    }

    if config.mode == OsSandboxMode::Off {
        let report = OsSandboxReport {
            enabled: false,
            landlock: "disabled".to_string(),
            seccomp: "disabled".to_string(),
        };
        *guard = Some(AppliedState {
            report: report.clone(),
            landlock_active: false,
            seccomp_active: false,
        });
        return Ok(report);
    }

    let effective_rw_dir = if config.mode == OsSandboxMode::Strict {
        None
    } else {
        allow_rw_dir
    };
    apply_platform(config, effective_rw_dir, &mut guard)
}

/// Return the [`OsSandboxReport`] from the most recent [`apply`] call, if any.
pub fn current_report() -> Option<OsSandboxReport> {
    let guard = state_lock().lock().unwrap_or_else(|e| e.into_inner());
    guard.as_ref().map(|s| s.report.clone())
}

#[cfg(target_os = "linux")]
fn apply_platform(
    config: &OsSandboxConfig,
    allow_rw_dir: Option<&std::path::Path>,
    guard: &mut Option<AppliedState>,
) -> Result<OsSandboxReport> {
    let ll_res = linux::apply_landlock(config.allow_network, allow_rw_dir);
    let sc_res = linux::apply_seccomp();

    let landlock_active = ll_res.is_ok();
    let seccomp_active = sc_res.is_ok();

    let landlock = match &ll_res {
        Ok(desc) => desc.clone(),
        Err(err) => format!("unavailable ({err})"),
    };
    let seccomp = match &sc_res {
        Ok(desc) => desc.clone(),
        Err(err) => format!("unavailable ({err})"),
    };

    let report = OsSandboxReport {
        enabled: landlock_active || seccomp_active,
        landlock,
        seccomp,
    };

    *guard = Some(AppliedState {
        report: report.clone(),
        landlock_active,
        seccomp_active,
    });

    if config.mode == OsSandboxMode::Strict && (!landlock_active || !seccomp_active) {
        anyhow::bail!(
            "OS sandbox strict mode failed (landlock: {}, seccomp: {})",
            report.landlock,
            report.seccomp
        );
    }

    Ok(report)
}

#[cfg(not(target_os = "linux"))]
fn apply_platform(
    config: &OsSandboxConfig,
    _allow_rw_dir: Option<&std::path::Path>,
    guard: &mut Option<AppliedState>,
) -> Result<OsSandboxReport> {
    let report = OsSandboxReport {
        enabled: false,
        landlock: "unsupported (non-linux)".to_string(),
        seccomp: "unsupported (non-linux)".to_string(),
    };

    *guard = Some(AppliedState {
        report: report.clone(),
        landlock_active: false,
        seccomp_active: false,
    });

    if config.mode == OsSandboxMode::Strict {
        anyhow::bail!(
            "OS sandbox strict mode requires Linux (Landlock + seccomp-bpf are unavailable on this OS)"
        );
    }

    Ok(report)
}

#[cfg(target_os = "linux")]
mod linux {
    use anyhow::{Context, Result};
    use std::ffi::CString;
    use std::io;
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};

    // Linux Landlock syscall numbers (identical on x86_64 and aarch64).
    const SYS_LANDLOCK_CREATE_RULESET: libc::c_long = 444;
    const SYS_LANDLOCK_ADD_RULE: libc::c_long = 445;
    const SYS_LANDLOCK_RESTRICT_SELF: libc::c_long = 446;

    const LANDLOCK_CREATE_RULESET_VERSION: u32 = 1 << 0;
    const LANDLOCK_RULE_PATH_BENEATH: u32 = 1;

    // Landlock filesystem access rights.
    const LANDLOCK_ACCESS_FS_EXECUTE: u64 = 1 << 0;
    const LANDLOCK_ACCESS_FS_WRITE_FILE: u64 = 1 << 1;
    const LANDLOCK_ACCESS_FS_READ_FILE: u64 = 1 << 2;
    const LANDLOCK_ACCESS_FS_READ_DIR: u64 = 1 << 3;
    const LANDLOCK_ACCESS_FS_REMOVE_DIR: u64 = 1 << 4;
    const LANDLOCK_ACCESS_FS_REMOVE_FILE: u64 = 1 << 5;
    const LANDLOCK_ACCESS_FS_MAKE_CHAR: u64 = 1 << 6;
    const LANDLOCK_ACCESS_FS_MAKE_DIR: u64 = 1 << 7;
    const LANDLOCK_ACCESS_FS_MAKE_REG: u64 = 1 << 8;
    const LANDLOCK_ACCESS_FS_MAKE_SOCK: u64 = 1 << 9;
    const LANDLOCK_ACCESS_FS_MAKE_FIFO: u64 = 1 << 10;
    const LANDLOCK_ACCESS_FS_MAKE_BLOCK: u64 = 1 << 11;
    const LANDLOCK_ACCESS_FS_MAKE_SYM: u64 = 1 << 12;
    const LANDLOCK_ACCESS_FS_REFER: u64 = 1 << 13; // ABI v2
    const LANDLOCK_ACCESS_FS_TRUNCATE: u64 = 1 << 14; // ABI v3
    const LANDLOCK_ACCESS_FS_IOCTL_DEV: u64 = 1 << 15; // ABI v5

    const LANDLOCK_ACCESS_FS_ABI_V1: u64 = LANDLOCK_ACCESS_FS_EXECUTE
        | LANDLOCK_ACCESS_FS_WRITE_FILE
        | LANDLOCK_ACCESS_FS_READ_FILE
        | LANDLOCK_ACCESS_FS_READ_DIR
        | LANDLOCK_ACCESS_FS_REMOVE_DIR
        | LANDLOCK_ACCESS_FS_REMOVE_FILE
        | LANDLOCK_ACCESS_FS_MAKE_CHAR
        | LANDLOCK_ACCESS_FS_MAKE_DIR
        | LANDLOCK_ACCESS_FS_MAKE_REG
        | LANDLOCK_ACCESS_FS_MAKE_SOCK
        | LANDLOCK_ACCESS_FS_MAKE_FIFO
        | LANDLOCK_ACCESS_FS_MAKE_BLOCK
        | LANDLOCK_ACCESS_FS_MAKE_SYM;

    /// Minimal read-only paths allowed ONLY when `allow_network == true`:
    /// `(path, allow_execute_for_dlopen)`.
    const NET_MINIMAL_PATHS: &[(&str, bool)] = &[
        ("/etc/resolv.conf", false),
        ("/etc/hosts", false),
        ("/etc/nsswitch.conf", false),
        ("/etc/gai.conf", false),
        ("/etc/ssl", false),
        ("/etc/ca-certificates", false),
        ("/usr/share/ca-certificates", false),
        ("/lib", true),
        ("/lib64", true),
        ("/usr/lib", true),
        ("/usr/lib64", true),
    ];

    #[repr(C)]
    struct LandlockRulesetAttr {
        handled_access_fs: u64,
    }

    #[repr(C, packed)]
    struct LandlockPathBeneathAttr {
        allowed_access: u64,
        parent_fd: i32,
    }

    fn handled_access_fs_for_abi(abi: i64) -> u64 {
        let mut mask = LANDLOCK_ACCESS_FS_ABI_V1;
        if abi >= 2 {
            mask |= LANDLOCK_ACCESS_FS_REFER;
        }
        if abi >= 3 {
            mask |= LANDLOCK_ACCESS_FS_TRUNCATE;
        }
        if abi >= 5 {
            mask |= LANDLOCK_ACCESS_FS_IOCTL_DEV;
        }
        mask
    }

    fn set_no_new_privs() -> Result<()> {
        let rc = unsafe { libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) };
        if rc != 0 {
            let err = io::Error::last_os_error();
            anyhow::bail!("prctl(PR_SET_NO_NEW_PRIVS) failed: {err}");
        }
        Ok(())
    }

    pub fn apply_landlock(
        allow_network: bool,
        allow_rw_dir: Option<&std::path::Path>,
    ) -> Result<String> {
        let abi = unsafe {
            libc::syscall(
                SYS_LANDLOCK_CREATE_RULESET,
                std::ptr::null::<libc::c_void>(),
                0usize,
                LANDLOCK_CREATE_RULESET_VERSION,
            )
        };
        if abi < 0 {
            let err = io::Error::last_os_error();
            anyhow::bail!("landlock_create_ruleset(VERSION) failed: {err}");
        }
        if abi == 0 {
            anyhow::bail!("landlock_create_ruleset(VERSION) returned unsupported ABI 0");
        }

        let handled_access_fs = handled_access_fs_for_abi(abi as i64);
        let ruleset_attr = LandlockRulesetAttr { handled_access_fs };

        let ruleset_raw = unsafe {
            libc::syscall(
                SYS_LANDLOCK_CREATE_RULESET,
                &ruleset_attr as *const LandlockRulesetAttr,
                std::mem::size_of::<LandlockRulesetAttr>(),
                0u32,
            )
        };
        if ruleset_raw < 0 {
            let err = io::Error::last_os_error();
            anyhow::bail!("landlock_create_ruleset failed: {err}");
        }
        let ruleset_fd = unsafe { OwnedFd::from_raw_fd(ruleset_raw as RawFd) };

        let mut rules_added = 0usize;
        if allow_network {
            for &(path, allow_exec) in NET_MINIMAL_PATHS {
                if add_readonly_path_rule(&ruleset_fd, path, allow_exec, handled_access_fs)? {
                    rules_added += 1;
                }
            }
        }
        let mut rw_cache_allowed = false;
        if let Some(dir) = allow_rw_dir {
            if let Some(path_str) = dir.to_str() {
                if add_readwrite_dir_rule(&ruleset_fd, path_str, handled_access_fs)? {
                    rules_added += 1;
                    rw_cache_allowed = true;
                }
            }
        }

        set_no_new_privs()?;

        let rc = unsafe { libc::syscall(SYS_LANDLOCK_RESTRICT_SELF, ruleset_fd.as_raw_fd(), 0u32) };
        if rc != 0 {
            let err = io::Error::last_os_error();
            anyhow::bail!("landlock_restrict_self failed: {err}");
        }

        // Explicitly close the ruleset fd before returning.
        drop(ruleset_fd);

        let scope = match (allow_network, rw_cache_allowed) {
            (true, true) => format!("fs=net-minimal+cache-rw, rules={rules_added}"),
            (true, false) => format!("fs=net-minimal, rules={rules_added}"),
            (false, true) => format!("fs=cache-rw, rules={rules_added}"),
            (false, false) => "fs=none".to_string(),
        };
        Ok(format!("enforced (abi v{abi}, {scope})"))
    }

    fn add_readwrite_dir_rule(
        ruleset_fd: &OwnedFd,
        path: &str,
        handled_access_fs: u64,
    ) -> Result<bool> {
        let c_path = CString::new(path).with_context(|| format!("invalid path `{path}`"))?;
        let raw_fd = unsafe { libc::open(c_path.as_ptr(), libc::O_PATH | libc::O_CLOEXEC) };
        if raw_fd < 0 {
            let err = io::Error::last_os_error();
            return match err.raw_os_error() {
                Some(libc::ENOENT | libc::ENOTDIR | libc::ELOOP | libc::EACCES) => Ok(false),
                _ => anyhow::bail!("open(O_PATH) `{path}` failed: {err}"),
            };
        }
        let path_fd = unsafe { OwnedFd::from_raw_fd(raw_fd) };
        let mut stat_buf: libc::stat = unsafe { std::mem::zeroed() };
        if unsafe { libc::fstat(path_fd.as_raw_fd(), &mut stat_buf) } != 0 {
            let err = io::Error::last_os_error();
            anyhow::bail!("fstat `{path}` failed: {err}");
        }
        if (stat_buf.st_mode & libc::S_IFMT) != libc::S_IFDIR {
            return Ok(false);
        }
        let allowed_access = (LANDLOCK_ACCESS_FS_READ_FILE
            | LANDLOCK_ACCESS_FS_READ_DIR
            | LANDLOCK_ACCESS_FS_WRITE_FILE
            | LANDLOCK_ACCESS_FS_REMOVE_FILE
            | LANDLOCK_ACCESS_FS_MAKE_REG
            | LANDLOCK_ACCESS_FS_TRUNCATE
            | LANDLOCK_ACCESS_FS_REFER)
            & handled_access_fs;
        let attr = LandlockPathBeneathAttr {
            allowed_access,
            parent_fd: path_fd.as_raw_fd(),
        };
        let rc = unsafe {
            libc::syscall(
                SYS_LANDLOCK_ADD_RULE,
                ruleset_fd.as_raw_fd(),
                LANDLOCK_RULE_PATH_BENEATH,
                &attr as *const LandlockPathBeneathAttr,
                0u32,
            )
        };
        if rc != 0 {
            let err = io::Error::last_os_error();
            anyhow::bail!("landlock_add_rule rw dir `{path}` failed: {err}");
        }
        Ok(true)
    }

    fn add_readonly_path_rule(
        ruleset_fd: &OwnedFd,
        path: &str,
        allow_exec: bool,
        handled_access_fs: u64,
    ) -> Result<bool> {
        let c_path = CString::new(path).with_context(|| format!("invalid path `{path}`"))?;
        // Open without O_NOFOLLOW so symlinks (e.g. /etc/resolv.conf -> /mnt/wsl/resolv.conf
        // or /lib -> /usr/lib) resolve to their real target inode for Landlock matching.
        let raw_fd = unsafe { libc::open(c_path.as_ptr(), libc::O_PATH | libc::O_CLOEXEC) };
        if raw_fd < 0 {
            let err = io::Error::last_os_error();
            return match err.raw_os_error() {
                Some(libc::ENOENT | libc::ENOTDIR | libc::ELOOP | libc::EACCES) => Ok(false),
                _ => anyhow::bail!("open(O_PATH) `{path}` failed: {err}"),
            };
        }
        let path_fd = unsafe { OwnedFd::from_raw_fd(raw_fd) };

        let mut stat_buf: libc::stat = unsafe { std::mem::zeroed() };
        let fstat_rc = unsafe { libc::fstat(path_fd.as_raw_fd(), &mut stat_buf) };
        if fstat_rc != 0 {
            let err = io::Error::last_os_error();
            anyhow::bail!("fstat `{path}` failed: {err}");
        }

        let is_dir = (stat_buf.st_mode & libc::S_IFMT) == libc::S_IFDIR;
        let mut allowed_access = LANDLOCK_ACCESS_FS_READ_FILE;
        if is_dir {
            allowed_access |= LANDLOCK_ACCESS_FS_READ_DIR;
        }
        if allow_exec {
            allowed_access |= LANDLOCK_ACCESS_FS_EXECUTE;
        }
        allowed_access &= handled_access_fs;

        let path_attr = LandlockPathBeneathAttr {
            allowed_access,
            parent_fd: path_fd.as_raw_fd(),
        };

        let rc = unsafe {
            libc::syscall(
                SYS_LANDLOCK_ADD_RULE,
                ruleset_fd.as_raw_fd(),
                LANDLOCK_RULE_PATH_BENEATH,
                &path_attr as *const LandlockPathBeneathAttr,
                0u32,
            )
        };
        if rc != 0 {
            let err = io::Error::last_os_error();
            anyhow::bail!("landlock_add_rule `{path}` failed: {err}");
        }

        Ok(true)
    }

    // Classic BPF (cBPF) opcodes and seccomp_data offsets.
    const BPF_LD_W_ABS: u16 = (libc::BPF_LD | libc::BPF_W | libc::BPF_ABS) as u16;
    const BPF_JMP_JEQ_K: u16 = (libc::BPF_JMP | libc::BPF_JEQ | libc::BPF_K) as u16;
    const BPF_RET_K: u16 = (libc::BPF_RET | libc::BPF_K) as u16;

    const OFFSET_SECCOMP_DATA_NR: u32 = 0;
    const OFFSET_SECCOMP_DATA_ARCH: u32 = 4;

    const SECCOMP_RET_KILL_THREAD: u32 = 0x0000_0000;
    const SECCOMP_RET_ERRNO: u32 = 0x0005_0000;
    const SECCOMP_RET_ALLOW: u32 = 0x7fff_0000;

    #[cfg(target_arch = "x86_64")]
    const EXPECTED_AUDIT_ARCH: u32 = 0xC000_003E; // AUDIT_ARCH_X86_64
    #[cfg(target_arch = "x86_64")]
    const ARCH_NAME: &str = "x86_64";

    #[cfg(target_arch = "aarch64")]
    const EXPECTED_AUDIT_ARCH: u32 = 0xC000_00B7; // AUDIT_ARCH_AARCH64
    #[cfg(target_arch = "aarch64")]
    const ARCH_NAME: &str = "aarch64";

    #[cfg(target_arch = "x86_64")]
    const DENIED_SYSCALLS: &[u32] = &[
        libc::SYS_execve as u32,
        libc::SYS_execveat as u32,
        libc::SYS_fork as u32,
        libc::SYS_vfork as u32,
        libc::SYS_ptrace as u32,
        libc::SYS_mount as u32,
        libc::SYS_umount2 as u32,
        libc::SYS_chroot as u32,
        libc::SYS_pivot_root as u32,
        libc::SYS_unshare as u32,
        libc::SYS_setns as u32,
        libc::SYS_kexec_load as u32,
        libc::SYS_kexec_file_load as u32,
        libc::SYS_bpf as u32,
        libc::SYS_userfaultfd as u32,
        libc::SYS_io_uring_setup as u32,
        libc::SYS_init_module as u32,
        libc::SYS_finit_module as u32,
        libc::SYS_delete_module as u32,
        libc::SYS_reboot as u32,
        libc::SYS_swapon as u32,
        libc::SYS_swapoff as u32,
        libc::SYS_setuid as u32,
        libc::SYS_setgid as u32,
        libc::SYS_setreuid as u32,
        libc::SYS_setregid as u32,
        libc::SYS_setresuid as u32,
        libc::SYS_setresgid as u32,
        libc::SYS_keyctl as u32,
        libc::SYS_add_key as u32,
        libc::SYS_request_key as u32,
        libc::SYS_perf_event_open as u32,
        libc::SYS_process_vm_readv as u32,
        libc::SYS_process_vm_writev as u32,
    ];

    #[cfg(target_arch = "aarch64")]
    const DENIED_SYSCALLS: &[u32] = &[
        libc::SYS_execve as u32,
        libc::SYS_execveat as u32,
        // Note: aarch64 Linux ABI does not define legacy `fork` or `vfork` syscalls.
        libc::SYS_ptrace as u32,
        libc::SYS_mount as u32,
        libc::SYS_umount2 as u32,
        libc::SYS_chroot as u32,
        libc::SYS_pivot_root as u32,
        libc::SYS_unshare as u32,
        libc::SYS_setns as u32,
        libc::SYS_kexec_load as u32,
        libc::SYS_kexec_file_load as u32,
        libc::SYS_bpf as u32,
        libc::SYS_userfaultfd as u32,
        libc::SYS_io_uring_setup as u32,
        libc::SYS_init_module as u32,
        libc::SYS_finit_module as u32,
        libc::SYS_delete_module as u32,
        libc::SYS_reboot as u32,
        libc::SYS_swapon as u32,
        libc::SYS_swapoff as u32,
        libc::SYS_setuid as u32,
        libc::SYS_setgid as u32,
        libc::SYS_setreuid as u32,
        libc::SYS_setregid as u32,
        libc::SYS_setresuid as u32,
        libc::SYS_setresgid as u32,
        libc::SYS_keyctl as u32,
        libc::SYS_add_key as u32,
        libc::SYS_request_key as u32,
        libc::SYS_perf_event_open as u32,
        libc::SYS_process_vm_readv as u32,
        libc::SYS_process_vm_writev as u32,
    ];

    #[cfg(any(target_arch = "x86_64", target_arch = "aarch64"))]
    pub fn apply_seccomp() -> Result<String> {
        // Ensure jump offsets fit in BPF's 8-bit `jt` field.
        debug_assert!(DENIED_SYSCALLS.len() <= u8::MAX as usize);

        let mut filter = Vec::with_capacity(DENIED_SYSCALLS.len() + 6);

        // [0] Load seccomp_data.arch
        filter.push(libc::sock_filter {
            code: BPF_LD_W_ABS,
            jt: 0,
            jf: 0,
            k: OFFSET_SECCOMP_DATA_ARCH,
        });
        // [1] If arch == EXPECTED_AUDIT_ARCH, skip kill instruction [2] -> jump to [3]
        filter.push(libc::sock_filter {
            code: BPF_JMP_JEQ_K,
            jt: 1,
            jf: 0,
            k: EXPECTED_AUDIT_ARCH,
        });
        // [2] Arch mismatch -> kill thread immediately (blocks compat ABI bypass)
        filter.push(libc::sock_filter {
            code: BPF_RET_K,
            jt: 0,
            jf: 0,
            k: SECCOMP_RET_KILL_THREAD,
        });
        // [3] Load seccomp_data.nr
        filter.push(libc::sock_filter {
            code: BPF_LD_W_ABS,
            jt: 0,
            jf: 0,
            k: OFFSET_SECCOMP_DATA_NR,
        });

        // [4 .. 4 + N] Compare against each denied syscall; on match jump to final EPERM ret.
        let total = DENIED_SYSCALLS.len();
        for (idx, &nr) in DENIED_SYSCALLS.iter().enumerate() {
            let jump_to_eperm = (total - idx) as u8;
            filter.push(libc::sock_filter {
                code: BPF_JMP_JEQ_K,
                jt: jump_to_eperm,
                jf: 0,
                k: nr,
            });
        }

        // [4 + N] Default action: allow normal syscalls (threads, sockets, futex, mmap, I/O).
        filter.push(libc::sock_filter {
            code: BPF_RET_K,
            jt: 0,
            jf: 0,
            k: SECCOMP_RET_ALLOW,
        });
        // [4 + N + 1] Denied action: return EPERM.
        filter.push(libc::sock_filter {
            code: BPF_RET_K,
            jt: 0,
            jf: 0,
            k: SECCOMP_RET_ERRNO | (libc::EPERM as u32),
        });

        set_no_new_privs()?;

        let prog = libc::sock_fprog {
            len: filter.len() as u16,
            filter: filter.as_mut_ptr(),
        };

        let rc = unsafe {
            libc::prctl(
                libc::PR_SET_SECCOMP,
                libc::SECCOMP_MODE_FILTER,
                &prog as *const libc::sock_fprog,
            )
        };
        if rc != 0 {
            let err = io::Error::last_os_error();
            anyhow::bail!("prctl(PR_SET_SECCOMP, SECCOMP_MODE_FILTER) failed: {err}");
        }

        Ok(format!(
            "enforced (arch={ARCH_NAME}, denied={total} syscalls)"
        ))
    }

    #[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
    pub fn apply_seccomp() -> Result<String> {
        anyhow::bail!("seccomp-bpf filter unsupported on this CPU architecture")
    }
}
