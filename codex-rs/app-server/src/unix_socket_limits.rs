//! File descriptor limits for long-lived Unix-socket app servers.

use std::io;

const NOFILE_LIMIT: libc::rlim_t = 4096;
#[cfg(target_os = "linux")]
const LEGACY_LINUX_SOFT_LIMIT: libc::rlim_t = 1024;

pub(crate) enum NofileLimitPolicy {
    ManagedDaemon,
    #[cfg(target_os = "linux")]
    DefaultControlSocket,
}

pub(crate) fn raise_nofile_limit(policy: NofileLimitPolicy) -> io::Result<()> {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: getrlimit initializes the stack-owned resource-limit structure.
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &raw mut limit) } == -1 {
        return Err(io::Error::last_os_error());
    }
    let target = match policy {
        NofileLimitPolicy::ManagedDaemon => NOFILE_LIMIT,
        #[cfg(target_os = "linux")]
        NofileLimitPolicy::DefaultControlSocket if limit.rlim_cur == LEGACY_LINUX_SOFT_LIMIT => {
            NOFILE_LIMIT
        }
        #[cfg(target_os = "linux")]
        NofileLimitPolicy::DefaultControlSocket => return Ok(()),
    }
    .min(limit.rlim_max);
    if target <= limit.rlim_cur {
        return Ok(());
    }
    limit.rlim_cur = target;
    // SAFETY: the requested soft limit does not exceed the inherited hard limit.
    if unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &limit) } == -1 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}
