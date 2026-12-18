//! Impose the ceiling on the entire worker, including native allocations and
//! mappings outside DuckDB's buffer pool. Never change the host's limits.

use std::io;

// Leave space below the 8 GiB request ceiling for the bounded transport,
// public reply and request bookkeeping in the serving process.
pub(super) const MAX_BYTES: u64 = 7 * 1024 * 1024 * 1024;

#[cfg(target_os = "macos")]
pub(super) fn memory() -> io::Result<libc::proc_taskinfo> {
    let mut info = std::mem::MaybeUninit::<libc::proc_taskinfo>::uninit();
    let size = size_of::<libc::proc_taskinfo>() as libc::c_int;
    // SAFETY: proc_pidinfo initializes the entire out-parameter on success.
    unsafe {
        let written = libc::proc_pidinfo(
            libc::getpid(),
            libc::PROC_PIDTASKINFO,
            /*arg*/ 0,
            info.as_mut_ptr().cast(),
            size,
        );
        if written != size {
            return Err(io::Error::last_os_error());
        }
        Ok(info.assume_init())
    }
}

#[cfg(unix)]
pub(super) fn enforce() -> io::Result<()> {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: getrlimit and setrlimit take a pointer to a live, initialized
    // rlimit. This is the child before starting its first thread.
    unsafe {
        if libc::getrlimit(libc::RLIMIT_AS, &mut limit) != 0 {
            return Err(io::Error::last_os_error());
        }
        #[cfg(not(target_os = "macos"))]
        let bytes = libc::rlim_t::try_from(MAX_BYTES).unwrap_or(libc::rlim_t::MAX);
        // Darwin can reserve a large shared address range before main. Bound
        // additional mappings and also monitor resident bytes independently.
        #[cfg(target_os = "macos")]
        let bytes = {
            let current = memory()?;
            let remaining = MAX_BYTES
                .checked_sub(current.pti_resident_size)
                .ok_or(io::ErrorKind::OutOfMemory)?;
            current.pti_virtual_size.saturating_add(remaining)
        };
        let bytes = bytes.min(limit.rlim_cur).min(limit.rlim_max);
        let limit = libc::rlimit {
            rlim_cur: bytes,
            rlim_max: bytes,
        };
        if libc::setrlimit(libc::RLIMIT_AS, &limit) != 0 {
            return Err(io::Error::last_os_error());
        }
        let core = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        if libc::setrlimit(libc::RLIMIT_CORE, &core) != 0 {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(())
}

#[cfg(windows)]
pub(super) fn enforce() -> io::Result<()> {
    use windows_sys::Win32::Foundation::CloseHandle;
    use windows_sys::Win32::System::JobObjects::AssignProcessToJobObject;
    use windows_sys::Win32::System::JobObjects::CreateJobObjectW;
    use windows_sys::Win32::System::JobObjects::JOB_OBJECT_LIMIT_PROCESS_MEMORY;
    use windows_sys::Win32::System::JobObjects::JOBOBJECT_EXTENDED_LIMIT_INFORMATION;
    use windows_sys::Win32::System::JobObjects::JobObjectExtendedLimitInformation;
    use windows_sys::Win32::System::JobObjects::SetInformationJobObject;
    use windows_sys::Win32::System::Threading::GetCurrentProcess;

    let mut limits = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
    limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_PROCESS_MEMORY;
    limits.ProcessMemoryLimit = usize::try_from(MAX_BYTES).unwrap_or(usize::MAX);
    // SAFETY: the unnamed job handle is owned here, the structure is live and
    // initialized, and the pseudo-handle always names this child process.
    unsafe {
        let job = CreateJobObjectW(std::ptr::null(), std::ptr::null());
        if job.is_null() {
            return Err(io::Error::last_os_error());
        }
        let configured = SetInformationJobObject(
            job,
            JobObjectExtendedLimitInformation,
            (&raw const limits).cast(),
            size_of_val(&limits) as u32,
        ) != 0
            && AssignProcessToJobObject(job, GetCurrentProcess()) != 0;
        let result = if configured {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        };
        // The job remains alive while a process is associated with it.
        CloseHandle(job);
        result
    }
}
