//! Cross-platform anti-orphan binding for plugin child processes:
//! - Windows: Win32 Job Object (`JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`)
//! - Linux: `PR_SET_PDEATHSIG(SIGTERM)`
//! - macOS/other Unix: dedicated process group (`setpgid(0, 0)`) + `killpg` cleanup

use tokio::process::Command;

#[cfg(windows)]
mod platform {
    use tokio::process::{Child, Command};
    use windows_sys::Win32::Foundation::{CloseHandle, HANDLE};
    use windows_sys::Win32::System::JobObjects::{
        AssignProcessToJobObject, CreateJobObjectW, JobObjectExtendedLimitInformation,
        SetInformationJobObject, JOBOBJECT_EXTENDED_LIMIT_INFORMATION,
        JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
    };

    pub struct AntiOrphanGuard {
        job: HANDLE,
    }

    // Win32 job handles are safe to share across threads for AssignProcessToJobObject.
    unsafe impl Send for AntiOrphanGuard {}
    unsafe impl Sync for AntiOrphanGuard {}

    impl AntiOrphanGuard {
        pub fn new() -> std::io::Result<Self> {
            unsafe {
                let job = CreateJobObjectW(std::ptr::null(), std::ptr::null());
                if job.is_null() {
                    return Err(std::io::Error::last_os_error());
                }
                let mut info: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = std::mem::zeroed();
                info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
                let ok = SetInformationJobObject(
                    job,
                    JobObjectExtendedLimitInformation,
                    &info as *const _ as *const _,
                    std::mem::size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
                );
                if ok == 0 {
                    let err = std::io::Error::last_os_error();
                    CloseHandle(job);
                    return Err(err);
                }
                Ok(Self { job })
            }
        }

        pub fn configure_command(&self, _cmd: &mut Command) {}

        pub fn attach_child(&self, child: &Child) -> std::io::Result<()> {
            if let Some(raw) = child.raw_handle() {
                let ok = unsafe { AssignProcessToJobObject(self.job, raw as HANDLE) };
                if ok == 0 {
                    let err = std::io::Error::last_os_error();
                    // Windows returns ERROR_ACCESS_DENIED only if already in a non-nested job; log cleanly.
                    tracing::warn!("AssignProcessToJobObject failed: {err}");
                }
            }
            Ok(())
        }

        pub fn terminate_group(&self, _pid: u32) {}
    }

    impl Drop for AntiOrphanGuard {
        fn drop(&mut self) {
            unsafe {
                CloseHandle(self.job);
            }
        }
    }
}

#[cfg(unix)]
mod platform {
    use tokio::process::{Child, Command};

    pub struct AntiOrphanGuard;

    impl AntiOrphanGuard {
        pub fn new() -> std::io::Result<Self> {
            Ok(Self)
        }

        pub fn configure_command(&self, cmd: &mut Command) {
            unsafe {
                cmd.pre_exec(|| {
                    #[cfg(target_os = "linux")]
                    {
                        libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGTERM);
                    }
                    libc::setpgid(0, 0);
                    Ok(())
                });
            }
        }

        pub fn attach_child(&self, _child: &Child) -> std::io::Result<()> {
            Ok(())
        }

        pub fn terminate_group(&self, pid: u32) {
            unsafe {
                libc::killpg(pid as i32, libc::SIGTERM);
            }
        }
    }
}

pub use platform::AntiOrphanGuard;

pub fn prepare_command(guard: &AntiOrphanGuard, cmd: &mut Command) {
    guard.configure_command(cmd);
}
