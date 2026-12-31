//! What differs between platforms in handling a running mongod or mongos.

use std::process::Child;

#[cfg(unix)]
pub(crate) use unix::{adopt, has_exited, terminate};
#[cfg(windows)]
pub(crate) use windows::{adopt, has_exited, terminate};

/// The file name of the executable `name`, e.g. `mongod.exe` on Windows.
pub(crate) fn exe(name: &str) -> String {
    format!("{name}{}", std::env::consts::EXE_SUFFIX)
}

#[cfg(unix)]
mod unix {
    use std::io;

    use rustix::process::{Pid, Signal, WaitId, WaitIdOptions, kill_process, waitid};

    use super::Child;

    /// Nothing to do: the watcher stops `child` if this process dies.
    pub(crate) fn adopt(_child: &Child) -> io::Result<()> {
        Ok(())
    }

    /// Asks `child`, which must not have been reaped, to shut down.
    pub(crate) fn terminate(child: &Child) {
        if !has_exited(child) {
            // If this fails, the grace period runs out and it is killed.
            let _ = kill_process(Pid::from_child(child), Signal::TERM);
        }
    }

    /// Whether `child` exited, without reaping it: its PID stays reserved, so
    /// the watcher can remain armed in case this process dies meanwhile.
    pub(crate) fn has_exited(child: &Child) -> bool {
        let options = WaitIdOptions::EXITED | WaitIdOptions::NOHANG | WaitIdOptions::NOWAIT;
        // An error means there is no such child left to wait for.
        !matches!(
            waitid(WaitId::Pid(Pid::from_child(child)), options),
            Ok(None)
        )
    }
}

#[cfg(windows)]
mod windows {
    use std::io;
    use std::os::windows::io::AsRawHandle;
    use std::ptr;
    use std::sync::OnceLock;

    use windows_sys::Win32::Foundation::{CloseHandle, HANDLE, WAIT_TIMEOUT};
    use windows_sys::Win32::System::JobObjects::{
        AssignProcessToJobObject, CreateJobObjectW, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
        JOBOBJECT_EXTENDED_LIMIT_INFORMATION, JobObjectExtendedLimitInformation,
        SetInformationJobObject,
    };
    use windows_sys::Win32::System::Threading::{
        EVENT_MODIFY_STATE, OpenEventW, SetEvent, WaitForSingleObject,
    };

    use super::Child;

    /// Puts `child` in a job that Windows kills when its last handle is
    /// closed, i.e. when this process exits, however it does.
    pub(crate) fn adopt(child: &Child) -> io::Result<()> {
        static JOB: OnceLock<Result<usize, i32>> = OnceLock::new();
        let job = (*JOB
            .get_or_init(|| create_job().map_err(|e| e.raw_os_error().unwrap_or_default())))
        .map_err(io::Error::from_raw_os_error)?;
        // SAFETY: both handles are open: the job's is never closed, and
        // `child` owns the other one.
        let assigned =
            unsafe { AssignProcessToJobObject(job as HANDLE, child.as_raw_handle() as HANDLE) };
        if assigned == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    /// The handle, deliberately never closed, of a kill-on-close job.
    fn create_job() -> io::Result<usize> {
        // SAFETY: no security attributes or name are passed.
        let job = unsafe { CreateJobObjectW(ptr::null(), ptr::null()) };
        if job.is_null() {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: the structure is plain data, for which all zeros is valid.
        let mut info: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = unsafe { std::mem::zeroed() };
        info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
        // SAFETY: `job` is open and `info` is what this class expects, with
        // its size.
        let set = unsafe {
            SetInformationJobObject(
                job,
                JobObjectExtendedLimitInformation,
                ptr::from_ref(&info).cast(),
                size_of_val(&info) as u32,
            )
        };
        if set == 0 {
            let error = io::Error::last_os_error();
            // SAFETY: `job` is open and not used again.
            unsafe { CloseHandle(job) };
            return Err(error);
        }
        Ok(job as usize)
    }

    /// Asks `child` to shut down cleanly, through the event mongod and mongos
    /// wait on for that (there is no SIGTERM).
    pub(crate) fn terminate(child: &Child) {
        let name: Vec<u16> = format!("Global\\Mongo_{}\0", child.id())
            .encode_utf16()
            .collect();
        // SAFETY: `name` is NUL terminated. If the event cannot be opened or
        // set, the grace period runs out and the process is killed.
        unsafe {
            let event = OpenEventW(EVENT_MODIFY_STATE, 0, name.as_ptr());
            if !event.is_null() {
                SetEvent(event);
                CloseHandle(event);
            }
        }
    }

    /// Whether `child` exited.
    pub(crate) fn has_exited(child: &Child) -> bool {
        // SAFETY: `child` owns the handle. An error counts as exited.
        let state = unsafe { WaitForSingleObject(child.as_raw_handle() as HANDLE, 0) };
        state != WAIT_TIMEOUT
    }
}
