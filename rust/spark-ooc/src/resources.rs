use anyhow::{ensure, Result};
use serde::{Deserialize, Serialize};
pub const PROCESS_LIMIT: u64 = 4 * 1024 * 1024 * 1024;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Measurement {
    pub limit_kind: String,
    pub limit_bytes: u64,
    pub peak_kind: String,
    pub peak_bytes: u64,
}

pub fn concurrency(memory_gib: u64, workers: usize) -> Result<usize> {
    ensure!(
        memory_gib >= 8 && workers > 0,
        "need at least 8 GiB and one worker (4 GiB coordinator + 4 GiB/worker)"
    );
    ensure!(
        memory_gib <= u64::MAX / (1024 * 1024 * 1024),
        "memory budget overflow"
    );
    Ok(workers
        .min(usize::try_from((memory_gib - 4) / 4)?)
        .min(std::thread::available_parallelism()?.get()))
}

#[cfg(windows)]
mod platform {
    use super::*;
    use std::{mem::size_of, os::windows::io::AsRawHandle, ptr::null_mut};
    use windows_sys::Win32::{
        Foundation::{CloseHandle, HANDLE, INVALID_HANDLE_VALUE},
        System::{
            JobObjects::*,
            Threading::GetCurrentProcess,
            IO::{CreateIoCompletionPort, GetQueuedCompletionStatus},
        },
    };
    pub struct Guard {
        job: HANDLE,
        port: HANDLE,
    }
    impl Guard {
        fn attach(process: HANDLE, budget: Option<u64>) -> Result<Self> {
            let guard = Self {
                job: unsafe { CreateJobObjectW(null_mut(), null_mut()) },
                port: unsafe { CreateIoCompletionPort(INVALID_HANDLE_VALUE, null_mut(), 0, 1) },
            };
            ensure!(
                !guard.job.is_null() && !guard.port.is_null(),
                "cannot create memory guard: {}",
                std::io::Error::last_os_error()
            );
            let association = JOBOBJECT_ASSOCIATE_COMPLETION_PORT {
                CompletionKey: null_mut(),
                CompletionPort: guard.port,
            };
            ensure!(
                unsafe {
                    SetInformationJobObject(
                        guard.job,
                        JobObjectAssociateCompletionPortInformation,
                        &association as *const _ as _,
                        size_of::<JOBOBJECT_ASSOCIATE_COMPLETION_PORT>() as u32,
                    )
                } != 0,
                "cannot associate memory guard notifications"
            );
            let mut limits = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
            limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_PROCESS_MEMORY;
            if budget.is_none() {
                limits.BasicLimitInformation.LimitFlags |= JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
            }
            limits.ProcessMemoryLimit = usize::try_from(PROCESS_LIMIT)?;
            if let Some(budget) = budget {
                limits.BasicLimitInformation.LimitFlags |= JOB_OBJECT_LIMIT_JOB_MEMORY;
                limits.JobMemoryLimit = usize::try_from(budget)?;
            }
            ensure!(
                unsafe {
                    SetInformationJobObject(
                        guard.job,
                        JobObjectExtendedLimitInformation,
                        &limits as *const _ as _,
                        size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
                    )
                } != 0,
                "cannot set process memory guard: {}",
                std::io::Error::last_os_error()
            );
            ensure!(
                unsafe { AssignProcessToJobObject(guard.job, process) } != 0,
                "cannot enforce process memory guard: {}",
                std::io::Error::last_os_error()
            );
            Ok(guard)
        }
        pub fn coordinator(memory_gib: u64) -> Result<Self> {
            Self::attach(
                unsafe { GetCurrentProcess() },
                Some(memory_gib * 1024 * 1024 * 1024),
            )
        }
        pub fn worker(child: &std::process::Child) -> Result<Self> {
            Self::attach(child.as_raw_handle(), None)
        }
        pub fn limit_pids(&self) -> std::collections::BTreeSet<u32> {
            let mut pids = std::collections::BTreeSet::new();
            loop {
                let mut message = 0;
                let mut key = 0;
                let mut overlapped = null_mut();
                if unsafe {
                    GetQueuedCompletionStatus(self.port, &mut message, &mut key, &mut overlapped, 0)
                } == 0
                {
                    break;
                }
                // JOB_OBJECT_MSG_PROCESS_MEMORY_LIMIT / JOB_OBJECT_MSG_JOB_MEMORY_LIMIT.
                if message == 9 || message == 10 {
                    pids.insert(overlapped as usize as u32);
                }
            }
            pids
        }
        pub fn measurement(&self) -> Result<Measurement> {
            let mut info = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
            ensure!(
                unsafe {
                    QueryInformationJobObject(
                        self.job,
                        JobObjectExtendedLimitInformation,
                        &mut info as *mut _ as _,
                        size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
                        null_mut(),
                    )
                } != 0,
                "cannot query memory guard"
            );
            Ok(Measurement {
                limit_kind: "Windows committed process bytes".into(),
                limit_bytes: PROCESS_LIMIT,
                peak_kind: "Windows peak process committed bytes".into(),
                peak_bytes: info.PeakProcessMemoryUsed as u64,
            })
        }
    }
    impl Drop for Guard {
        fn drop(&mut self) {
            unsafe {
                if !self.job.is_null() {
                    CloseHandle(self.job);
                }
                if !self.port.is_null() {
                    CloseHandle(self.port);
                }
            }
        }
    }
    pub fn worker_limit() -> Result<()> {
        Ok(())
    } // Parent assigns the Job Object before releasing the start gate.
    pub fn self_measurement() -> Result<Measurement> {
        use windows_sys::Win32::System::ProcessStatus::{
            GetProcessMemoryInfo, PROCESS_MEMORY_COUNTERS_EX,
        };
        let mut info = PROCESS_MEMORY_COUNTERS_EX::default();
        ensure!(
            unsafe {
                GetProcessMemoryInfo(
                    GetCurrentProcess(),
                    &mut info as *mut _ as _,
                    size_of::<PROCESS_MEMORY_COUNTERS_EX>() as u32,
                )
            } != 0,
            "cannot query process memory"
        );
        Ok(Measurement {
            limit_kind: "Windows committed process bytes".into(),
            limit_bytes: PROCESS_LIMIT,
            peak_kind: "Windows peak process commit bytes (PeakPagefileUsage)".into(),
            peak_bytes: info.PeakPagefileUsage as u64,
        })
    }
    pub fn parent_death_guard(_: u32) -> Result<()> {
        Ok(())
    }
}

#[cfg(target_os = "linux")]
mod platform {
    use super::*;
    pub struct Guard;
    impl Guard {
        pub fn coordinator(_: u64) -> Result<Self> {
            worker_limit()?;
            Ok(Self)
        }
        pub fn worker(_: &std::process::Child) -> Result<Self> {
            Ok(Self)
        }
        pub fn limit_pids(&self) -> std::collections::BTreeSet<u32> {
            Default::default()
        }
    }
    pub fn worker_limit() -> Result<()> {
        let limit = libc::rlimit {
            rlim_cur: PROCESS_LIMIT,
            rlim_max: PROCESS_LIMIT,
        };
        ensure!(
            unsafe { libc::setrlimit(libc::RLIMIT_AS, &limit) } == 0,
            "cannot enforce RLIMIT_AS: {}",
            std::io::Error::last_os_error()
        );
        Ok(())
    }
    pub fn parent_death_guard(parent: u32) -> Result<()> {
        ensure!(
            unsafe { libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL) } == 0,
            "cannot enforce worker lifetime guard"
        );
        ensure!(
            unsafe { libc::getppid() } as u32 == parent,
            "coordinator exited before worker guard"
        );
        Ok(())
    }
    pub fn self_measurement() -> Result<Measurement> {
        let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
        ensure!(
            unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut usage) } == 0,
            "cannot query resident memory"
        );
        Ok(Measurement {
            limit_kind: "Linux RLIMIT_AS address-space bytes".into(),
            limit_bytes: PROCESS_LIMIT,
            peak_kind: "Linux peak resident bytes (not address space)".into(),
            peak_bytes: usage.ru_maxrss as u64 * 1024,
        })
    }
}
#[cfg(not(any(windows, target_os = "linux")))]
compile_error!("spark-ooc currently requires Windows or Linux resource guards");
pub use platform::*;
