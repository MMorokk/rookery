use super::*;
use std::process::Stdio;
use tokio::{
    process::Child,
    time::{sleep, Instant},
};

pub(super) struct Tracked {
    child: Child,
    identity: ProcessIdentity,
}

struct Stat {
    group: u32,
    start: String,
    zombie: bool,
}

fn stat(pid: u32) -> Result<Option<Stat>> {
    let bytes = match std::fs::read(format!("/proc/{pid}/stat")) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(io(e)),
    };
    // comm can contain spaces, closing parentheses and non-UTF8 bytes.
    let text = String::from_utf8_lossy(&bytes);
    let mut fields = text
        .rsplit_once(") ")
        .ok_or_else(isolation)?
        .1
        .split_ascii_whitespace();
    let state = fields.next().ok_or_else(isolation)?;
    let group = fields
        .nth(1)
        .and_then(|v| v.parse().ok())
        .ok_or_else(isolation)?;
    let start = fields.nth(16).ok_or_else(isolation)?.to_owned();
    Ok(Some(Stat {
        group,
        start,
        zombie: matches!(state, "Z" | "X"),
    }))
}

fn marker(s: &Stat) -> Result<String> {
    let boot = std::fs::read_to_string("/proc/sys/kernel/random/boot_id").map_err(io)?;
    Ok(format!("{}:{}", boot.trim(), s.start))
}

fn local(identity: &ProcessIdentity) -> Result<ProcessLiveness> {
    let pid = identity
        .pid
        .filter(|&pid| pid > 1 && Some(pid) == identity.group_id)
        .ok_or_else(isolation)?;
    let Some(s) = stat(pid)? else {
        return Ok(ProcessLiveness::Gone);
    };
    if s.group != pid || Some(marker(&s)?) != identity.start_marker {
        return Ok(ProcessLiveness::Mismatch);
    }
    Ok(if s.zombie {
        ProcessLiveness::Gone
    } else {
        ProcessLiveness::Alive
    })
}
async fn group_alive(pid: u32) -> Result<bool> {
    tokio::task::spawn_blocking(move || {
        for entry in std::fs::read_dir("/proc").map_err(io)? {
            let name = entry.map_err(io)?.file_name();
            if let Ok(p) = name.to_string_lossy().parse::<u32>() {
                match stat(p) {
                    Ok(Some(s)) if s.group == pid && !s.zombie => return Ok(true),
                    Ok(_) => {}
                    Err(e) => return Err(e),
                }
            }
        }
        Ok(false)
    })
    .await
    .map_err(|_| isolation())?
}

pub(super) async fn reconcile(
    manager: &Manager,
    identity: &ProcessIdentity,
) -> Result<ProcessLiveness> {
    let state = local(identity)?;
    if state == ProcessLiveness::Mismatch {
        return Ok(state);
    }
    if identity.kind != RuntimeKind::Native
        && launch::instance_alive(manager, identity, None).await?
    {
        return Ok(ProcessLiveness::Alive);
    }
    if state == ProcessLiveness::Gone
        && group_alive(identity.group_id.ok_or_else(isolation)?).await?
    {
        // An orphaned group without the original leader cannot be safely
        // adopted from a persisted PID.
        return Ok(ProcessLiveness::Mismatch);
    }
    Ok(state)
}

pub(super) fn start(
    mut launch: launch::Launch,
    kind: RuntimeKind,
) -> Result<(SupervisedProcess, Tracked)> {
    #[cfg(unix)]
    launch.cmd.process_group(0);
    let mut child = launch
        .cmd
        .kill_on_drop(true)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|_| RuntimeError::new(Spawn, "could not start worker"))?;
    let pid = child.id().ok_or_else(isolation)?;
    let s = stat(pid)?.ok_or_else(isolation)?;
    if s.group != pid {
        return Err(isolation());
    }
    let identity = ProcessIdentity {
        kind,
        pid: Some(pid),
        group_id: Some(pid),
        start_marker: Some(marker(&s)?),
        instance_id: launch.instance,
    };
    let process = SupervisedProcess {
        id: launch.id,
        identity: identity.clone(),
        stdin: Some(Box::new(child.stdin.take().ok_or_else(isolation)?)),
        stdout: Some(Box::new(child.stdout.take().ok_or_else(isolation)?)),
        stderr: Some(Box::new(child.stderr.take().ok_or_else(isolation)?)),
    };
    Ok((process, Tracked { child, identity }))
}

impl Tracked {
    pub fn exit(&mut self) -> Result<Option<ExitReport>> {
        Ok(self.child.try_wait().map_err(io)?.map(|s| {
            #[cfg(unix)]
            let signal = std::os::unix::process::ExitStatusExt::signal(&s);
            #[cfg(not(unix))]
            let signal = None;
            ExitReport {
                code: s.code(),
                signal,
            }
        }))
    }
    pub async fn gone(&self, manager: &Manager) -> Result<bool> {
        if group_alive(self.identity.group_id.ok_or_else(isolation)?).await? {
            return Ok(false);
        }
        Ok(self.identity.kind == RuntimeKind::Native
            || !launch::instance_alive(manager, &self.identity, None).await?)
    }
    async fn signal(&self, manager: &Manager, force: bool) -> Result<()> {
        if self.identity.kind != RuntimeKind::Native
            && launch::instance_alive(manager, &self.identity, None).await?
        {
            launch::instance_alive(
                manager,
                &self.identity,
                Some(if force { "KILL" } else { "TERM" }),
            )
            .await?;
        }
        if local(&self.identity)? == ProcessLiveness::Mismatch {
            return Err(isolation());
        }
        #[cfg(unix)]
        {
            use rustix::process::{kill_process_group, Pid, Signal};
            let pid = Pid::from_raw(self.identity.group_id.ok_or_else(isolation)? as i32)
                .ok_or_else(isolation)?;
            let sig = if force { Signal::KILL } else { Signal::TERM };
            match kill_process_group(pid, sig) {
                Ok(()) | Err(rustix::io::Errno::SRCH) => Ok(()),
                Err(_) => Err(isolation()),
            }
        }
        #[cfg(not(unix))]
        Err(isolation())
    }
    pub async fn terminate(
        &mut self,
        manager: &Manager,
        grace: Duration,
    ) -> Result<TerminationReport> {
        for (forced, deadline) in [(false, grace), (true, Duration::from_secs(5))] {
            if !self.gone(manager).await? {
                self.signal(manager, forced).await?;
            }
            let start = Instant::now();
            loop {
                let exit = self.exit()?;
                if exit.is_some() && self.gone(manager).await? {
                    return Ok(TerminationReport {
                        exit,
                        tree_gone: true,
                        forced,
                    });
                }
                if start.elapsed() >= deadline {
                    break;
                }
                sleep(Duration::from_millis(20)).await;
            }
        }
        Ok(TerminationReport {
            exit: self.exit()?,
            tree_gone: false,
            forced: true,
        })
    }
}
