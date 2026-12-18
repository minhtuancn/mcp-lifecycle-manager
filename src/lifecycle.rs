use crate::metrics::BackendStats;
use std::{
    io,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    process::{Child, Command},
    sync::Mutex,
};

pub struct Engine {
    program: String,
    args: Vec<String>,
    idle: Duration,
    stop_grace: Duration,
    pub stats: BackendStats,
    state: Mutex<State>,
}
/// A backend runs as the leader of its own process group, so helpers it
/// spawns (npx, shells, browsers) are stopped together with it.
struct Backend {
    child: Child,
    pgid: i32,
}
impl Drop for Backend {
    fn drop(&mut self) {
        // Covers a stop that is cancelled mid-grace (for example the sweep
        // task aborted at shutdown): kill_on_drop alone would reach only the
        // leader. After a completed stop the group is already empty.
        signal_group(self.pgid, libc::SIGKILL);
    }
}
struct State {
    child: Option<Backend>,
    active: usize,
    generation: u64,
    consecutive_timeouts: u32,
    last_used: Instant,
}
pub struct Lease {
    pub generation: u64,
    engine: Arc<Engine>,
}

impl Engine {
    #[cfg(test)]
    pub fn new(program: String, args: Vec<String>, idle: Duration) -> Arc<Self> {
        Self::with_stop_grace(program, args, idle, Duration::from_secs(5))
    }
    pub fn with_stop_grace(
        program: String,
        args: Vec<String>,
        idle: Duration,
        stop_grace: Duration,
    ) -> Arc<Self> {
        Arc::new(Self {
            program,
            args,
            idle,
            stop_grace,
            stats: BackendStats::default(),
            state: Mutex::new(State {
                child: None,
                active: 0,
                generation: 0,
                consecutive_timeouts: 0,
                last_used: Instant::now(),
            }),
        })
    }
    pub async fn acquire(self: &Arc<Self>) -> io::Result<Lease> {
        let mut s = self.state.lock().await;
        if let Some(backend) = s.child.as_mut()
            && let Some(status) = backend.child.try_wait()?
        {
            tracing::warn!(%status, "backend exited");
            BackendStats::add(&self.stats.exits);
            signal_group(backend.pgid, libc::SIGKILL);
            s.child = None;
        }
        if s.child.is_none() {
            s.generation += 1;
            s.consecutive_timeouts = 0;
            let child = Command::new(&self.program)
                .args(&self.args)
                .process_group(0)
                .kill_on_drop(true)
                .spawn()?;
            let pgid = child
                .id()
                .and_then(|pid| i32::try_from(pid).ok())
                .ok_or_else(|| io::Error::other("backend has no process id"))?;
            tracing::info!(pgid, generation = s.generation, "backend started");
            BackendStats::add(&self.stats.starts);
            s.child = Some(Backend { child, pgid });
        }
        s.active += 1;
        Ok(Lease {
            engine: self.clone(),
            generation: s.generation,
        })
    }
    pub async fn generation(&self) -> io::Result<u64> {
        let mut s = self.state.lock().await;
        if let Some(backend) = s.child.as_mut()
            && let Some(status) = backend.child.try_wait()?
        {
            tracing::warn!(%status, "backend exited");
            BackendStats::add(&self.stats.exits);
            // The leader is gone; remove helpers left in its group.
            signal_group(backend.pgid, libc::SIGKILL);
            s.child = None;
            s.generation += 1;
        }
        Ok(s.generation)
    }
    // An old request cannot stop a replacement backend.
    pub async fn record_timeout(&self, generation: u64) -> io::Result<bool> {
        let mut s = self.state.lock().await;
        if generation != s.generation || s.child.is_none() {
            return Ok(false);
        }
        s.consecutive_timeouts = s.consecutive_timeouts.saturating_add(1);
        if s.consecutive_timeouts < 2 {
            return Ok(false);
        }
        if let Some(mut backend) = s.child.take() {
            BackendStats::add(&self.stats.watchdog_stops);
            stop_backend(&mut backend, self.stop_grace).await?;
        }
        s.generation += 1;
        s.consecutive_timeouts = 0;
        tracing::warn!(
            generation,
            "backend stopped after consecutive response timeouts"
        );
        Ok(true)
    }
    pub async fn record_response(&self, generation: u64) {
        let mut s = self.state.lock().await;
        if generation == s.generation {
            s.consecutive_timeouts = 0;
        }
    }
    #[cfg(test)]
    pub(crate) async fn kill_child_for_test(&self) {
        let mut s = self.state.lock().await;
        if let Some(backend) = s.child.as_mut() {
            backend.child.kill().await.unwrap();
        }
    }
    /// Whether a backend runs and its generation, or None if the engine stays
    /// busy (for example while a backend is stopping).
    pub async fn status(&self) -> Option<(bool, u64)> {
        let s = tokio::time::timeout(Duration::from_millis(500), self.state.lock())
            .await
            .ok()?;
        Some((s.child.is_some(), s.generation))
    }
    /// Stop the backend, for example when the manager itself shuts down.
    pub async fn shutdown(&self) -> io::Result<bool> {
        let mut s = self.state.lock().await;
        let Some(mut backend) = s.child.take() else {
            return Ok(false);
        };
        s.generation += 1;
        BackendStats::add(&self.stats.shutdown_stops);
        stop_backend(&mut backend, self.stop_grace).await?;
        Ok(true)
    }
    pub async fn reap_idle(&self) -> io::Result<bool> {
        let mut s = self.state.lock().await;
        if s.active != 0 || s.last_used.elapsed() < self.idle {
            return Ok(false);
        }
        if let Some(mut backend) = s.child.take() {
            BackendStats::add(&self.stats.idle_stops);
            stop_backend(&mut backend, self.stop_grace).await?;
            return Ok(true);
        }
        Ok(false)
    }
}

fn signal_group(pgid: i32, signal: i32) {
    // SAFETY: kill(2) has no memory-safety preconditions. A negative pid
    // addresses only the backend's own process group; ESRCH means it is empty.
    unsafe {
        libc::kill(-pgid, signal);
    }
}

/// SIGTERM the whole group, wait up to `grace` for the leader, then SIGKILL
/// whatever is left in the group.
async fn stop_backend(backend: &mut Backend, grace: Duration) -> io::Result<()> {
    if backend.child.try_wait()?.is_none() {
        signal_group(backend.pgid, libc::SIGTERM);
        if tokio::time::timeout(grace, backend.child.wait())
            .await
            .is_err()
        {
            tracing::warn!(pgid = backend.pgid, "backend ignored SIGTERM; killing");
            signal_group(backend.pgid, libc::SIGKILL);
            // Also address the leader directly in case the group is gone.
            let _ = backend.child.start_kill();
            backend.child.wait().await?;
        }
    }
    signal_group(backend.pgid, libc::SIGKILL);
    Ok(())
}
impl Drop for Lease {
    fn drop(&mut self) {
        // Release synchronously when possible so idle accounting is immediate.
        if let Ok(mut s) = self.engine.state.try_lock() {
            s.active -= 1;
            s.last_used = Instant::now();
            return;
        }
        let engine = self.engine.clone();
        match tokio::runtime::Handle::try_current() {
            Ok(handle) => {
                handle.spawn(async move {
                    let mut s = engine.state.lock().await;
                    s.active -= 1;
                    s.last_used = Instant::now();
                });
            }
            // Never panic in Drop; the process is shutting down.
            Err(_) => tracing::warn!("lease dropped outside the runtime; release skipped"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn watchdog_requires_two_timeouts_and_rejects_stale_generation() {
        let engine = Engine::new("/bin/sleep".into(), vec!["60".into()], Duration::ZERO);
        let lease = engine.acquire().await.unwrap();
        let generation = lease.generation;
        assert!(!engine.record_timeout(generation).await.unwrap());
        engine.record_response(generation).await;
        assert!(!engine.record_timeout(generation).await.unwrap());
        assert!(engine.record_timeout(generation).await.unwrap());
        let fresh = engine.acquire().await.unwrap();
        assert_ne!(generation, fresh.generation);
        assert!(!engine.record_timeout(generation).await.unwrap());
        assert!(!engine.record_timeout(fresh.generation).await.unwrap());
    }
    #[tokio::test]
    async fn crash_invalidates_generation() {
        let engine = Engine::new("/bin/sleep".into(), vec!["60".into()], Duration::ZERO);
        let lease = engine.acquire().await.unwrap();
        let old = lease.generation;
        let mut sessions = crate::session::Sessions::new(3, Duration::from_secs(300));
        assert!(
            sessions
                .insert("old".into(), "backend-old".into(), lease)
                .is_ok()
        );
        {
            let mut state = engine.state.lock().await;
            state.child.as_mut().unwrap().child.kill().await.unwrap();
        }
        let current = engine.generation().await.unwrap();
        assert_ne!(old, current);
        sessions.retain_generation(current);
        assert!(sessions.touch("old").is_none());
        let fresh = engine.acquire().await.unwrap();
        assert_ne!(fresh.generation, old);
    }
    #[tokio::test]
    async fn active_lease_prevents_idle_stop() {
        let engine = Engine::new("/bin/sleep".into(), vec!["60".into()], Duration::ZERO);
        let lease = engine.acquire().await.unwrap();
        assert!(!engine.reap_idle().await.unwrap());
        drop(lease);
        assert!(engine.reap_idle().await.unwrap());
        assert!(!engine.reap_idle().await.unwrap());
    }
    #[test]
    fn lease_dropped_after_runtime_shutdown_does_not_panic() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let (engine, lease) = rt.block_on(async {
            let engine = Engine::new("/bin/sleep".into(), vec!["60".into()], Duration::ZERO);
            let lease = engine.acquire().await.unwrap();
            (engine, lease)
        });
        drop(rt);
        drop(lease);
        assert_eq!(engine.state.try_lock().unwrap().active, 0);
    }
    #[tokio::test]
    async fn cancelled_idle_stop_still_kills_the_group() {
        let dir = std::env::temp_dir().join(format!("lcm-cancel-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let pidfile = dir.join("helper.pid");
        // Leader and helper both ignore SIGTERM, so the stop waits in grace.
        let script = format!(
            "trap '' TERM; /bin/sleep 60 & echo $! > {}; wait",
            pidfile.display()
        );
        let engine = Engine::with_stop_grace(
            "/bin/sh".into(),
            vec!["-c".into(), script],
            Duration::ZERO,
            Duration::from_secs(30),
        );
        drop(engine.acquire().await.unwrap());
        let helper = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Ok(pid) = std::fs::read_to_string(&pidfile)
                    && let Ok(pid) = pid.trim().parse::<i32>()
                {
                    return pid;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        let reaper = tokio::spawn({
            let engine = engine.clone();
            async move { engine.reap_idle().await }
        });
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(
            !reaper.is_finished(),
            "stop should still be in its grace period"
        );
        reaper.abort();
        let _ = reaper.await;
        let gone = || {
            std::fs::read_to_string(format!("/proc/{helper}/stat")).map_or(true, |stat| {
                stat.rsplit_once(')')
                    .is_some_and(|(_, rest)| rest.trim_start().starts_with('Z'))
            })
        };
        let deadline = std::time::Instant::now() + Duration::from_secs(3);
        while !gone() && std::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let _ = std::fs::remove_dir_all(&dir);
        assert!(gone(), "helper survived a cancelled stop");
    }
    #[tokio::test]
    async fn lease_drop_releases_while_state_is_locked() {
        let engine = Engine::new("/bin/sleep".into(), vec!["60".into()], Duration::ZERO);
        let lease = engine.acquire().await.unwrap();
        {
            let _held = engine.state.lock().await;
            drop(lease);
        }
        tokio::time::timeout(Duration::from_secs(1), async {
            while engine.state.lock().await.active != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }
}
