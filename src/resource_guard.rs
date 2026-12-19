use std::{io, path::PathBuf};

pub struct ResourceGuard {
    memory_current: PathBuf,
    limit: u64,
}

impl ResourceGuard {
    pub fn discover(limit: u64) -> io::Result<Self> {
        let membership = std::fs::read_to_string("/proc/self/cgroup")?;
        let relative = membership
            .lines()
            .find_map(|line| line.strip_prefix("0::/"))
            .ok_or_else(|| io::Error::other("cgroup v2 membership unavailable"))?;
        let path = PathBuf::from("/sys/fs/cgroup")
            .join(relative)
            .join("memory.current");
        let guard = Self {
            memory_current: path,
            limit,
        };
        guard.current()?;
        Ok(guard)
    }

    pub fn current(&self) -> io::Result<u64> {
        std::fs::read_to_string(&self.memory_current)?
            .trim()
            .parse()
            .map_err(io::Error::other)
    }

    pub fn cpu_usage_usec(&self) -> io::Result<u64> {
        let data = std::fs::read_to_string(self.memory_current.with_file_name("cpu.stat"))?;
        parse_cpu_usage(&data)
    }

    pub fn limit(&self) -> u64 {
        self.limit
    }

    pub fn overloaded(&self) -> io::Result<bool> {
        Ok(self.current()? >= self.limit)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn memory_threshold_and_read_failure() {
        let path = std::env::temp_dir().join(format!("lcm-memory-test-{}", std::process::id()));
        let guard = ResourceGuard {
            memory_current: path.clone(),
            limit: 320,
        };
        std::fs::write(&path, "319").unwrap();
        assert!(!guard.overloaded().unwrap());
        std::fs::write(&path, "320").unwrap();
        assert!(guard.overloaded().unwrap());
        std::fs::remove_file(path).unwrap();
        assert!(guard.overloaded().is_err());
    }
}

fn parse_cpu_usage(data: &str) -> io::Result<u64> {
    data.lines()
        .find_map(|line| line.strip_prefix("usage_usec "))
        .ok_or_else(|| io::Error::other("missing usage_usec"))?
        .trim()
        .parse()
        .map_err(io::Error::other)
}

#[derive(Default)]
pub struct CpuMonitor {
    previous: Option<(std::time::Instant, u64)>,
    high_since: Option<std::time::Instant>,
    warned: bool,
}

impl CpuMonitor {
    pub fn sample(&mut self, now: std::time::Instant, usage: u64) -> Option<(f64, bool)> {
        let (last, previous) = self.previous.replace((now, usage))?;
        let elapsed = now.checked_duration_since(last)?.as_secs_f64();
        if elapsed <= 0.0 || elapsed > 15.0 || usage < previous {
            self.high_since = None;
            self.warned = false;
            return None;
        }
        let percent = (usage - previous) as f64 / (elapsed * 10000.0);
        if percent >= 45.0 {
            let start = *self.high_since.get_or_insert(last);
            if now.duration_since(start).as_secs() >= 60 && !self.warned {
                self.warned = true;
                return Some((percent, true));
            }
        } else {
            self.high_since = None;
            if self.warned {
                self.warned = false;
                return Some((percent, false));
            }
        }
        None
    }
}

#[cfg(test)]
mod cpu_tests {
    use super::*;
    use std::time::{Duration, Instant};
    #[test]
    fn sustained_cpu_and_recovery() {
        let start = Instant::now();
        let mut m = CpuMonitor::default();
        assert!(m.sample(start, 0).is_none());
        for i in 1..12 {
            assert!(
                m.sample(start + Duration::from_secs(i * 5), i * 2500000)
                    .is_none()
            );
        }
        assert_eq!(
            m.sample(start + Duration::from_secs(60), 30000000),
            Some((50.0, true))
        );
        assert_eq!(
            m.sample(start + Duration::from_secs(65), 30500000),
            Some((10.0, false))
        );
        assert_eq!(
            parse_cpu_usage("usage_usec 123\nuser_usec 100").unwrap(),
            123
        );
    }
}
