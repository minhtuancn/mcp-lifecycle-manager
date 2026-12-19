use serde::Deserialize;
use std::{error::Error, net::SocketAddr, path::Path};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub program: String,
    #[serde(default)]
    pub args: Vec<String>,
    pub idle_timeout_secs: u64,
    pub sweep_interval_secs: u64,
    #[serde(default = "default_request_timeout")]
    pub request_timeout_secs: u64,
    #[serde(default = "default_session_ttl")]
    pub session_ttl_secs: u64,
    #[serde(default = "default_max_inflight")]
    pub max_inflight: usize,
    #[serde(default)]
    pub memory_admission_limit_mib: Option<u64>,
    #[serde(default = "default_startup_timeout")]
    pub startup_timeout_secs: u64,
    #[serde(default = "default_stop_grace")]
    pub stop_grace_secs: u64,
    pub listen: SocketAddr,
    pub upstream: String,
}
fn default_request_timeout() -> u64 {
    60
}
fn default_max_inflight() -> usize {
    8
}
fn default_session_ttl() -> u64 {
    300
}
fn default_startup_timeout() -> u64 {
    15
}
fn default_stop_grace() -> u64 {
    5
}
impl Config {
    pub fn load(path: &Path) -> Result<Self, Box<dyn Error>> {
        let c: Self = serde_yaml::from_str(&std::fs::read_to_string(path)?)?;
        let url = reqwest::Url::parse(&c.upstream)?;
        if !Path::new(&c.program).is_absolute()
            || c.idle_timeout_secs == 0
            || c.sweep_interval_secs == 0
            || c.request_timeout_secs == 0
            || c.request_timeout_secs > 3600
            || !(1..=256).contains(&c.max_inflight)
            || c.memory_admission_limit_mib
                .is_some_and(|v| !(1..=1048576).contains(&v))
            || !(1..=600).contains(&c.startup_timeout_secs)
            || !(1..=60).contains(&c.stop_grace_secs)
            || c.session_ttl_secs == 0
            || c.session_ttl_secs > 86400
            || !c.listen.ip().is_loopback()
            || url.scheme() != "http"
            || url.host_str() != Some("127.0.0.1")
            || url.port().is_none()
            || url.port() == Some(c.listen.port())
            || !url.username().is_empty()
            || url.password().is_some()
        {
            return Err("invalid local backend configuration".into());
        }
        Ok(c)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn defaults_preserve_existing_policy() {
        let legacy = include_str!("../config.example.yaml")
            .lines()
            .filter(|line| {
                ![
                    "request_timeout_secs:",
                    "session_ttl_secs:",
                    "startup_timeout_secs:",
                    "stop_grace_secs:",
                ]
                .iter()
                .any(|key| line.starts_with(key))
            })
            .collect::<Vec<_>>()
            .join("\n");
        let c: Config = serde_yaml::from_str(&legacy).unwrap();
        assert_eq!(c.request_timeout_secs, 60);
        assert_eq!(c.session_ttl_secs, 300);
        assert_eq!(c.startup_timeout_secs, 15);
        assert_eq!(c.stop_grace_secs, 5);
    }
    #[test]
    fn explicit_timeouts_are_supported() {
        let raw = format!(
            "{}\nrequest_timeout_secs: 2\nsession_ttl_secs: 5\n",
            include_str!("../config.example.yaml")
                .lines()
                .filter(|line| !line.starts_with("request_timeout_secs:")
                    && !line.starts_with("session_ttl_secs:"))
                .collect::<Vec<_>>()
                .join("\n")
        );
        let c: Config = serde_yaml::from_str(&raw).unwrap();
        assert_eq!(c.request_timeout_secs, 2);
        assert_eq!(c.session_ttl_secs, 5);
    }
}
