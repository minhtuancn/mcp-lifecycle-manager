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
    pub listen: SocketAddr,
    pub upstream: String,
}
impl Config {
    pub fn load(path: &Path) -> Result<Self, Box<dyn Error>> {
        let c: Self = serde_yaml::from_str(&std::fs::read_to_string(path)?)?;
        let url = reqwest::Url::parse(&c.upstream)?;
        if !Path::new(&c.program).is_absolute()
            || c.idle_timeout_secs == 0
            || c.sweep_interval_secs == 0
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
