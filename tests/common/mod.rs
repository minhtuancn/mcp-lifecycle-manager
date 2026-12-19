//! Shared harness: runs the real manager binary with a generated config.
#![allow(dead_code)]

use std::{
    net::TcpListener,
    path::PathBuf,
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

pub const FIXTURE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/mcp_fixture.py");
pub const PYTHON: &str = "/usr/bin/python3";

pub fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

pub fn listening(port: u16) -> bool {
    std::net::TcpStream::connect_timeout(&([127, 0, 0, 1], port).into(), Duration::from_millis(200))
        .is_ok()
}

/// A process counts as gone once it no longer exists or is a zombie.
pub fn alive(pid: i32) -> bool {
    match std::fs::read_to_string(format!("/proc/{pid}/stat")) {
        Ok(stat) => !stat
            .rsplit_once(')')
            .is_some_and(|(_, rest)| rest.trim_start().starts_with('Z')),
        Err(_) => false,
    }
}

pub async fn until(limit: Duration, mut check: impl FnMut() -> bool) -> bool {
    let end = Instant::now() + limit;
    while Instant::now() < end {
        if check() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    check()
}

pub struct Options {
    /// Backend program; defaults to the Python fixture.
    pub program: Option<String>,
    /// Builds backend arguments from the backend port.
    pub args: Option<fn(u16) -> Vec<String>>,
    pub fixture_args: Vec<String>,
    pub idle_timeout_secs: u64,
    pub session_ttl_secs: u64,
    pub request_timeout_secs: u64,
    pub memory_admission_limit_mib: Option<u64>,
    /// Run the manager as a transient `systemd-run --user` unit with these
    /// properties instead of as a direct child process.
    pub systemd_properties: Option<Vec<String>>,
}
impl Default for Options {
    fn default() -> Self {
        Self {
            program: None,
            args: None,
            fixture_args: vec![],
            idle_timeout_secs: 600,
            session_ttl_secs: 300,
            request_timeout_secs: 10,
            memory_admission_limit_mib: None,
            systemd_properties: None,
        }
    }
}

pub enum Launcher {
    Direct(Child),
    SystemdUser(String),
}

pub struct Harness {
    pub manager: Launcher,
    pub dir: PathBuf,
    pub backend_port: u16,
    pub endpoint: String,
    pub client: reqwest::Client,
}

impl Harness {
    pub async fn start(options: Options) -> Self {
        let proxy_port = free_port();
        let mut backend_port = free_port();
        while backend_port == proxy_port {
            backend_port = free_port();
        }
        let dir = std::env::temp_dir().join(format!(
            "lcm-it-{}-{proxy_port}-{backend_port}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let program = options.program.unwrap_or_else(|| PYTHON.to_owned());
        let args = match options.args {
            Some(build) => build(backend_port),
            None => {
                let mut args = vec![
                    FIXTURE.to_owned(),
                    "--port".to_owned(),
                    backend_port.to_string(),
                ];
                args.extend(options.fixture_args);
                args
            }
        };
        let args = args
            .iter()
            .map(|a| format!("{a:?}"))
            .collect::<Vec<_>>()
            .join(", ");
        let config = dir.join("config.yaml");
        std::fs::write(
            &config,
            format!(
                "program: {program}\nargs: [{args}]\nidle_timeout_secs: {}\nsweep_interval_secs: 1\n\
                 listen: \"127.0.0.1:{proxy_port}\"\nupstream: \"http://127.0.0.1:{backend_port}/mcp\"\n\
                 request_timeout_secs: {}\nsession_ttl_secs: {}\nstartup_timeout_secs: 10\nstop_grace_secs: 2\n",
                options.idle_timeout_secs, options.request_timeout_secs, options.session_ttl_secs
            ) + &options
                .memory_admission_limit_mib
                .map(|mib| format!("memory_admission_limit_mib: {mib}\n"))
                .unwrap_or_default(),
        )
        .unwrap();
        let binary = env!("CARGO_BIN_EXE_mcp-lifecycle-manager");
        let manager = match options.systemd_properties {
            None => Launcher::Direct(
                Command::new(binary)
                    .arg(&config)
                    .stdout(Stdio::null())
                    .spawn()
                    .unwrap(),
            ),
            Some(properties) => {
                let unit = format!("lcm-it-{}-{proxy_port}.service", std::process::id());
                let mut command = Command::new("systemd-run");
                command.args(["--user", "--quiet", "--collect"]);
                command.arg(format!("--unit={unit}"));
                for property in properties {
                    command.arg(format!("--property={property}"));
                }
                let status = command.arg(binary).arg(&config).status().unwrap();
                assert!(status.success(), "systemd-run failed: {status:?}");
                Launcher::SystemdUser(unit)
            }
        };
        assert!(
            until(Duration::from_secs(10), || listening(proxy_port)).await,
            "manager did not listen"
        );
        Self {
            manager,
            dir,
            backend_port,
            endpoint: format!("http://127.0.0.1:{proxy_port}/mcp"),
            client: reqwest::Client::builder()
                .no_proxy()
                .timeout(Duration::from_secs(20))
                .build()
                .unwrap(),
        }
    }

    pub async fn post(
        &self,
        sid: Option<&str>,
        method: &str,
        params: &str,
    ) -> (u16, Option<String>, String) {
        let mut request = self
            .client
            .post(&self.endpoint)
            .header("content-type", "application/json")
            .header("accept", "application/json, text/event-stream")
            .body(format!(
                r#"{{"jsonrpc":"2.0","id":1,"method":"{method}","params":{params}}}"#
            ));
        if let Some(sid) = sid {
            request = request.header("mcp-session-id", sid);
        }
        let response = request.send().await.unwrap();
        let status = response.status().as_u16();
        let session = response
            .headers()
            .get("mcp-session-id")
            .map(|v| v.to_str().unwrap().to_owned());
        (status, session, response.text().await.unwrap())
    }

    pub async fn initialize(&self) -> String {
        let (status, sid, body) = self
            .post(
                None,
                "initialize",
                r#"{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"it","version":"1"}}"#,
            )
            .await;
        assert_eq!(status, 200, "{body}");
        sid.expect("session id")
    }

    pub async fn call(&self, sid: &str, tool: &str) -> (u16, String) {
        let (status, _, body) = self
            .post(
                Some(sid),
                "tools/call",
                &format!(r#"{{"name":"{tool}","arguments":{{"text":"hi"}}}}"#),
            )
            .await;
        (status, body)
    }

    /// Backend and helper process IDs, as reported by the backend itself.
    pub async fn pids(&self, sid: &str) -> (i32, Option<i32>) {
        let (status, body) = self.call(sid, "pid").await;
        assert_eq!(status, 200, "{body}");
        let text: String = body
            .split("\"text\": \"")
            .nth(1)
            .unwrap()
            .split("\"}")
            .next()
            .unwrap()
            .replace("\\\"", "\"");
        let field = |name: &str| {
            text.split(&format!("\"{name}\": "))
                .nth(1)
                .and_then(|rest| rest.split([',', '}']).next())
                .and_then(|v| v.trim().parse::<i32>().ok())
        };
        (field("pid").unwrap(), field("helper"))
    }

    /// SIGTERM the manager and wait for it; true if it exited cleanly.
    pub fn terminate(&mut self) -> bool {
        match &mut self.manager {
            Launcher::Direct(child) => {
                let pid = i32::try_from(child.id()).unwrap();
                // SAFETY: plain kill(2) on our own child process.
                unsafe {
                    libc::kill(pid, libc::SIGTERM);
                }
                child.wait().unwrap().success()
            }
            Launcher::SystemdUser(unit) => Command::new("systemctl")
                .args(["--user", "stop", unit.as_str()])
                .status()
                .unwrap()
                .success(),
        }
    }

    fn running(&mut self) -> bool {
        match &mut self.manager {
            Launcher::Direct(child) => child.try_wait().ok().flatten().is_none(),
            Launcher::SystemdUser(unit) => Command::new("systemctl")
                .args(["--user", "is-active", "--quiet", unit.as_str()])
                .status()
                .is_ok_and(|s| s.success()),
        }
    }
}

impl Drop for Harness {
    fn drop(&mut self) {
        if self.running() {
            self.terminate();
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}
