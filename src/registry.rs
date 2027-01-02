//! Direct access to `omp`'s registry of local collab hosts.
//!
//! Each room a host opens gets a metadata file naming a private endpoint (a
//! named pipe on Windows, a Unix socket elsewhere) and a bearer token. The
//! endpoint takes one JSON line per connection and answers with one.
//! `omp collab link` does the same, but starting `omp` takes seconds on a busy
//! machine, and a phone waits for the answer.

use async_trait::async_trait;
use serde::Deserialize;
use serde_json::{Value, json};
use std::io;
use std::path::PathBuf;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};

const VERSION: u64 = 1;
const MAX_RESPONSE: u64 = 64 * 1024;
const TIMEOUT: Duration = Duration::from_secs(3);

#[async_trait]
pub trait Registry: Send + Sync {
    /// Names of the published rooms; a name is never used for another room.
    async fn rooms(&self) -> Vec<String>;
    /// The view-only URL of a room; it holds the room's key.
    async fn view_link(&self, name: &str) -> Option<String>;
}

pub struct LocalRegistry {
    dir: PathBuf,
}

#[derive(Deserialize)]
struct Metadata {
    version: u64,
    endpoint: String,
    token: String,
}

#[cfg(windows)]
async fn connect(endpoint: &str) -> io::Result<impl AsyncRead + AsyncWrite + Unpin> {
    use tokio::net::windows::named_pipe::ClientOptions;
    const ERROR_PIPE_BUSY: i32 = 231;
    loop {
        match ClientOptions::new().open(endpoint) {
            Err(e) if e.raw_os_error() == Some(ERROR_PIPE_BUSY) => {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            result => return result,
        }
    }
}

#[cfg(unix)]
async fn connect(endpoint: &str) -> io::Result<impl AsyncRead + AsyncWrite + Unpin> {
    tokio::net::UnixStream::connect(endpoint).await
}

impl LocalRegistry {
    pub fn new(dir: PathBuf) -> Self {
        Self { dir }
    }

    /// `~/.omp/run/collab-hosts`, with `$PI_CONFIG_DIR` in place of `.omp`.
    pub fn default_dir() -> Option<PathBuf> {
        let config = std::env::var("PI_CONFIG_DIR").unwrap_or_default();
        let config = if config.is_empty() { ".omp" } else { &config };
        Some(dirs::home_dir()?.join(config).join("run/collab-hosts"))
    }

    async fn metadata(&self, name: &str) -> Option<Metadata> {
        let text = tokio::fs::read(self.dir.join(name)).await.ok()?;
        serde_json::from_slice::<Metadata>(&text)
            .ok()
            .filter(|m| m.version == VERSION)
    }
}

async fn ask(host: &Metadata, mut request: Value) -> Option<Value> {
    request["v"] = VERSION.into();
    request["token"] = host.token.as_str().into();
    let answer = async {
        let mut stream = connect(&host.endpoint).await?;
        stream.write_all(format!("{request}\n").as_bytes()).await?;
        let mut line = Vec::new();
        let mut reader = BufReader::new(stream).take(MAX_RESPONSE);
        reader.read_until(b'\n', &mut line).await?;
        io::Result::Ok(line)
    };
    let line = tokio::time::timeout(TIMEOUT, answer).await.ok()?.ok()?;
    let answer: Value = serde_json::from_slice(&line).ok()?;
    (answer["ok"] == true).then_some(answer)
}

#[async_trait]
impl Registry for LocalRegistry {
    async fn rooms(&self) -> Vec<String> {
        let mut names = Vec::new();
        let Ok(mut dir) = tokio::fs::read_dir(&self.dir).await else {
            return names;
        };
        while let Ok(Some(entry)) = dir.next_entry().await {
            if let Ok(name) = entry.file_name().into_string()
                && name.ends_with(".json")
            {
                names.push(name);
            }
        }
        names
    }

    async fn view_link(&self, name: &str) -> Option<String> {
        let host = self.metadata(name).await?;
        let state = ask(&host, json!({"op": "snapshot"})).await?;
        let generation = &state["snapshot"]["generation"];
        let request = json!({"op": "link", "access": "view", "generation": generation});
        let answer = ask(&host, request).await?;
        answer["url"].as_str().map(String::from)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Answers every connection the way `omp` 19.9 does.
    async fn serve_one(stream: impl AsyncRead + AsyncWrite + Unpin) {
        let mut stream = BufReader::new(stream);
        let mut line = String::new();
        stream.read_line(&mut line).await.unwrap();
        let request: Value = serde_json::from_str(&line).unwrap();
        let answer = if request["v"] != 1 || request["token"] != "secret" {
            json!({"ok": false, "v": 1, "error": "authentication_failed"})
        } else if request["op"] == "snapshot" {
            json!({"ok": true, "v": 1, "snapshot": {"generation": 3}})
        } else if request["generation"] == 3 && request["access"] == "view" {
            json!({"ok": true, "v": 1, "url": "https://deck.test/#room.key"})
        } else {
            json!({"ok": false, "v": 1, "error": "stale_generation"})
        };
        let answer = format!("{answer}\n");
        stream.write_all(answer.as_bytes()).await.unwrap();
        // Let the client read it before the endpoint goes away.
        let _ = stream.read(&mut [0; 1]).await;
    }

    #[cfg(windows)]
    fn host(_dir: &std::path::Path) -> String {
        use tokio::net::windows::named_pipe::ServerOptions;
        let endpoint = format!(r"\\.\pipe\omp-deck-test-{}", std::process::id());
        let mut server = ServerOptions::new().create(&endpoint).unwrap();
        let name = endpoint.clone();
        tokio::spawn(async move {
            loop {
                server.connect().await.unwrap();
                let next = ServerOptions::new().create(&name).unwrap();
                tokio::spawn(serve_one(std::mem::replace(&mut server, next)));
            }
        });
        endpoint
    }

    #[cfg(unix)]
    fn host(dir: &std::path::Path) -> String {
        let endpoint = dir.join("host.sock");
        let server = tokio::net::UnixListener::bind(&endpoint).unwrap();
        tokio::spawn(async move {
            while let Ok((stream, _)) = server.accept().await {
                tokio::spawn(serve_one(stream));
            }
        });
        endpoint.to_str().unwrap().to_string()
    }

    #[tokio::test]
    async fn links_come_from_live_hosts_of_a_known_version_only() {
        let dir = tempfile::tempdir().unwrap();
        let endpoint = host(dir.path());
        let publish = |name: &str, version: u64, endpoint: &str, token: &str| {
            let metadata = json!({"version": version, "endpoint": endpoint, "token": token});
            std::fs::write(dir.path().join(name), metadata.to_string()).unwrap();
        };
        publish("live.json", 1, &endpoint, "secret");
        publish("newer.json", 2, &endpoint, "secret");
        publish("denied.json", 1, &endpoint, "wrong");
        publish("gone.json", 1, &format!("{endpoint}-gone"), "secret");
        publish("half.json.tmp", 1, &endpoint, "secret");

        let registry = LocalRegistry::new(dir.path().to_path_buf());
        let mut rooms = registry.rooms().await;
        rooms.sort();
        assert_eq!(
            rooms,
            ["denied.json", "gone.json", "live.json", "newer.json"]
        );
        let link = registry.view_link("live.json").await;
        assert_eq!(link.as_deref(), Some("https://deck.test/#room.key"));
        for name in ["denied.json", "gone.json", "newer.json", "missing.json"] {
            assert_eq!(registry.view_link(name).await, None, "{name}");
        }
        let nowhere = LocalRegistry::new(dir.path().join("none"));
        assert!(nowhere.rooms().await.is_empty());
    }
}
