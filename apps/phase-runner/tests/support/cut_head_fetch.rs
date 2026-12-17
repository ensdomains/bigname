//! A JSON-RPC endpoint in front of another that drops the connection part-way through the
//! response body of a head fetch, as a hosted provider sometimes does. Every other request
//! passes through to the endpoint behind it.

use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use anyhow::Result;
use serde_json::Value;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    task::JoinHandle,
};

pub struct CutHeadFetch {
    pub endpoint: String,
    cuts: Arc<AtomicUsize>,
    server: JoinHandle<()>,
}

impl Drop for CutHeadFetch {
    fn drop(&mut self) {
        self.server.abort();
    }
}

impl CutHeadFetch {
    /// Cuts the next `cuts` head fetches (`eth_getBlockByNumber` for `latest`) and forwards
    /// every other request to `upstream`, an `http://host:port/` endpoint.
    pub async fn spawn(upstream: &str, cuts: usize) -> Result<Self> {
        let upstream = upstream
            .trim_start_matches("http://")
            .trim_end_matches('/')
            .to_owned();
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let endpoint = format!("http://{}/", listener.local_addr()?);
        let cuts = Arc::new(AtomicUsize::new(cuts));
        let remaining = Arc::clone(&cuts);
        let server = tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let upstream = upstream.clone();
                let remaining = Arc::clone(&remaining);
                tokio::spawn(async move {
                    let _ = answer(client, &upstream, &remaining).await;
                });
            }
        });
        Ok(Self {
            endpoint,
            cuts,
            server,
        })
    }

    pub fn cut_next(&self, fetches: usize) {
        self.cuts.store(fetches, Ordering::SeqCst);
    }

    /// Zero once every cut asked for was served.
    pub fn cuts_left(&self) -> usize {
        self.cuts.load(Ordering::SeqCst)
    }
}

/// Serves one request per connection. A forwarded answer asks the client to close it.
async fn answer(mut client: TcpStream, upstream: &str, cuts: &AtomicUsize) -> std::io::Result<()> {
    let Some(body) = read_body(&mut client).await? else {
        return Ok(());
    };
    let head_fetch = serde_json::from_slice::<Value>(&body).is_ok_and(|call| {
        call["method"] == "eth_getBlockByNumber" && call["params"][0] == "latest"
    });
    if head_fetch
        && cuts
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            })
            .is_ok()
    {
        // The headers and one whole chunk arrive, then the connection closes where the next
        // chunk-size line belongs.
        let chunk = r#"{"jsonrpc":"2.0","id":1,"#;
        let cut = format!(
            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\n\
             transfer-encoding: chunked\r\n\r\n{:x}\r\n{chunk}\r\n",
            chunk.len()
        );
        return client.write_all(cut.as_bytes()).await;
    }
    let mut server = TcpStream::connect(upstream).await?;
    let request = format!(
        "POST / HTTP/1.1\r\nhost: {upstream}\r\ncontent-type: application/json\r\n\
         content-length: {}\r\nconnection: close\r\n\r\n",
        body.len()
    );
    server.write_all(request.as_bytes()).await?;
    server.write_all(&body).await?;
    let mut response = Vec::new();
    server.read_to_end(&mut response).await?;
    client.write_all(&response).await
}

async fn read_body(socket: &mut TcpStream) -> std::io::Result<Option<Vec<u8>>> {
    let mut buffer = Vec::new();
    let mut chunk = [0_u8; 4096];
    loop {
        if let Some(end) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
            let length = String::from_utf8_lossy(&buffer[..end])
                .lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    if name.eq_ignore_ascii_case("content-length") {
                        value.trim().parse::<usize>().ok()
                    } else {
                        None
                    }
                })
                .unwrap_or(0);
            let start = end + 4;
            if buffer.len() >= start + length {
                return Ok(Some(buffer[start..start + length].to_vec()));
            }
        }
        let read = socket.read(&mut chunk).await?;
        if read == 0 {
            return Ok(None);
        }
        buffer.extend_from_slice(&chunk[..read]);
    }
}
