//! Which provider failures a request retries before it gives up, and how the error that
//! remains is classified. Each endpoint answers its Nth connection with the Nth scripted reply.

use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

use super::*;
use crate::test_chain::{self, CUT_BODIES, Tamper, TestChain, read_request_body};

/// Every attempt the provider makes before it returns a retryable error.
const ATTEMPTS: usize = 5;

#[derive(Clone, Copy)]
enum Reply {
    /// The headers and one whole chunk, then a close where the next chunk-size line belongs.
    CutAtChunkSize(&'static str),
    /// `content-length: 100` and ten bytes of body, then a close.
    ShortOfLength,
    /// `content-length: 100` and ten bytes of body, then a reset.
    ResetMidBody,
    /// A close once the request is read, before any byte of the response.
    CloseBeforeResponse,
    /// A complete response with this status line and body.
    Complete(&'static str, &'static str),
    /// A complete response that answers every call with block 9.
    Blocks,
}

struct Node {
    provider: JsonRpcProvider,
    listener: tokio::task::JoinHandle<()>,
}

impl Drop for Node {
    fn drop(&mut self) {
        self.listener.abort();
    }
}

/// Answers the Nth connection with `script[N]`, and every later one with the last reply.
async fn serve(script: &'static [Reply]) -> Result<Node> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let provider = JsonRpcProvider::new(&format!("http://{}/", listener.local_addr()?))?;
    let last = *script.last().expect("a script has a reply");
    let listener = tokio::spawn(async move {
        let mut replies = script.iter().copied();
        while let Ok((socket, _)) = listener.accept().await {
            tokio::spawn(answer(socket, replies.next().unwrap_or(last)));
        }
    });
    Ok(Node { provider, listener })
}

async fn answer(mut socket: TcpStream, reply: Reply) -> std::io::Result<()> {
    let request = if matches!(reply, Reply::ResetMidBody) {
        leave_body_unread(&mut socket).await?;
        Value::Null
    } else {
        read_request_body(&mut socket)
            .await
            .and_then(|body| serde_json::from_str(&body).ok())
            .unwrap_or(Value::Null)
    };
    let response = match reply {
        Reply::CutAtChunkSize(status) => {
            let chunk = r#"{"jsonrpc":"2.0","id":1,"#;
            format!(
                "HTTP/1.1 {status}\r\ncontent-type: application/json\r\n\
                 transfer-encoding: chunked\r\n\r\n{:x}\r\n{chunk}\r\n",
                chunk.len()
            )
        }
        Reply::ShortOfLength | Reply::ResetMidBody => {
            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 100\r\n\r\n\
             {\"jsonrpc\""
                .to_owned()
        }
        Reply::CloseBeforeResponse => String::new(),
        Reply::Complete(status, body) => complete(status, body),
        Reply::Blocks => {
            let response = match request.as_array() {
                Some(calls) => Value::Array(calls.iter().map(block_answer).collect()),
                None => block_answer(&request),
            };
            complete("200 OK", &response.to_string())
        }
    };
    socket.write_all(response.as_bytes()).await?;
    if matches!(reply, Reply::ResetMidBody) {
        // Let the client read the headers before the close resets the connection.
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    Ok(())
}

/// Reads the request headers only. Closing a socket whose received data is unread sends a
/// reset, not an orderly end of stream.
async fn leave_body_unread(socket: &mut TcpStream) -> std::io::Result<()> {
    let mut headers = Vec::new();
    while !headers.ends_with(b"\r\n\r\n") {
        headers.push(socket.read_u8().await?);
    }
    let mut body = [0_u8; 1];
    socket.peek(&mut body).await?;
    Ok(())
}

fn complete(status: &str, body: &str) -> String {
    format!(
        "HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\
         connection: close\r\n\r\n{body}",
        body.len()
    )
}

fn block_answer(call: &Value) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": call["id"],
        "result": {
            "number": "0x9",
            "hash": format!("0x{:064x}", 9),
            "parentHash": format!("0x{:064x}", 8),
            "timestamp": "0x1",
        },
    })
}

/// The error as the live head fetch classifies it.
fn classified(error: anyhow::Error) -> crate::IngestError {
    provider_error("failed to fetch live target heads", error)
}

/// The head fetch fails after every attempt, and the error that remains is transient.
async fn assert_retried_as_transient(node: &Node, cause: &str) {
    let error = node
        .provider
        .heads()
        .await
        .expect_err("every attempt fails");
    assert_eq!(node.provider.request_attempts(), ATTEMPTS, "{error:#}");
    assert!(format!("{error:#}").contains(cause), "{error:#}");
    assert!(is_retryable(&error), "{error:#}");
    assert_eq!(classified(error).kind(), crate::ErrorKind::Transient);
}

/// The head fetch fails on its first attempt, and the error is a data error.
async fn assert_terminal_after_one_attempt(node: &Node, cause: &str) {
    let error = node
        .provider
        .heads()
        .await
        .expect_err("the answer is refused");
    assert_eq!(node.provider.request_attempts(), 1, "{error:#}");
    assert!(format!("{error:#}").contains(cause), "{error:#}");
    assert!(!is_retryable(&error), "{error:#}");
    assert_eq!(classified(error).kind(), crate::ErrorKind::DataIntegrity);
}

#[tokio::test]
async fn a_body_cut_at_a_chunk_size_line_is_retried() -> Result<()> {
    let node = serve(&[Reply::CutAtChunkSize("200 OK")]).await?;
    assert_retried_as_transient(&node, "failed to read JSON-RPC response").await;
    Ok(())
}

#[tokio::test]
async fn a_body_shorter_than_its_content_length_is_retried() -> Result<()> {
    let node = serve(&[Reply::ShortOfLength]).await?;
    assert_retried_as_transient(&node, "failed to read JSON-RPC response").await;
    Ok(())
}

#[tokio::test]
async fn a_connection_reset_mid_body_is_retried() -> Result<()> {
    let node = serve(&[Reply::ResetMidBody]).await?;
    assert_retried_as_transient(&node, "failed to read JSON-RPC response").await;
    Ok(())
}

#[tokio::test]
async fn a_head_fetch_cut_once_is_answered_on_its_next_attempt() -> Result<()> {
    let node = serve(&[Reply::CutAtChunkSize("200 OK"), Reply::Blocks]).await?;
    let heads = node.provider.heads().await?;
    assert_eq!(heads.latest.number, 9);
    assert_eq!(
        (
            heads.safe.map(|block| block.number),
            heads.finalized.map(|block| block.number)
        ),
        (Some(9), Some(9))
    );
    // The cut attempt, its retry, then the safe and finalized reads.
    assert_eq!(node.provider.request_attempts(), 4);
    Ok(())
}

#[tokio::test]
async fn no_available_upstreams_is_retried() -> Result<()> {
    let node = serve(&[Reply::Complete(
        "200 OK",
        r#"{"jsonrpc":"2.0","id":1,"error":{"code":1,"message":"no available upstreams to process a request"}}"#,
    )])
    .await?;
    assert_retried_as_transient(&node, "1: no available upstreams to process a request").await;
    Ok(())
}

#[tokio::test]
async fn a_gateway_400_saying_no_available_upstreams_is_retried() -> Result<()> {
    let node = serve(&[Reply::Complete(
        "400 Bad Request",
        r#"{"message":"no available upstreams to process a request"}"#,
    )])
    .await?;
    assert_retried_as_transient(&node, "provider request failed with HTTP 400 Bad Request").await;
    Ok(())
}

#[tokio::test]
async fn a_permanent_rejection_that_mentions_upstreams_is_not_retried() -> Result<()> {
    let node = serve(&[Reply::Complete(
        "403 Forbidden",
        "No available upstreams for this API key",
    )])
    .await?;
    assert_terminal_after_one_attempt(&node, "provider request failed with HTTP 403 Forbidden")
        .await;
    Ok(())
}

#[tokio::test]
async fn a_complete_body_that_is_not_json_is_not_retried() -> Result<()> {
    for script in [
        &[Reply::Complete("200 OK", "<html>maintenance</html>")],
        &[Reply::Complete("200 OK", r#"{"jsonrpc":"2.0","id":1,"#)],
    ] {
        let node = serve(script).await?;
        assert_terminal_after_one_attempt(&node, "failed to decode JSON-RPC response").await;
    }
    Ok(())
}

#[tokio::test]
async fn another_json_rpc_error_is_not_retried() -> Result<()> {
    let node = serve(&[Reply::Complete(
        "200 OK",
        r#"{"jsonrpc":"2.0","id":1,"error":{"code":-32601,"message":"the method eth_getBlockByNumber does not exist/is not available"}}"#,
    )])
    .await?;
    assert_terminal_after_one_attempt(&node, "-32601: the method").await;
    Ok(())
}

#[tokio::test]
async fn an_answer_with_neither_a_result_nor_an_error_is_not_retried() -> Result<()> {
    let node = serve(&[Reply::Complete("200 OK", r#"{"jsonrpc":"2.0","id":1}"#)]).await?;
    assert_terminal_after_one_attempt(
        &node,
        "provider returned neither a result nor an error for eth_getBlockByNumber",
    )
    .await;
    Ok(())
}

#[tokio::test]
async fn an_http_status_outside_the_retry_list_is_not_retried() -> Result<()> {
    let node = serve(&[Reply::Complete("400 Bad Request", "invalid JSON")]).await?;
    assert_terminal_after_one_attempt(&node, "provider request failed with HTTP 400").await;
    Ok(())
}

#[tokio::test]
async fn a_server_error_whose_body_is_cut_is_retried() -> Result<()> {
    let node = serve(&[Reply::CutAtChunkSize("500 Internal Server Error")]).await?;
    assert_retried_as_transient(&node, "failed to read JSON-RPC response").await;
    Ok(())
}

#[tokio::test]
async fn a_refused_connection_is_retried() -> Result<()> {
    let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
    let endpoint = format!("http://{}/", listener.local_addr()?);
    drop(listener);
    let provider = JsonRpcProvider::new(&endpoint)?;
    let error = provider.heads().await.expect_err("nothing listens");
    assert_eq!(provider.request_attempts(), ATTEMPTS, "{error:#}");
    assert!(is_retryable(&error), "{error:#}");
    assert_eq!(classified(error).kind(), crate::ErrorKind::Transient);
    Ok(())
}

#[tokio::test]
async fn a_connection_closed_before_the_response_is_retried() -> Result<()> {
    let node = serve(&[Reply::CloseBeforeResponse]).await?;
    assert_retried_as_transient(&node, "failed to send JSON-RPC request").await;
    Ok(())
}

/// A narrower block range does not help while the chain check gets no answer either.
#[tokio::test]
async fn a_chain_check_that_times_out_is_not_a_timed_out_answer() -> Result<()> {
    let node = serve(&[Reply::Complete("504 Gateway Timeout", "")]).await?;
    let error = node.provider.heads().await.expect_err("no answer");
    assert!(request::answer_timed_out(&error), "{error:#}");
    let guarded = node
        .provider
        .clone()
        .with_chain_check(ExpectedRpcChain::new(
            "ethereum-mainnet",
            "primary",
            RpcChainCheck::Full,
        )?);
    let error = guarded.ensure_chain().await.expect_err("no answer");
    assert!(is_retryable(&error), "{error:#}");
    assert!(!request::answer_timed_out(&error), "{error:#}");
    Ok(())
}

#[test]
fn a_chain_mismatch_is_a_configuration_error_whatever_its_text() {
    let error = anyhow::Error::new(RpcChainMismatch {
        chain: "ethereum-mainnet".to_owned(),
        source_key: "primary".to_owned(),
        expected_chain_id: 1,
        observed_chain_id: Some(11_155_111),
        expected_genesis_hash: None,
        observed_genesis_hash: None,
    })
    .context("connection reset while reading the response body");
    assert!(!is_retryable(&error));
    assert_eq!(classified(error).kind(), crate::ErrorKind::Configuration);
}

#[tokio::test]
async fn a_complete_answer_without_the_latest_block_is_not_retried() -> Result<()> {
    let node = serve(&[Reply::Complete(
        "200 OK",
        r#"{"jsonrpc":"2.0","id":1,"result":null}"#,
    )])
    .await?;
    assert_terminal_after_one_attempt(&node, "provider did not return a latest block").await;
    Ok(())
}

#[tokio::test]
async fn a_batch_whose_body_is_always_cut_falls_back_to_single_calls() -> Result<()> {
    let chain = TestChain::synthetic(1_000, 4, 1);
    let node = test_chain::serve(chain.clone(), Tamper::CutBatchBodies).await?;
    let numbers = (1_000..1_004).collect::<Vec<_>>();
    assert_eq!(node.provider.resolve(&numbers).await?, chain.resolved());
    assert_eq!(
        node.counts.get(CUT_BODIES),
        ATTEMPTS,
        "batch attempts before the fallback"
    );
    assert_eq!(node.counts.get("eth_getBlockByNumber"), numbers.len());
    Ok(())
}

#[tokio::test]
async fn block_receipts_whose_body_is_always_cut_fall_back_to_transaction_receipts() -> Result<()> {
    let chain = TestChain::synthetic(1_000, 1, 1);
    let resolved = chain.resolved();
    let reference = test_chain::serve(chain.clone(), Tamper::None).await?;
    let expected = reference.provider.bundles(&resolved).await?;
    let node = test_chain::serve(chain, Tamper::CutBlockReceiptsBodies).await?;
    assert_eq!(node.provider.bundles(&resolved).await?, expected);
    assert_eq!(
        node.counts.get(CUT_BODIES),
        ATTEMPTS,
        "block receipt attempts before the fallback"
    );
    assert_eq!(
        node.counts.get("eth_getTransactionReceipt"),
        expected[0].transactions.len()
    );
    Ok(())
}
