//! Local control-plane IPC server and client:
//! - Windows: Named Pipe (`\\.\pipe\capy-<hash>`)
//! - Unix: Unix Domain Socket (`~/.capy/run/capyd.sock`)

use capy_core::{CapyError, CapyResult, JsonRpcRequest, JsonRpcResponse};
use serde_json::Value;
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};

pub trait ControlHandler: Send + Sync + 'static {
    fn handle(
        &self,
        method: String,
        params: Value,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = CapyResult<Value>> + Send>>;
}

async fn serve_stream<S>(stream: S, handler: Arc<dyn ControlHandler>)
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    let (reader, mut writer) = tokio::io::split(stream);
    let mut lines = BufReader::new(reader).lines();
    while let Ok(Some(line)) = lines.next_line().await {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let resp = match serde_json::from_str::<JsonRpcRequest>(line) {
            Ok(req) => match handler.handle(req.method, req.params).await {
                Ok(result) => JsonRpcResponse::ok(req.id, result),
                Err(e) => JsonRpcResponse::err(req.id, e.status_code() as i32, e.to_string()),
            },
            Err(e) => JsonRpcResponse::err(Value::Null, -32700, format!("parse error: {e}")),
        };
        let mut out = serde_json::to_string(&resp).unwrap_or_default();
        out.push('\n');
        if writer.write_all(out.as_bytes()).await.is_err() {
            break;
        }
        let _ = writer.flush().await;
    }
}

#[cfg(windows)]
pub async fn run_ipc_server(endpoint: String, handler: Arc<dyn ControlHandler>) -> CapyResult<()> {
    use tokio::net::windows::named_pipe::ServerOptions;
    let mut server = ServerOptions::new()
        .first_pipe_instance(true)
        .create(&endpoint)
        .map_err(|e| CapyError::Ipc(format!("failed to create named pipe '{endpoint}': {e}")))?;

    loop {
        if let Err(e) = server.connect().await {
            tracing::error!("IPC named pipe connect error: {e}");
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            continue;
        }
        let connected = server;
        server = match ServerOptions::new().create(&endpoint) {
            Ok(next) => next,
            Err(e) => {
                tracing::error!("IPC failed creating next pipe instance: {e}");
                break;
            }
        };
        let h = handler.clone();
        tokio::spawn(async move {
            serve_stream(connected, h).await;
        });
    }
    Ok(())
}

#[cfg(unix)]
pub async fn run_ipc_server(endpoint: String, handler: Arc<dyn ControlHandler>) -> CapyResult<()> {
    use tokio::net::UnixListener;
    let _ = std::fs::remove_file(&endpoint);
    let listener = UnixListener::bind(&endpoint)
        .map_err(|e| CapyError::Ipc(format!("failed to bind UDS '{endpoint}': {e}")))?;
    loop {
        match listener.accept().await {
            Ok((stream, _)) => {
                let h = handler.clone();
                tokio::spawn(async move {
                    serve_stream(stream, h).await;
                });
            }
            Err(e) => {
                tracing::error!("IPC UDS accept error: {e}");
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
        }
    }
}

pub async fn ipc_call(endpoint: &str, method: &str, params: Value) -> CapyResult<Value> {
    let req = JsonRpcRequest::new(Value::from(1), method, params);
    let mut wire = serde_json::to_string(&req)
        .map_err(|e| CapyError::Ipc(format!("serialize IPC request failed: {e}")))?;
    wire.push('\n');

    let stream = connect_client(endpoint).await?;
    let (reader, mut writer) = tokio::io::split(stream);
    writer
        .write_all(wire.as_bytes())
        .await
        .map_err(|e| CapyError::Ipc(format!("IPC write failed: {e}")))?;
    writer
        .flush()
        .await
        .map_err(|e| CapyError::Ipc(format!("IPC flush failed: {e}")))?;

    let mut line = String::new();
    let mut br = BufReader::new(reader);
    br.read_line(&mut line)
        .await
        .map_err(|e| CapyError::Ipc(format!("IPC read failed: {e}")))?;

    let resp: JsonRpcResponse = serde_json::from_str(line.trim())
        .map_err(|e| CapyError::Ipc(format!("invalid IPC response: {e}")))?;
    if let Some(err) = resp.error {
        return Err(CapyError::Ipc(err.message));
    }
    Ok(resp.result.unwrap_or(Value::Null))
}

#[cfg(windows)]
async fn connect_client(
    endpoint: &str,
) -> CapyResult<tokio::net::windows::named_pipe::NamedPipeClient> {
    use tokio::net::windows::named_pipe::ClientOptions;
    ClientOptions::new()
        .open(endpoint)
        .map_err(|e| CapyError::Ipc(format!("failed to connect named pipe '{endpoint}': {e}")))
}

#[cfg(unix)]
async fn connect_client(endpoint: &str) -> CapyResult<tokio::net::UnixStream> {
    tokio::net::UnixStream::connect(endpoint)
        .await
        .map_err(|e| CapyError::Ipc(format!("failed to connect UDS '{endpoint}': {e}")))
}
