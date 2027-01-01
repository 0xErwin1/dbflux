//! Turning a fresh connection into an agent's MCP stream.

use dbflux_ipc::daemon_socket::{
    MAX_FRAME_BYTES, OperatorCapability, OperatorOp, OperatorReply, OperatorRequest,
    OperatorResponse,
};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt as _, BufReader};

use super::frame::FrameReader;
use super::{
    ClientConfig, ClientError, HELLO_ID, encode_frame, frame_error, parse_hello_reply, printable,
    send_hello,
};
use crate::agent_session::AgentSessionError;

type Sink = Box<dyn AsyncWrite + Send + Unpin>;

/// Performs the handshake and asks for `agent`'s session. Returns the stream
/// with every byte after the machine's answer still in it.
///
/// The hello declares nothing but agent sessions, so the machine pushes no
/// event and the next frame can only be the answer.
pub(crate) async fn start_agent_session<R>(
    reader: R,
    writer: Sink,
    config: &ClientConfig,
    agent: &str,
) -> Result<(BufReader<R>, Sink), AgentSessionError>
where
    R: AsyncRead + Unpin,
{
    let mut sink = writer;
    let mut frames = FrameReader::new(reader, MAX_FRAME_BYTES);

    send_hello(&mut sink, config, &[OperatorCapability::AgentSession]).await?;
    let hello_frame = next_answer(&mut frames, config).await?;
    let (nonce, hello) = parse_hello_reply(&hello_frame)?;

    if !hello
        .capabilities
        .contains(&OperatorCapability::AgentSession)
    {
        return Err(ClientError::CapabilityUnavailable {
            capability: OperatorCapability::AgentSession,
        }
        .into());
    }

    let id = HELLO_ID + 1;
    let request = encode_frame(&OperatorRequest {
        id,
        sequence: Some(1),
        session_nonce: Some(nonce),
        op: OperatorOp::AgentSession {
            client: agent.to_string(),
        },
    })?;
    async {
        sink.write_all(&request).await?;
        sink.flush().await
    }
    .await
    .map_err(|error| ClientError::Io(error.to_string()))?;

    let answer = next_answer(&mut frames, config).await?;
    read_answer(&answer, id, agent)?;
    Ok((frames.into_inner(), sink))
}

async fn next_answer<R: AsyncRead + Unpin>(
    frames: &mut FrameReader<R>,
    config: &ClientConfig,
) -> Result<zeroize::Zeroizing<Vec<u8>>, ClientError> {
    tokio::time::timeout(config.hello_timeout, frames.next_frame())
        .await
        .map_err(|_| ClientError::HelloTimeout)?
        .map_err(frame_error)?
        .ok_or_else(|| {
            ClientError::Io("the server closed the connection before answering".to_string())
        })
}

fn read_answer(frame: &[u8], id: u64, agent: &str) -> Result<(), AgentSessionError> {
    let response: OperatorResponse = serde_json::from_slice(frame).map_err(|_| {
        ClientError::Protocol("the answer to agent_session is not valid".to_string())
    })?;
    if response.id != id {
        return Err(
            ClientError::Protocol("the server answered another request".to_string()).into(),
        );
    }
    match response.reply {
        OperatorReply::AgentSessionStarted { client } if client == agent => Ok(()),
        OperatorReply::AgentSessionStarted { .. } => Err(ClientError::Protocol(
            "the server started a session for another client".to_string(),
        )
        .into()),
        OperatorReply::Error { code, message, .. } => Err(AgentSessionError::Refused {
            code: printable(&code, 64),
            message: printable(&message, 200),
        }),
        _ => Err(ClientError::Protocol(
            "the server answered agent_session with something else".to_string(),
        )
        .into()),
    }
}
