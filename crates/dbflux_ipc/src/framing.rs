use serde::Serialize;
use serde::de::DeserializeOwned;
use std::io::{self, Read, Write};
use zeroize::{Zeroize, Zeroizing};

/// The most bytes one framed message may carry.
pub const MAX_MSG_SIZE: u32 = 16 * 1024 * 1024;

const READ_CHUNK: usize = 8 * 1024;

/// The bounded first allocation on receive: a forged length never reserves
/// more than this at once.
const FIRST_ALLOCATION: usize = 64 * 1024;

/// A serialized frame, kept in a buffer that wipes every allocation it
/// releases when it grows.
struct FrameBuffer(Zeroizing<Vec<u8>>);

impl FrameBuffer {
    fn new() -> Self {
        Self(Zeroizing::new(Vec::new()))
    }

    fn append(&mut self, chunk: &[u8]) {
        append_zeroized(&mut self.0, chunk);
    }
}

impl Write for FrameBuffer {
    fn write(&mut self, chunk: &[u8]) -> io::Result<usize> {
        self.append(chunk);
        Ok(chunk.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Appends to a zeroizing vector without releasing an unwiped allocation when
/// it grows: the new buffer is allocated first, filled, then the old one is
/// wiped before it is freed.
pub(crate) fn append_zeroized(pending: &mut Zeroizing<Vec<u8>>, chunk: &[u8]) {
    if pending.len() + chunk.len() <= pending.capacity() {
        pending.extend_from_slice(chunk);
        return;
    }
    let capacity = (pending.len() + chunk.len())
        .next_power_of_two()
        .max(READ_CHUNK);
    let mut grown = Zeroizing::new(Vec::with_capacity(capacity));
    grown.extend_from_slice(pending);
    pending.zeroize();
    *pending = grown;
    pending.extend_from_slice(chunk);
}

/// Serializes a message. It can carry a secret value or a login, so the buffer
/// is wiped when dropped and every growth wipes the allocation it releases.
pub(crate) fn encode_msg<T: Serialize>(msg: &T) -> io::Result<Zeroizing<Vec<u8>>> {
    postcard::to_io(msg, FrameBuffer::new())
        .map(|buffer| buffer.0)
        .map_err(io::Error::other)
}

pub fn send_msg<W: Write, T: Serialize>(writer: W, msg: &T) -> io::Result<()> {
    send_encoded(writer, &encode_msg(msg)?)
}

/// Frames a message [`encode_msg`] serialized. Refuses one over
/// [`MAX_MSG_SIZE`] before writing anything.
pub(crate) fn send_encoded<W: Write>(mut writer: W, bytes: &[u8]) -> io::Result<()> {
    let len = u32::try_from(bytes.len())
        .ok()
        .filter(|len| *len <= MAX_MSG_SIZE)
        .ok_or_else(|| io::Error::other("message too large"))?;

    writer.write_all(&len.to_le_bytes())?;
    writer.write_all(bytes)?;
    writer.flush()?;
    Ok(())
}

pub fn recv_msg<R: Read, T: DeserializeOwned>(mut reader: R) -> io::Result<T> {
    let mut len_bytes = [0u8; 4];
    reader.read_exact(&mut len_bytes)?;
    let len = u32::from_le_bytes(len_bytes) as usize;

    if len > MAX_MSG_SIZE as usize {
        return Err(io::Error::other("message too large"));
    }

    let mut buf = Zeroizing::new(Vec::with_capacity(len.min(FIRST_ALLOCATION)));
    let mut chunk = Zeroizing::new([0u8; READ_CHUNK]);
    let mut remaining = len;
    while remaining > 0 {
        let wanted = remaining.min(READ_CHUNK);
        let Some(slice) = chunk.get_mut(..wanted) else {
            break;
        };
        let read = loop {
            match reader.read(slice) {
                Ok(read) => break read,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => return Err(error),
            }
        };
        if read == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "framed message body shorter than announced length",
            ));
        }
        let got = chunk.get(..read).unwrap_or_default();
        append_zeroized(&mut buf, got);
        if let Some(slice) = chunk.get_mut(..read) {
            slice.zeroize();
        }
        remaining -= read;
    }

    postcard::from_bytes(&buf).map_err(io::Error::other)
}

/// Closed app-control messages need much less than the generic IPC cap.
#[cfg(feature = "app-control-client")]
pub const APP_CONTROL_FRAME_CAP: usize = 4096;

/// Frames one app-control message. The client half of app control is a
/// separate feature from telemetry: cancelling an MCP execution needs it too.
#[cfg(feature = "app-control-client")]
pub async fn send_app_control_msg<W: tokio::io::AsyncWrite + Unpin, T: Serialize>(
    writer: &mut W,
    message: &T,
) -> io::Result<()> {
    use tokio::io::AsyncWriteExt;
    // A fixed serialization buffer also bounds outgoing allocation.
    let mut buffer = [0; APP_CONTROL_FRAME_CAP];
    let bytes = postcard::to_slice(message, &mut buffer)
        .map_err(|_| io::Error::other("invalid app-control frame"))?;
    writer
        .write_all(&(bytes.len() as u32).to_le_bytes())
        .await?;
    writer.write_all(bytes).await?;
    writer.flush().await
}

#[cfg(feature = "app-control-client")]
pub async fn recv_app_control_msg<R: tokio::io::AsyncRead + Unpin, T: DeserializeOwned>(
    reader: &mut R,
) -> io::Result<T> {
    use tokio::io::AsyncReadExt;
    let mut header = [0; 4];
    reader.read_exact(&mut header).await?;
    let length = u32::from_le_bytes(header) as usize;
    if length > APP_CONTROL_FRAME_CAP {
        return Err(io::Error::other("app-control frame too large"));
    }
    let mut buffer = [0; APP_CONTROL_FRAME_CAP];
    let frame = buffer
        .get_mut(..length)
        .ok_or_else(|| io::Error::other("app-control frame too large"))?;
    reader.read_exact(frame).await?;
    postcard::from_bytes(frame).map_err(|_| io::Error::other("invalid app-control frame"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[cfg(feature = "app-control-client")]
    #[test]
    fn bounded_async_framing_roundtrip_and_rejections() {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let mut encoded = Vec::new();
            send_app_control_msg(&mut encoded, &42u8).await.unwrap();
            assert_eq!(encoded, vec![1, 0, 0, 0, 42]);
            assert_eq!(
                recv_app_control_msg::<_, u8>(&mut encoded.as_slice())
                    .await
                    .unwrap(),
                42
            );
            // One byte over the cap, header only: the size check must refuse it
            // before any body read, which would otherwise end in UnexpectedEof.
            let too_large = recv_app_control_msg::<_, bool>(&mut [1u8, 16, 0, 0].as_slice())
                .await
                .unwrap_err();
            assert_eq!(too_large.kind(), io::ErrorKind::Other);
            assert_eq!(too_large.to_string(), "app-control frame too large");

            let truncated = recv_app_control_msg::<_, bool>(&mut [1u8, 0, 0, 0].as_slice())
                .await
                .unwrap_err();
            assert_eq!(truncated.kind(), io::ErrorKind::UnexpectedEof);

            let invalid = recv_app_control_msg::<_, bool>(&mut [1u8, 0, 0, 0, 255].as_slice())
                .await
                .unwrap_err();
            assert_eq!(invalid.to_string(), "invalid app-control frame");
            let oversized = vec![0u8; APP_CONTROL_FRAME_CAP];
            assert!(
                send_app_control_msg(&mut Vec::new(), &oversized)
                    .await
                    .is_err()
            );
        });
    }

    #[test]
    fn recv_msg_short_body_returns_unexpected_eof() {
        let announced: u32 = 1024;
        let mut framed = Vec::new();
        framed.extend_from_slice(&announced.to_le_bytes());
        framed.extend_from_slice(&[0u8; 10]);

        let err = recv_msg::<_, Vec<u8>>(Cursor::new(framed)).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
    }

    #[test]
    fn send_recv_roundtrip_near_cap() {
        let payload: Vec<u8> = vec![0xABu8; 4 * 1024 * 1024];
        let mut buf = Vec::new();
        send_msg(&mut buf, &payload).unwrap();
        let decoded: Vec<u8> = recv_msg(Cursor::new(buf)).unwrap();
        assert_eq!(decoded, payload);
    }

    /// A reader that interrupts once after the header, mid-body.
    struct InterruptedOnce {
        data: Vec<u8>,
        position: usize,
        interrupted: bool,
    }

    impl Read for InterruptedOnce {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            if self.position >= 4 && !self.interrupted {
                self.interrupted = true;
                return Err(io::Error::new(io::ErrorKind::Interrupted, "a signal"));
            }
            let left = self.data.len().saturating_sub(self.position);
            let take = left.min(buf.len());
            if let (Some(source), Some(target)) = (
                self.data.get(self.position..self.position + take),
                buf.get_mut(..take),
            ) {
                target.copy_from_slice(source);
            }
            self.position += take;
            Ok(take)
        }
    }

    #[test]
    fn recv_msg_retries_an_interrupted_read() {
        let payload = b"a signal in the middle of a frame".to_vec();
        let mut framed = Vec::new();
        send_msg(&mut framed, &payload).unwrap();
        let reader = InterruptedOnce {
            data: framed,
            position: 0,
            interrupted: false,
        };

        let decoded: Vec<u8> = recv_msg(reader).expect("the whole message arrives");

        assert_eq!(decoded, payload);
    }

    #[test]
    fn recv_msg_rejects_oversized_header() {
        let oversized_len: u32 = MAX_MSG_SIZE + 1;
        let mut framed = Vec::new();
        framed.extend_from_slice(&oversized_len.to_le_bytes());

        let result = recv_msg::<_, Vec<u8>>(Cursor::new(framed));
        assert!(result.is_err());
    }
}
