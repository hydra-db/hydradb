//! The Bolt version handshake, both ends.
//!
//! Plain version proposals are matched by `boltr`. The manifest proposal
//! (Bolt 5.7+) is answered here, because boltr has no manifest negotiation:
//! without it a driver that offers only the manifest, or whose plain ranges
//! miss 5.1 to 5.4, would be refused. Proposals are honoured in the order the
//! client sent them, so a manifest wins only when no plain proposal before it
//! matches.

use boltr::error::BoltError;
use boltr::server::handshake::default_client_proposals;
use boltr::version::{encode_version, negotiate_version, NO_VERSION};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use super::{BOLT_MAGIC, BOLT_MANIFEST_V1, BOLT_SUPPORTED_VERSIONS};

/// Answer a client's handshake. Returns the agreed `(major, minor)`.
pub async fn server_handshake<S>(stream: &mut S) -> Result<(u8, u8), BoltError>
where
    S: AsyncRead + AsyncWrite + Unpin + ?Sized,
{
    let mut magic = [0_u8; 4];
    stream.read_exact(&mut magic).await?;
    if magic != BOLT_MAGIC {
        return Err(BoltError::Protocol("invalid Bolt magic preamble".to_string()));
    }
    let mut proposals = [0_u8; 16];
    stream.read_exact(&mut proposals).await?;
    match choose(&proposals) {
        Choice::Plain((major, minor)) => {
            stream.write_all(&encode_version(major, minor)).await?;
            stream.flush().await?;
            Ok((major, minor))
        }
        Choice::Manifest => manifest_handshake(stream).await,
        Choice::None => {
            stream.write_all(&NO_VERSION).await?;
            stream.flush().await?;
            Err(BoltError::Protocol("no compatible Bolt protocol version".to_string()))
        }
    }
}

enum Choice {
    Plain((u8, u8)),
    Manifest,
    None,
}

/// The first proposal we can serve, in the client's order.
fn choose(proposals: &[u8; 16]) -> Choice {
    let manifest = proposals
        .as_chunks::<4>()
        .0
        .iter()
        .position(|proposal| *proposal == BOLT_MANIFEST_V1);
    let mut before_manifest = [0_u8; 16];
    let plain = match manifest {
        Some(index) => {
            before_manifest[..index * 4].copy_from_slice(&proposals[..index * 4]);
            &before_manifest
        }
        None => proposals,
    };
    match (negotiate_version(plain), manifest) {
        (Some(version), _) => Choice::Plain(version),
        (None, Some(_)) => Choice::Manifest,
        (None, None) => Choice::None,
    }
}

/// Offer 5.4 back to 5.1 with no capabilities, then read the client's pick.
///
/// The offer leaves in one write. The JavaScript driver (`neo4j-driver` 5.x)
/// parses the offer from the first TCP segment it receives. When separate
/// writes reach it as more than one segment, it reads past the end of that
/// segment and fails the connection with `RangeError [ERR_OUT_OF_RANGE]`.
async fn manifest_handshake<S>(stream: &mut S) -> Result<(u8, u8), BoltError>
where
    S: AsyncRead + AsyncWrite + Unpin + ?Sized,
{
    let mut offer = BOLT_MANIFEST_V1.to_vec();
    push_varint(&mut offer, 1);
    offer.extend_from_slice(&[0, 3, 4, 5]);
    push_varint(&mut offer, 0);
    stream.write_all(&offer).await?;
    stream.flush().await?;
    let mut selected = [0_u8; 4];
    stream.read_exact(&mut selected).await?;
    let capabilities = read_varint(stream).await?;
    let version = (selected[..2] == [0, 0])
        .then_some((selected[3], selected[2]))
        .filter(|version| BOLT_SUPPORTED_VERSIONS.contains(version) && capabilities == 0);
    version.ok_or_else(|| BoltError::Protocol("client selected an unsupported manifest version or capability".to_string()))
}

fn push_varint(buffer: &mut Vec<u8>, mut value: u64) {
    loop {
        let mut byte = (value & 0x7f) as u8;
        value >>= 7;
        if value != 0 {
            byte |= 0x80;
        }
        buffer.push(byte);
        if value == 0 {
            return;
        }
    }
}

async fn read_varint<S>(stream: &mut S) -> Result<u64, BoltError>
where
    S: AsyncRead + Unpin + ?Sized,
{
    let mut value = 0_u64;
    for index in 0..10 {
        let byte = stream.read_u8().await?;
        if index == 9 && byte & 0x7e != 0 {
            return Err(BoltError::Protocol("manifest VarInt is too large".to_string()));
        }
        value |= u64::from(byte & 0x7f) << (index * 7);
        if byte & 0x80 == 0 {
            return Ok(value);
        }
    }
    Err(BoltError::Protocol("manifest VarInt is too large".to_string()))
}

/// Open a connection as a client, proposing 5.4 down to 5.1 (`boltr`'s
/// default proposal). Returns the version the server picked, refusing one
/// outside the versions HydraDB speaks.
pub async fn client_handshake<S>(stream: &mut S) -> Result<(u8, u8), BoltError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let selected = boltr::server::handshake::client_handshake(stream, &default_client_proposals()).await?;
    if BOLT_SUPPORTED_VERSIONS.contains(&selected) {
        Ok(selected)
    } else {
        Err(BoltError::Protocol(format!(
            "server selected unsupported Bolt version {selected:?}"
        )))
    }
}

#[cfg(test)]
mod tests {
    use std::pin::Pin;
    use std::sync::{Arc, Mutex};
    use std::task::{Context, Poll};

    use tokio::io::{duplex, AsyncReadExt, AsyncWriteExt, ReadBuf};

    use super::*;

    /// A stream that records the size of each write, so a test can check how
    /// a response is split into writes, and not only which bytes it holds.
    struct WriteSizes<S> {
        inner: S,
        sizes: Arc<Mutex<Vec<usize>>>,
    }

    impl<S: AsyncRead + Unpin> AsyncRead for WriteSizes<S> {
        fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.inner).poll_read(cx, buf)
        }
    }

    impl<S: AsyncWrite + Unpin> AsyncWrite for WriteSizes<S> {
        fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<std::io::Result<usize>> {
            let poll = Pin::new(&mut self.inner).poll_write(cx, buf);
            if let Poll::Ready(Ok(written)) = &poll {
                self.sizes.lock().unwrap().push(*written);
            }
            poll
        }

        fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.inner).poll_flush(cx)
        }

        fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.inner).poll_shutdown(cx)
        }
    }

    /// The proposal `neo4j-driver` 5.28 sends: the manifest, then 5.8 down to
    /// 5.0, 4.4 down to 4.2, and 3.0. No plain range reaches 5.1 to 5.4 with
    /// the manifest first, so the server answers with the manifest offer.
    const JS_DRIVER_PROPOSALS: [u8; 16] = [0, 0, 1, 0xff, 0, 8, 8, 5, 0, 2, 4, 4, 0, 0, 0, 3];

    #[tokio::test]
    async fn manifest_offer_is_one_write() {
        let (mut client, server) = duplex(64);
        let sizes = Arc::new(Mutex::new(Vec::new()));
        let mut server = WriteSizes {
            inner: server,
            sizes: Arc::clone(&sizes),
        };
        let server_task = tokio::spawn(async move { server_handshake(&mut server).await });

        client.write_all(&BOLT_MAGIC).await.unwrap();
        client.write_all(&JS_DRIVER_PROPOSALS).await.unwrap();
        let mut offer = [0_u8; 10];
        client.read_exact(&mut offer).await.unwrap();
        // Manifest v1, one range, 5.4 down to 5.1, no capabilities.
        assert_eq!(offer, [0, 0, 1, 0xff, 1, 0, 3, 4, 5, 0]);
        assert_eq!(
            sizes.lock().unwrap().as_slice(),
            &[10],
            "the manifest offer must leave in one write"
        );

        // The driver picks 5.4 with no capabilities.
        client.write_all(&[0, 0, 4, 5, 0]).await.unwrap();
        assert_eq!(server_task.await.unwrap().unwrap(), (5, 4));
    }
}
