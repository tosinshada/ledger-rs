//! Length-prefixed codec for client communication.
//!
//! Wire format:
//! [Length (4 bytes, little-endian)][Payload (N bytes)]
//!
//! The payload is rkyv-serialized ClientMessage/ServerMessage.

use bytes::{Buf, BufMut, BytesMut};
use rkyv::util::AlignedVec;
use rkyv::{Archive, Deserialize, Serialize};
use thiserror::Error;
use tokio_util::codec::{Decoder, Encoder};

use crate::core::{Command, CommandResult};

/// Maximum message size (16MB).
const MAX_MESSAGE_SIZE: u32 = 16 * 1024 * 1024;

/// Messages from client to server.
#[derive(Debug, Clone, Archive, Serialize, Deserialize)]
#[rkyv(derive(Debug))]
pub enum ClientMessage {
    /// Execute a command.
    Command {
        request_id: u64,
        command: Command,
    },
    /// Ping for health check.
    Ping { seq: u64 },
}

/// Messages from server to client.
#[derive(Debug, Clone, Archive, Serialize, Deserialize)]
#[rkyv(derive(Debug))]
pub enum ServerMessage {
    /// Command result.
    Response {
        request_id: u64,
        batch_id: u64,
        result: CommandResult,
    },
    /// Pong response.
    Pong { seq: u64 },
    /// Error.
    Error { message: String },
}

/// Codec errors.
#[derive(Debug, Error)]
pub enum CodecError {
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    #[error("message too large: {0} bytes (max {MAX_MESSAGE_SIZE})")]
    MessageTooLarge(u32),

    #[error("serialization error: {0}")]
    Serialization(String),

    #[error("deserialization error: {0}")]
    Deserialization(String),
}

/// Codec for client messages.
pub struct LedgerCodec {
    /// Current state: waiting for length or payload.
    state: DecodeState,
}

enum DecodeState {
    /// Waiting for 4-byte length header.
    Length,
    /// Have length, waiting for payload.
    Payload(u32),
}

impl LedgerCodec {
    pub fn new() -> Self {
        Self {
            state: DecodeState::Length,
        }
    }
}

impl Default for LedgerCodec {
    fn default() -> Self {
        Self::new()
    }
}

impl Decoder for LedgerCodec {
    type Item = ClientMessage;
    type Error = CodecError;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        loop {
            match self.state {
                DecodeState::Length => {
                    if src.len() < 4 {
                        return Ok(None);
                    }

                    let len = u32::from_le_bytes([src[0], src[1], src[2], src[3]]);

                    if len > MAX_MESSAGE_SIZE {
                        return Err(CodecError::MessageTooLarge(len));
                    }

                    src.advance(4);
                    self.state = DecodeState::Payload(len);
                }
                DecodeState::Payload(len) => {
                    if src.len() < len as usize {
                        return Ok(None);
                    }

                    let payload = src.split_to(len as usize);
                    self.state = DecodeState::Length;

                    // Copy to aligned buffer for rkyv (BytesMut may not be aligned)
                    let mut aligned: AlignedVec<16> = AlignedVec::with_capacity(payload.len());
                    aligned.extend_from_slice(&payload);

                    // Deserialize with rkyv
                    let archived =
                        rkyv::access::<ArchivedClientMessage, rkyv::rancor::Error>(&aligned)
                            .map_err(|e| CodecError::Deserialization(e.to_string()))?;

                    let msg: ClientMessage =
                        rkyv::deserialize::<ClientMessage, rkyv::rancor::Error>(archived)
                            .map_err(|e| CodecError::Deserialization(e.to_string()))?;

                    return Ok(Some(msg));
                }
            }
        }
    }
}

impl Encoder<ServerMessage> for LedgerCodec {
    type Error = CodecError;

    fn encode(&mut self, item: ServerMessage, dst: &mut BytesMut) -> Result<(), Self::Error> {
        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&item)
            .map_err(|e| CodecError::Serialization(e.to_string()))?;

        let len = bytes.len() as u32;
        if len > MAX_MESSAGE_SIZE {
            return Err(CodecError::MessageTooLarge(len));
        }

        dst.reserve(4 + bytes.len());
        dst.put_u32_le(len);
        dst.extend_from_slice(&bytes);

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::{Command, Transaction};

    #[test]
    fn test_codec_roundtrip() {
        let mut codec = LedgerCodec::new();
        let mut buf = BytesMut::new();

        // Create a message
        let msg = ClientMessage::Command {
            request_id: 42,
            command: Command::Transfer(Transaction::new(1, 100, 200, 500, 1000)),
        };

        // Serialize
        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&msg).unwrap();
        let len = bytes.len() as u32;

        buf.put_u32_le(len);
        buf.extend_from_slice(&bytes);

        // Decode
        let decoded = codec.decode(&mut buf).unwrap().unwrap();

        match decoded {
            ClientMessage::Command { request_id, command } => {
                assert_eq!(request_id, 42);
                match command {
                    Command::Transfer(tx) => {
                        assert_eq!(tx.account_debit, 100);
                        assert_eq!(tx.account_credit, 200);
                        assert_eq!(tx.amount, 500);
                    }
                    _ => panic!("unexpected command type"),
                }
            }
            _ => panic!("unexpected message type"),
        }
    }

    #[test]
    fn test_server_message_encode() {
        let mut codec = LedgerCodec::new();
        let mut buf = BytesMut::new();

        let msg = ServerMessage::Response {
            request_id: 1,
            batch_id: 100,
            result: crate::core::CommandResult::Ok,
        };

        codec.encode(msg, &mut buf).unwrap();

        assert!(buf.len() > 4);
        let len = u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]) as usize;
        assert_eq!(buf.len(), 4 + len);
    }
}
