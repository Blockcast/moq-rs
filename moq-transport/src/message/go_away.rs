// SPDX-FileCopyrightText: 2024-2026 Cloudflare Inc., Luke Curley, Mike English and contributors
// SPDX-FileCopyrightText: 2023-2024 Luke Curley and contributors
// SPDX-License-Identifier: MIT OR Apache-2.0

use crate::coding::{Decode, DecodeError, Encode, EncodeError, SessionUri};

/// Sent by the server to indicate that the client should connect to a different server.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GoAway {
    pub uri: SessionUri,
    /// Milliseconds the sender waits before closing; 0 means no specific timeout.
    pub timeout: u64,
    /// Smallest peer Request ID that was not or might not have been processed.
    /// Present only on the control stream.
    pub request_id: Option<u64>,
}

impl Decode for GoAway {
    fn decode<R: bytes::Buf>(r: &mut R) -> Result<Self, DecodeError> {
        let uri = SessionUri::decode(r)?;
        let timeout = u64::decode(r)?;
        // `r` is bounded to the message payload, so leftover bytes are the Request ID.
        let request_id = if r.has_remaining() {
            Some(u64::decode(r)?)
        } else {
            None
        };
        Ok(Self {
            uri,
            timeout,
            request_id,
        })
    }
}

impl Encode for GoAway {
    fn encode<W: bytes::BufMut>(&self, w: &mut W) -> Result<(), EncodeError> {
        self.uri.encode(w)?;
        self.timeout.encode(w)?;
        if let Some(request_id) = self.request_id {
            request_id.encode(w)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::BytesMut;

    #[test]
    fn encode_decode() {
        for request_id in [Some(4), None] {
            let mut buf = BytesMut::new();

            let msg = GoAway {
                uri: SessionUri("moq://example.com:1234".to_string()),
                timeout: 9000,
                request_id,
            };
            msg.encode(&mut buf).unwrap();
            let decoded = GoAway::decode(&mut buf).unwrap();
            assert_eq!(decoded, msg);
        }
    }

    #[test]
    fn draft18_wire_layout() {
        // URI length, URI, Timeout, Request ID (draft-18 section 10.4).
        let mut buf = BytesMut::new();
        GoAway {
            uri: SessionUri("a".to_string()),
            timeout: 5,
            request_id: Some(2),
        }
        .encode(&mut buf)
        .unwrap();
        assert_eq!(&buf[..], &[1, b'a', 5, 2]);
    }
}
