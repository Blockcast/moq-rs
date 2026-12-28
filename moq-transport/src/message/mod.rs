// SPDX-FileCopyrightText: 2024-2026 Cloudflare Inc., Luke Curley, Mike English and contributors
// SPDX-FileCopyrightText: 2023-2024 Luke Curley and contributors
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Control messages sent over the bidirectional control stream.
//!
//! Wire format per draft-ietf-moq-transport-16 §9:
//!
//! ```text
//! MOQT Control Message {
//!   Message Type (i),
//!   Message Length (16),   ← 16-bit unsigned big-endian
//!   Message Payload (..),
//! }
//! ```
//!
//! The receiver MUST close the session with PROTOCOL_VIOLATION if the
//! payload length does not match Message Length. Unknown message types are
//! retained as opaque payloads so extensions do not terminate the session.

mod fetch;
mod fetch_cancel;
mod fetch_ok;
mod fetch_type;
mod filter_type;
mod go_away;
mod group_order;
mod max_request_id;
mod namespace;
mod params;
mod pubilsh_namespace_done;
mod publish;
mod publish_done;
mod publish_namespace;
mod publish_namespace_cancel;
mod publish_ok;
mod publisher;
mod request_error;
mod request_ok;
mod request_update;
mod requests_blocked;
mod subscribe;
mod subscribe_namespace;
mod subscribe_ok;
mod subscriber;
mod track_status;
mod unsubscribe;

pub use fetch::*;
pub use fetch_cancel::*;
pub use fetch_ok::*;
pub use fetch_type::*;
pub use filter_type::*;
pub use go_away::*;
pub use group_order::*;
pub use max_request_id::*;
pub use namespace::*;
pub use params::*;
pub use pubilsh_namespace_done::*;
pub use publish::*;
pub use publish_done::*;
pub use publish_namespace::*;
pub use publish_namespace_cancel::*;
pub use publish_ok::*;
pub use publisher::*;
pub use request_error::*;
pub use request_ok::*;
pub use request_update::*;
pub use requests_blocked::*;
pub use subscribe::*;
pub use subscribe_namespace::*;
pub use subscribe_ok::*;
pub use subscriber::*;
pub use track_status::*;
pub use unsubscribe::*;

use crate::coding::{Decode, DecodeError, Encode, EncodeError};
use bytes::{Buf as _, Bytes};
use std::fmt;

#[derive(Clone)]
pub struct Unknown {
    pub message_type: u64,
    pub payload: Bytes,
}

// Use a macro to generate the Message enum and its encode/decode impls.
macro_rules! message_types {
    {$($name:ident = $val:expr,)*} => {
        /// All supported control message types.
        #[derive(Clone)]
        pub enum Message {
            $($name($name),)*
            Unknown(Unknown),
        }

        impl Decode for Message {
            fn decode<R: bytes::Buf>(r: &mut R) -> Result<Self, DecodeError> {
                let t = u64::decode(r)?;
                let len = u16::decode(r)? as usize;

                // Enforce the length field: read exactly `len` bytes as the
                // payload and decode from that slice, so a truncated or
                // overlong payload is detected immediately.
                <u64 as Decode>::decode_remaining(r, len)?;
                let mut payload = r.copy_to_bytes(len);

                let msg = match t {
                    $($val => Self::$name($name::decode(&mut payload)?),)*
                    _ => return Ok(Self::Unknown(Unknown {
                        message_type: t,
                        payload,
                    })),
                };

                // Any bytes left in the payload slice mean the message was
                // shorter than declared — that is a PROTOCOL_VIOLATION.
                if payload.has_remaining() {
                    return Err(DecodeError::InvalidMessage(t));
                }

                Ok(msg)
            }
        }

        impl Encode for Message {
            fn encode<W: bytes::BufMut>(&self, w: &mut W) -> Result<(), EncodeError> {
                match self {
                    $(Self::$name(ref m) => {
                        self.id().encode(w)?;

                        let mut buf = Vec::new();
                        m.encode(&mut buf)?;
                        if buf.len() > u16::MAX as usize {
                            return Err(EncodeError::MsgBoundsExceeded);
                        }
                        (buf.len() as u16).encode(w)?;

                        Self::encode_remaining(w, buf.len())?;
                        w.put_slice(&buf);
                        Ok(())
                    },)*
                    Self::Unknown(m) => {
                        m.message_type.encode(w)?;
                        if m.payload.len() > u16::MAX as usize {
                            return Err(EncodeError::MsgBoundsExceeded);
                        }
                        (m.payload.len() as u16).encode(w)?;
                        Self::encode_remaining(w, m.payload.len())?;
                        w.put_slice(&m.payload);
                        Ok(())
                    }
                }
            }
        }

        impl Message {
            pub fn id(&self) -> u64 {
                match self {
                    $(Self::$name(_) => $val,)*
                    Self::Unknown(m) => m.message_type,
                }
            }

            pub fn name(&self) -> &'static str {
                match self {
                    $(Self::$name(_) => stringify!($name),)*
                    Self::Unknown(_) => "Unknown",
                }
            }

            /// Return the request ID if this message participates in request ID sequencing.
            ///
            /// Responses and cancellation messages reference existing request IDs
            /// and therefore return `None`. This is used only for request ID
            /// sequencing validation on receive.
            pub fn sequenced_request_id(&self) -> Option<u64> {
                match self {
                    Self::Subscribe(m) => Some(m.id),
                    Self::RequestUpdate(m) => Some(m.id),
                    Self::Fetch(m) => Some(m.id),
                    Self::TrackStatus(m) => Some(m.id),
                    Self::SubscribeNamespace(m) => Some(m.id),
                    Self::Publish(m) => Some(m.id),
                    Self::PublishNamespace(m) => Some(m.id),
                    _ => None,
                }
            }
        }

        $(impl From<$name> for Message {
            fn from(m: $name) -> Self {
                Message::$name(m)
            }
        })*

        impl fmt::Debug for Message {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                match self {
                    $(Self::$name(ref m) => m.fmt(f),)*
                    Self::Unknown(m) => f
                        .debug_struct("Unknown")
                        .field("message_type", &m.message_type)
                        .field("payload_len", &m.payload.len())
                        .finish(),
                }
            }
        }
    }
}

// Wire IDs per draft-ietf-moq-transport-16 Table 1.
message_types! {
    // NOTE: Setup messages live in a separate module (setup::Client/Server).

    // ── Shared request responses (new in draft-16) ───────────────────────────
    RequestUpdate   = 0x2,
    RequestError    = 0x5,   // draft-16: REQUEST_ERROR
    RequestOk       = 0x7,   // draft-16: REQUEST_OK

    // ── SUBSCRIBE family ─────────────────────────────────────────────────────
    Subscribe       = 0x3,
    SubscribeOk     = 0x4,
    Unsubscribe     = 0xa,

    // ── PUBLISH_NAMESPACE family ──────────────────────────────────────────────
    PublishNamespace        = 0x6,
    Namespace               = 0x8,
    PublishNamespaceDone    = 0x9,
    NamespaceDone           = 0xe,
    PublishNamespaceCancel  = 0xc,

    // ── TRACK_STATUS ──────────────────────────────────────────────────────────
    TrackStatus     = 0xd,

    // ── PUBLISH family ────────────────────────────────────────────────────────
    Publish         = 0x1d,
    PublishDone     = 0xb,
    PublishOk       = 0x1e,

    // ── FETCH family ─────────────────────────────────────────────────────────
    Fetch           = 0x16,
    FetchCancel     = 0x17,
    FetchOk         = 0x18,

    // ── SUBSCRIBE_NAMESPACE (bidi stream; §9.25) ──────────────────────────────
    SubscribeNamespace = 0x11,

    // ── Session management ────────────────────────────────────────────────────
    GoAway          = 0x10,
    MaxRequestId    = 0x15,
    RequestsBlocked = 0x1a,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coding::{
        KeyValuePairs, Location, ReasonPhrase, TrackNamespace, TrackNamespacePrefix,
    };

    fn namespace() -> TrackNamespace {
        TrackNamespace::from_utf8_path("test/ns")
    }

    fn assert_sequenced(msg: Message, id: u64) {
        assert_eq!(msg.sequenced_request_id(), Some(id));
    }

    fn assert_not_sequenced(msg: Message) {
        assert_eq!(msg.sequenced_request_id(), None);
    }

    /// The exact catalog SUBSCRIBE the dual-stack relay puts on the wire, copied
    /// from `test_catalog_subscribe_matches_hang_draft16_canonical_wire` in
    /// pim-multicast-gateway (`packages/dual-stack-relay/src/protocol/messages.rs`).
    /// The two must be updated together.
    #[test]
    fn dual_stack_relay_catalog_subscribe_decodes_with_absolute_start() {
        let mut wire: &[u8] = &[
            0x03, 0x00, 0x29, 0x01, 0x01, 0x0d, b's', b'o', b'l', b'a', b'n', b'a', b'-', b's',
            b'h', b'r', b'e', b'd', b's', 0x0c, b'c', b'a', b't', b'a', b'l', b'o', b'g', b'.',
            b'j', b's', b'o', b'n', 0x04, 0x10, 0x01, 0x10, 0x00, 0x01, 0x03, 0x03, 0x00, 0x00,
            0x01, 0x02,
        ];
        let Message::Subscribe(subscribe) = Message::decode(&mut wire).unwrap() else {
            panic!("expected SUBSCRIBE");
        };
        assert!(wire.is_empty());
        assert_eq!(subscribe.track_name, "catalog.json".into());
        let keys: Vec<u64> = subscribe.params.0.iter().map(|kvp| kvp.key).collect();
        assert_eq!(keys, [0x10, 0x20, 0x21, 0x22]);
        assert_eq!(
            subscribe.params.subscription_filter().unwrap(),
            Some(SubscriptionFilter {
                filter_type: FilterType::AbsoluteStart,
                start_location: Some(Location::new(0, 0)),
                end_group_id: None,
            })
        );
    }

    #[test]
    fn sequenced_request_id_covers_all_request_start_messages() {
        assert_sequenced(
            Message::Subscribe(Subscribe {
                id: 0,
                track_namespace: namespace(),
                track_name: "track".into(),
                params: KeyValuePairs::default(),
            }),
            0,
        );

        assert_sequenced(
            Message::RequestUpdate(RequestUpdate {
                id: 2,
                existing_request_id: 0,
                params: KeyValuePairs::default(),
            }),
            2,
        );

        assert_sequenced(
            Message::Fetch(Fetch {
                id: 4,
                fetch_type: FetchType::Standalone,
                standalone_fetch: Some(StandaloneFetch {
                    track_namespace: namespace(),
                    track_name: "track".into(),
                    start_location: Location::new(0, 0),
                    end_location: Location::new(0, 1),
                }),
                joining_fetch: None,
                params: KeyValuePairs::default(),
            }),
            4,
        );

        assert_sequenced(
            Message::TrackStatus(TrackStatus {
                id: 6,
                track_namespace: namespace(),
                track_name: "track".into(),
                params: KeyValuePairs::default(),
            }),
            6,
        );

        assert_sequenced(
            Message::SubscribeNamespace(SubscribeNamespace {
                id: 8,
                track_namespace_prefix: TrackNamespacePrefix::from_utf8_path("test/ns"),
                subscribe_options: SubscribeOptions::Both,
                params: KeyValuePairs::default(),
            }),
            8,
        );

        assert_sequenced(
            Message::Publish(Publish {
                id: 10,
                track_namespace: namespace(),
                track_name: "track".into(),
                track_alias: 1,
                params: KeyValuePairs::default(),
                track_extensions: TrackExtensions::default(),
            }),
            10,
        );

        assert_sequenced(
            Message::PublishNamespace(PublishNamespace {
                id: 12,
                track_namespace: namespace(),
                params: KeyValuePairs::default(),
            }),
            12,
        );
    }

    #[test]
    fn sequenced_request_id_ignores_messages_that_reference_existing_requests() {
        assert_not_sequenced(Message::RequestOk(RequestOk {
            id: 0,
            params: KeyValuePairs::default(),
        }));

        assert_not_sequenced(Message::RequestError(RequestError {
            id: 0,
            error_code: 0,
            retry_interval: 0,
            reason: ReasonPhrase(String::new()),
        }));

        assert_not_sequenced(Message::SubscribeOk(SubscribeOk {
            id: 0,
            track_alias: 1,
            params: KeyValuePairs::default(),
            track_extensions: TrackExtensions::default(),
        }));

        assert_not_sequenced(Message::Unsubscribe(Unsubscribe { id: 0 }));

        assert_not_sequenced(Message::FetchCancel(FetchCancel { id: 0 }));

        assert_not_sequenced(Message::FetchOk(FetchOk {
            id: 0,
            end_of_track: false,
            end_location: Location::new(0, 0),
            params: KeyValuePairs::default(),
            track_extensions: TrackExtensions::default(),
        }));

        assert_not_sequenced(Message::PublishOk(PublishOk {
            id: 0,
            params: KeyValuePairs::default(),
        }));

        assert_not_sequenced(Message::PublishDone(PublishDone {
            id: 0,
            status_code: 0,
            stream_count: 0,
            reason: ReasonPhrase(String::new()),
        }));
    }

    #[test]
    fn decode_retains_unknown_message_and_preserves_framing() {
        let mut buf = bytes::BytesMut::new();
        0x100u64.encode(&mut buf).unwrap();
        3u16.encode(&mut buf).unwrap();
        buf.extend_from_slice(b"ext");

        Message::GoAway(GoAway {
            uri: crate::coding::SessionUri("moq://next.example".into()),
        })
        .encode(&mut buf)
        .unwrap();

        let unknown = Message::decode(&mut buf).unwrap();
        let mut forwarded = bytes::BytesMut::new();
        unknown.encode(&mut forwarded).unwrap();
        let mut expected = bytes::BytesMut::new();
        0x100u64.encode(&mut expected).unwrap();
        3u16.encode(&mut expected).unwrap();
        expected.extend_from_slice(b"ext");
        assert_eq!(forwarded, expected);

        let Message::Unknown(unknown) = unknown else {
            panic!("expected opaque unknown message");
        };
        assert_eq!(unknown.message_type, 0x100);
        assert_eq!(unknown.payload, &b"ext"[..]);

        assert!(matches!(Message::decode(&mut buf), Ok(Message::GoAway(_))));
        assert!(buf.is_empty());
    }

    #[test]
    fn draft16_wire_layouts_for_changed_control_messages() {
        fn encoded(msg: Message) -> Vec<u8> {
            let mut buf = bytes::BytesMut::new();
            msg.encode(&mut buf).unwrap();
            buf.to_vec()
        }

        let ns = TrackNamespace::from_utf8_path("ns");
        let prefix = TrackNamespacePrefix::new();

        assert_eq!(
            encoded(Message::Subscribe(Subscribe {
                id: 0,
                track_namespace: ns.clone(),
                track_name: "t".into(),
                params: KeyValuePairs::default(),
            })),
            vec![0x03, 0x00, 0x08, 0x00, 0x01, 0x02, b'n', b's', 0x01, b't', 0x00]
        );

        assert_eq!(
            encoded(Message::SubscribeOk(SubscribeOk {
                id: 0,
                track_alias: 1,
                params: KeyValuePairs::default(),
                track_extensions: TrackExtensions::default(),
            })),
            vec![0x04, 0x00, 0x03, 0x00, 0x01, 0x00]
        );

        assert_eq!(
            encoded(Message::TrackStatus(TrackStatus {
                id: 0,
                track_namespace: ns.clone(),
                track_name: "t".into(),
                params: KeyValuePairs::default(),
            })),
            vec![0x0d, 0x00, 0x08, 0x00, 0x01, 0x02, b'n', b's', 0x01, b't', 0x00]
        );

        assert_eq!(
            encoded(Message::Publish(Publish {
                id: 0,
                track_namespace: ns.clone(),
                track_name: "t".into(),
                track_alias: 5,
                params: KeyValuePairs::default(),
                track_extensions: TrackExtensions::default(),
            })),
            vec![0x1d, 0x00, 0x09, 0x00, 0x01, 0x02, b'n', b's', 0x01, b't', 0x05, 0x00]
        );

        assert_eq!(
            encoded(Message::PublishOk(PublishOk {
                id: 0,
                params: KeyValuePairs::default(),
            })),
            vec![0x1e, 0x00, 0x02, 0x00, 0x00]
        );

        assert_eq!(
            encoded(Message::Fetch(Fetch {
                id: 0,
                fetch_type: FetchType::Standalone,
                standalone_fetch: Some(StandaloneFetch {
                    track_namespace: ns,
                    track_name: "t".into(),
                    start_location: Location::new(0, 0),
                    end_location: Location::new(0, 1),
                }),
                joining_fetch: None,
                params: KeyValuePairs::default(),
            })),
            vec![
                0x16, 0x00, 0x0d, 0x00, 0x01, 0x01, 0x02, b'n', b's', 0x01, b't', 0x00, 0x00, 0x00,
                0x01, 0x00
            ]
        );

        assert_eq!(
            encoded(Message::FetchOk(FetchOk {
                id: 0,
                end_of_track: false,
                end_location: Location::new(0, 1),
                params: KeyValuePairs::default(),
                track_extensions: TrackExtensions::default(),
            })),
            vec![0x18, 0x00, 0x05, 0x00, 0x00, 0x00, 0x01, 0x00]
        );

        assert_eq!(
            encoded(Message::SubscribeNamespace(SubscribeNamespace {
                id: 0,
                track_namespace_prefix: prefix,
                subscribe_options: SubscribeOptions::Both,
                params: KeyValuePairs::default(),
            })),
            vec![0x11, 0x00, 0x04, 0x00, 0x00, 0x02, 0x00]
        );
    }
}
