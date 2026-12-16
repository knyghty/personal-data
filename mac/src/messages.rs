//! Read the carrier text messages in the Messages database: SMS, MMS and RCS, sent and received. iMessages are
//! not read.
//!
//! Each message has its text, sender, chat and attachment names. With Messages in iCloud (or Text Message
//! Forwarding) the Mac holds the iPhone's texts too.
//!
//! Messages synced from other devices are inserted when they arrive, with their original time, so the cursor is the
//! message row id, which grows with every insert (the table is `AUTOINCREMENT`), not the message time.

#[cfg(test)]
mod tests;

use std::path::Path;

use anyhow::{Result, anyhow};
use rusqlite::params;
use serde_json::Value;

use crate::apple::open_copy;
use crate::browser::{col, columns, exists};
use crate::tri;

/// The services read; iMessage is left out.
const SERVICES: &str = "'SMS', 'RCS'";

/// Output key and column of `message` (`m`), `handle` (`h`) or `chat` (`c`), with times converted by `time`.
const FIELDS: &[(&str, &str, &str)] = &[
    ("guid", "m", "guid"),
    ("service", "m", "service"),
    ("account", "m", "account"),
    ("is_from_me", "m", "is_from_me"),
    ("handle", "h", "id"),
    ("handle_service", "h", "service"),
    ("handle_country", "h", "country"),
    ("destination_caller_id", "m", "destination_caller_id"),
    ("subject", "m", "subject"),
    ("is_read", "m", "is_read"),
    ("is_sent", "m", "is_sent"),
    ("is_delivered", "m", "is_delivered"),
    ("is_audio_message", "m", "is_audio_message"),
    ("item_type", "m", "item_type"),
    ("associated_message_type", "m", "associated_message_type"),
    ("associated_message_guid", "m", "associated_message_guid"),
    ("associated_message_emoji", "m", "associated_message_emoji"),
    ("thread_originator_guid", "m", "thread_originator_guid"),
    ("reply_to_guid", "m", "reply_to_guid"),
    ("balloon_bundle_id", "m", "balloon_bundle_id"),
    ("expressive_send_style_id", "m", "expressive_send_style_id"),
    ("group_title", "m", "group_title"),
    ("group_action_type", "m", "group_action_type"),
    ("error", "m", "error"),
    ("chat", "c", "chat_identifier"),
    ("chat_guid", "c", "guid"),
    ("chat_name", "c", "display_name"),
    ("chat_service", "c", "service_name"),
    ("chat_style", "c", "style"),
];

/// The class name in an `attributedBody` typedstream that the plain text follows.
const NSSTRING: &[u8] = b"NSString";

/// Output key and column of `message` holding a time; Messages stores nanoseconds since 2001 (seconds before macOS
/// 10.13), sent as seconds since 2001.
const TIMES: &[(&str, &str)] = &[
    ("date", "date"),
    ("date_read", "date_read"),
    ("date_delivered", "date_delivered"),
    ("date_edited", "date_edited"),
    ("date_retracted", "date_retracted"),
];

/// An `attributedBody`: an `NSAttributedString` in Apple's typedstream format, which newer versions of Messages
/// fill instead of `text`.
pub(super) struct Body<'blob> {
    /// The column's bytes.
    pub bytes: &'blob [u8],
}

/// The Messages database.
pub(super) struct Messages<'db> {
    /// `Library/Messages/chat.db`.
    pub db: &'db Path,
}

impl Messages<'_> {
    /// Up to `limit` SMS and RCS messages with a row id after `since`, oldest id first, as JSON objects, and the
    /// row id to go on from: past the iMessages too once every text message up to the newest row was sent.
    ///
    /// # Errors
    ///
    /// Fails when the database cannot be copied or read.
    pub(crate) fn messages(&self, since: i64, limit: usize) -> Result<(Vec<Value>, i64)> {
        if !tri!(exists(self.db)) {
            return Ok((Vec::new(), since));
        }
        let copy = tri!(open_copy(self.db));
        let message = tri!(columns(&copy.conn, "message"));
        let handle = tri!(columns(&copy.conn, "handle"));
        let chat = tri!(columns(&copy.conn, "chat"));
        let mut pairs: Vec<String> = FIELDS
            .iter()
            .map(|&(key, alias, name)| {
                let have = match alias {
                    "h" => &handle,
                    "c" => &chat,
                    _ => &message,
                };
                format!("'{key}', {}", col(have, alias, name))
            })
            .collect();
        for &(key, name) in TIMES {
            let column = col(&message, "m", name);
            pairs.push(format!(
                "'{key}', CASE WHEN {column} IS NULL OR {column} = 0 THEN NULL \
                 WHEN abs({column}) > 100000000000 THEN {column} / 1e9 ELSE {column} END"
            ));
        }
        pairs.push(
            "'participants', json((SELECT json_group_array(ph.id) FROM chat_handle_join j \
             JOIN handle ph ON ph.ROWID = j.handle_id WHERE j.chat_id = c.ROWID))"
                .to_owned(),
        );
        pairs.push(
            "'attachments', json((SELECT json_group_array(json_object('name', a.transfer_name, 'mime_type', a.mime_type, \
             'bytes', a.total_bytes, 'path', a.filename)) FROM message_attachment_join j \
             JOIN attachment a ON a.ROWID = j.attachment_id WHERE j.message_id = m.ROWID))"
                .to_owned(),
        );
        let sql = format!(
            "SELECT m.ROWID, {}, {}, json_object('rowid', m.ROWID, {}) FROM message m
             LEFT JOIN handle h ON h.ROWID = m.handle_id
             LEFT JOIN chat c ON c.ROWID = (SELECT min(chat_id) FROM chat_message_join WHERE message_id = m.ROWID)
             WHERE m.ROWID > ?1 AND coalesce({}, c.service_name) IN ({SERVICES}) ORDER BY m.ROWID LIMIT ?2",
            col(&message, "m", "text"),
            col(&message, "m", "attributedBody"),
            pairs.join(", "),
            col(&message, "m", "service"),
        );
        let newest: i64 = tri!(copy.conn.query_row(
            "SELECT coalesce(max(ROWID), 0) FROM message",
            [],
            |row| row.get(0)
        ));
        let cap = tri!(i64::try_from(limit));
        let mut stmt = tri!(copy.conn.prepare(&sql));
        let rows = tri!(stmt.query_map(params![since, cap], |row| {
            Ok((
                tri!(row.get::<_, i64>(0)),
                tri!(row.get::<_, Option<String>>(1)),
                tri!(row.get::<_, Option<Vec<u8>>>(2)),
                tri!(row.get::<_, String>(3)),
            ))
        }));
        let mut out = Vec::new();
        let mut cursor = since;
        for row in rows {
            let (rowid, text, body, json) = tri!(row);
            let mut value: Value = tri!(serde_json::from_str(&json));
            let plain = text.filter(|said| !said.is_empty()).or_else(|| {
                body.as_deref()
                    .into_iter()
                    .find_map(|bytes| String::try_from(Body { bytes }).ok())
            });
            if let Some(object) = value.as_object_mut() {
                drop(object.insert("text".to_owned(), plain.map_or(Value::Null, Value::String)));
            }
            out.push(value);
            cursor = rowid;
        }
        if out.len() < limit {
            cursor = cursor.max(newest);
        }
        Ok((out, cursor))
    }
}

impl TryFrom<Body<'_>> for String {
    type Error = anyhow::Error;

    /// The plain text: the string that follows the first `NSString` class name, after a `+` type tag and its length
    /// (one byte, or `0x81` and two bytes, or `0x82` and four bytes, little-endian).
    #[inline]
    fn try_from(body: Body<'_>) -> Result<Self> {
        let blob = body.bytes;
        let after = blob
            .windows(NSSTRING.len())
            .position(|window| window == NSSTRING)
            .and_then(|at| blob.get(at.saturating_add(NSSTRING.len())..))
            .unwrap_or_default();
        let Some(plus) = after.iter().take(8).position(|byte| *byte == b'+') else {
            return Err(anyhow!("no NSString"));
        };
        let rest = after.get(plus.saturating_add(1)..).unwrap_or_default();
        let (len, skip) = match rest.first().copied() {
            Some(0x81) => (
                rest.get(1..3)
                    .and_then(|bytes| <[u8; 2]>::try_from(bytes).ok())
                    .map(|bytes| usize::from(u16::from_le_bytes(bytes))),
                3_usize,
            ),
            Some(0x82) => (
                rest.get(1..5)
                    .and_then(|bytes| <[u8; 4]>::try_from(bytes).ok())
                    .and_then(|bytes| usize::try_from(u32::from_le_bytes(bytes)).ok()),
                5_usize,
            ),
            Some(byte) if byte < 0x80 => (Some(usize::from(byte)), 1_usize),
            Some(_) | None => (None, 0_usize),
        };
        len.and_then(|count| rest.get(skip..skip.saturating_add(count)))
            .map(|bytes| Self::from_utf8_lossy(bytes).into_owned())
            .ok_or_else(|| anyhow!("the string's length does not fit"))
    }
}
