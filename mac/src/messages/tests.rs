//! Tests for `messages`.

use std::io::{self, Write as _};
use std::path::PathBuf;
use std::{env, fs, process};

use anyhow::{Context as _, Result, ensure};
use rusqlite::{Connection, params};
use serde_json::{Value, json};

use super::{Body, Messages};
use crate::tri;

/// An `attributedBody` as Messages writes it, holding `text`.
fn typedstream(text: &str) -> Vec<u8> {
    let mut blob = b"\x04\x0bstreamtyped\x81\xe8\x03\x84\x01@\x84\x84\x84\x12NSAttributedString\x00\x84\x84\x08NSObject\x00\x85\x92\x84\x84\x84\x08NSString\x01\x94\x84\x01+".to_vec();
    let len = text.len();
    if let Ok(short) = u8::try_from(len)
        && short < 0x80
    {
        blob.push(short);
    } else {
        blob.push(0x81);
        blob.extend_from_slice(&u16::try_from(len).unwrap_or(u16::MAX).to_le_bytes());
    }
    blob.extend_from_slice(text.as_bytes());
    blob.extend_from_slice(b"\x86\x84\x02iI\x01\x05\x92\x84");
    blob
}

/// Read the plain text out of short and long typedstream bodies, and nothing out of other bytes.
#[test]
fn reads_text_from_attributed_bodies() -> Result<()> {
    let text = |blob: &[u8]| String::try_from(Body { bytes: blob }).ok();
    ensure!(
        text(&typedstream("Hallo")).as_deref() == Some("Hallo"),
        "short body"
    );
    let long = "KPN werkt aan het netwerk. ".repeat(20);
    ensure!(
        text(&typedstream(&long)).as_deref() == Some(long.as_str()),
        "body over 127 bytes"
    );
    ensure!(text(b"no string here").is_none(), "no NSString");
    Ok(())
}

/// Check the query on a real database copy: `CHAT_DB=<chat.db> cargo test real_messages -- --ignored`.
#[test]
#[ignore = "needs CHAT_DB, a copy of a real Messages database"]
fn reads_a_real_messages_database() -> Result<()> {
    let db = PathBuf::from(tri!(env::var("CHAT_DB")));
    let (rows, cursor) = tri!(Messages { db: &db }.messages(0, 1_000_000));
    let missing = rows
        .iter()
        .filter(|row| row.get("text").is_none_or(Value::is_null))
        .count();
    tri!(writeln!(
        io::stdout(),
        "{} messages up to row {cursor}, {missing} without text, {} bytes",
        rows.len(),
        tri!(serde_json::to_string(&rows)).len(),
    ));
    Ok(())
}

/// Send each SMS and RCS message once, and no iMessage, in row id order, with its chat, sender, attachments and text from either column.
#[test]
fn sends_messages_after_the_cursor() -> Result<()> {
    let dir = env::temp_dir().join(format!("personal-data-mac-messages-{}", process::id()));
    if dir.exists() {
        tri!(fs::remove_dir_all(&dir));
    }
    tri!(fs::create_dir_all(&dir));
    let db = dir.join("chat.db");
    let conn = tri!(Connection::open(&db));
    tri!(conn.execute_batch(
        "PRAGMA journal_mode = WAL;
         CREATE TABLE handle (ROWID INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT, service TEXT, country TEXT);
         CREATE TABLE chat (ROWID INTEGER PRIMARY KEY AUTOINCREMENT, guid TEXT, style INTEGER,
                            chat_identifier TEXT, service_name TEXT, display_name TEXT);
         CREATE TABLE message (ROWID INTEGER PRIMARY KEY AUTOINCREMENT, guid TEXT, text TEXT, handle_id INTEGER,
                               service TEXT, date INTEGER, date_read INTEGER, is_from_me INTEGER,
                               attributedBody BLOB, associated_message_type INTEGER);
         CREATE TABLE chat_message_join (chat_id INTEGER, message_id INTEGER, message_date INTEGER);
         CREATE TABLE chat_handle_join (chat_id INTEGER, handle_id INTEGER);
         CREATE TABLE attachment (ROWID INTEGER PRIMARY KEY AUTOINCREMENT, filename TEXT, mime_type TEXT,
                                  transfer_name TEXT, total_bytes INTEGER);
         CREATE TABLE message_attachment_join (message_id INTEGER, attachment_id INTEGER);
         INSERT INTO handle VALUES (1, 'KPN', 'SMS', 'nl'), (2, '+31612345678', 'iMessage', 'nl');
         INSERT INTO chat VALUES (1, 'SMS;-;KPN', 45, 'KPN', 'SMS', ''), (2, 'iMessage;-;+31612345678', 45,
                                  '+31612345678', 'iMessage', '');
         INSERT INTO chat_handle_join VALUES (1, 1), (2, 2);
         INSERT INTO message VALUES (1, 'G1', 'Werkzaamheden', 1, 'SMS', 787000000000000000, 0, 0, NULL, 0),
                                    (2, 'G2', NULL, 2, 'RCS', 787000060000000000, 787000070000000000, 1, NULL, 0),
                                    (3, 'G3', NULL, 2, 'iMessage', 787000070000000000, 0, 0, NULL, 0),
                                    (4, 'G4', NULL, 2, 'SMS', 787000080000000000, 0, 0, NULL, 2000),
                                    (5, 'G5', 'Hoi', 2, 'iMessage', 787000090000000000, 0, 0, NULL, 0);
         INSERT INTO chat_message_join VALUES (1, 1, 0), (2, 2, 0), (2, 3, 0), (2, 4, 0), (2, 5, 0);
         INSERT INTO attachment VALUES (1, '~/Library/Messages/Attachments/x/IMG_1.heic', 'image/heic',
                                        'IMG_1.heic', 1234);
         INSERT INTO message_attachment_join VALUES (2, 1);",
    ));
    let _: usize = tri!(conn.execute(
        "UPDATE message SET attributedBody = ?1 WHERE ROWID = 2",
        params![typedstream("Tot zo")]
    ));

    let messages = Messages { db: &db };
    let (rows, cursor) = tri!(messages.messages(0, 2));
    ensure!(cursor == 2, "the cursor is the last row id sent: {cursor}");
    let first = tri!(rows.first().context("no message"));
    ensure!(
        first.get("handle") == Some(&json!("KPN")),
        "the sender joins"
    );
    ensure!(first.get("chat") == Some(&json!("KPN")), "the chat joins");
    ensure!(
        first.get("text") == Some(&json!("Werkzaamheden")),
        "text from the text column"
    );
    ensure!(
        first.get("date") == Some(&json!(787_000_000.0_f64)),
        "nanoseconds become seconds: {:?}",
        first.get("date")
    );
    ensure!(first.get("date_read") == Some(&Value::Null), "0 is no time");
    ensure!(
        first.get("participants") == Some(&json!(["KPN"])),
        "participants: {:?}",
        first.get("participants")
    );
    let second = tri!(rows.get(1).context("one message"));
    ensure!(
        second.get("text") == Some(&json!("Tot zo")),
        "text from attributedBody"
    );
    ensure!(
        second
            .get("attachments")
            .and_then(|list| list.pointer("/0/name"))
            == Some(&json!("IMG_1.heic")),
        "attachments: {:?}",
        second.get("attachments")
    );

    let (rest, last) = tri!(messages.messages(cursor, 10));
    ensure!(
        rest.len() == 1
            && rest.first().and_then(|row| row.get("guid")) == Some(&json!("G4"))
            && last == 5,
        "only the SMS after the cursor, and the cursor past the iMessages: {rest:?} {last}"
    );
    let (none, same) = tri!(messages.messages(last, 10));
    ensure!(none.is_empty() && same == 5, "nothing new keeps the cursor");
    tri!(fs::remove_dir_all(&dir));
    Ok(())
}
