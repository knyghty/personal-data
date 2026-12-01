//! Tests for the inbox folder.

use core::time::Duration;
use std::env::temp_dir;
use std::fs;
use std::process;
use std::time::SystemTime;

use anyhow::{Context as _, Result, ensure};

use super::Inbox;
use crate::tri;

/// Only settled, visible files are ready; the folder is created when missing.
#[test]
fn lists_settled_visible_files() -> Result<()> {
    let dir = temp_dir().join(format!("personal-data-mac-inbox-{}", process::id()));
    drop(fs::remove_dir_all(&dir));
    let inbox = Inbox { dir: &dir };
    ensure!(tri!(inbox.ready(SystemTime::now())).is_empty(), "empty");
    ensure!(dir.is_dir(), "created");
    tri!(fs::write(dir.join("b.pdf"), "%PDF"));
    tri!(fs::write(dir.join("a.pdf"), "%PDF"));
    tri!(fs::write(dir.join(".c.pdf.icloud"), ""));
    tri!(fs::create_dir_all(dir.join("Uploaded")));
    ensure!(
        tri!(inbox.ready(SystemTime::now())).is_empty(),
        "new files wait"
    );
    let later = tri!(
        SystemTime::now()
            .checked_add(Duration::from_mins(2))
            .context("later")
    );
    let ready = tri!(inbox.ready(later));
    let names: Vec<_> = ready.iter().filter_map(|path| path.file_name()).collect();
    ensure!(names == ["a.pdf", "b.pdf"], "{names:?}");
    Ok(())
}

/// Moving a file whose name is taken in `Uploaded` puts the stamp before the name.
#[test]
fn files_away_without_overwriting() -> Result<()> {
    let dir = temp_dir().join(format!("personal-data-mac-done-{}", process::id()));
    drop(fs::remove_dir_all(&dir));
    tri!(fs::create_dir_all(&dir));
    let inbox = Inbox { dir: &dir };
    let file = dir.join("a.pdf");
    tri!(fs::write(&file, "one"));
    let first = tri!(inbox.file_away(&file, "s1"));
    tri!(fs::write(&file, "two"));
    let second = tri!(inbox.file_away(&file, "s2"));
    ensure!(first == dir.join("Uploaded/a.pdf"), "{}", first.display());
    ensure!(
        second == dir.join("Uploaded/s2 a.pdf"),
        "{}",
        second.display()
    );
    ensure!(!file.exists(), "moved");
    Ok(())
}
