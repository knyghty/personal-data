//! The inbox folder, for documents such as tax returns, mortgage statements and contracts.
//!
//! Each file dropped there is uploaded to the collector and then moved into the inbox's `Uploaded` folder, so the
//! inbox shows what is still to go. The folder sits in iCloud Drive, so files saved there on the iPhone arrive too.

#[cfg(test)]
mod tests;

use core::time::Duration;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::SystemTime;

use anyhow::{Context as _, Result};

use crate::tri;

/// The inbox, under home.
pub(crate) const DIR: &str = "Library/Mobile Documents/com~apple~CloudDocs/Personal data inbox";
/// Where uploaded files go, inside the inbox.
const DONE: &str = "Uploaded";
/// How long a file must stay unchanged before it is sent, so a file still being written or synced waits.
const SETTLE: Duration = Duration::from_mins(1);

/// The inbox folder.
#[derive(Clone, Copy, Debug)]
pub(super) struct Inbox<'dir> {
    /// The folder.
    pub dir: &'dir Path,
}

impl Inbox<'_> {
    /// Move `file` into `Uploaded`, with `stamp` before its name when the name is taken there. Returns the new path.
    ///
    /// # Errors
    /// The file cannot be moved.
    pub(crate) fn file_away(self, file: &Path, stamp: &str) -> Result<PathBuf> {
        let done = self.dir.join(DONE);
        tri!(fs::create_dir_all(&done).with_context(|| format!("create {}", done.display())));
        let name = tri!(file.file_name().context("file without a name")).to_string_lossy();
        let mut target = done.join(name.as_ref());
        if target.exists() {
            target = done.join(format!("{stamp} {name}"));
        }
        tri!(fs::rename(file, &target).with_context(|| format!(
            "move {} to {}",
            file.display(),
            target.display()
        )));
        Ok(target)
    }

    /// The files ready to upload, by name: regular, not hidden (iCloud's placeholders for files not downloaded yet
    /// are hidden), and unchanged for `SETTLE` before `now`. Creates the folder when it is missing, so it is there
    /// to drop files in.
    ///
    /// # Errors
    /// The folder cannot be created or listed.
    pub(crate) fn ready(self, now: SystemTime) -> Result<Vec<PathBuf>> {
        tri!(
            fs::create_dir_all(self.dir).with_context(|| format!("create {}", self.dir.display()))
        );
        let mut files = Vec::new();
        for entry in
            tri!(fs::read_dir(self.dir).with_context(|| format!("list {}", self.dir.display())))
        {
            let item = tri!(entry);
            let meta = tri!(item.metadata());
            let hidden = item.file_name().to_string_lossy().starts_with('.');
            let settled = meta
                .modified()
                .ok()
                .and_then(|modified| now.duration_since(modified).ok())
                .is_some_and(|age| age >= SETTLE);
            if meta.is_file() && !hidden && settled {
                files.push(item.path());
            }
        }
        files.sort();
        Ok(files)
    }
}
