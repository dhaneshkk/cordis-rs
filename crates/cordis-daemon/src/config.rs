//! Last-good config fallback: pure rules plus the file operations.
//!
//! The daemon reads the worker's config file just before each spawn. When a
//! worker started from the live config reports ready, those exact bytes are
//! promoted to the last-good copy. When a worker exits
//! [`EXIT_BOOT_FAILURE`](crate::EXIT_BOOT_FAILURE), the daemon relaunches it
//! from the last-good copy and keeps doing so until the live file changes;
//! the next spawn after a change tries the live file again.

use std::ffi::{OsStr, OsString};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

/// Which config file the daemon guards, and where it keeps the last good one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigFallback {
    /// The live config the worker is started with.
    pub path: PathBuf,
    /// The copy of the last config a worker reported ready with.
    pub last_good: PathBuf,
}

impl ConfigFallback {
    /// Guard `path`, keeping the last-good copy beside it as
    /// `<path>.last-good`.
    pub fn new(path: impl Into<PathBuf>) -> Self {
        let path = path.into();
        let mut last_good = path.clone().into_os_string();
        last_good.push(".last-good");
        Self {
            path,
            last_good: PathBuf::from(last_good),
        }
    }
}

/// Whether a boot failure should be retried from the last-good copy.
///
/// `rejected` is what the failing worker was started with (`None` if the
/// live file was unreadable); `last_good` is the stored copy, if any.
#[must_use]
pub fn fall_back(using_last_good: bool, last_good: Option<&[u8]>, rejected: Option<&[u8]>) -> bool {
    match last_good {
        // The last-good copy itself failed, or there is none: nothing to try.
        _ if using_last_good => false,
        None => false,
        // Identical bytes would fail the same way.
        Some(good) => rejected != Some(good),
    }
}

/// The live config file as read before a spawn: its bytes, or `None` when
/// it could not be read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Snapshot(pub Option<Vec<u8>>);

impl Snapshot {
    /// The bytes, if the file was readable.
    #[must_use]
    pub fn bytes(&self) -> Option<&[u8]> {
        self.0.as_deref()
    }
}

/// Whether the next spawn should use the last-good copy: only while the live
/// file still holds exactly the bytes that were rejected.
#[must_use]
pub fn use_last_good(rejected: Option<&Snapshot>, live: Option<&[u8]>) -> bool {
    rejected.is_some_and(|rejected| rejected.bytes() == live)
}

/// Replace references to `from` in worker arguments with `to`: an argument
/// equal to `from`, or ending in `=<from>` (as in `--config=<from>`).
/// Returns the new arguments and how many were replaced.
#[must_use]
pub fn substitute(args: &[OsString], from: &Path, to: &Path) -> (Vec<OsString>, usize) {
    let from = from.as_os_str();
    let mut suffix = OsString::from("=");
    suffix.push(from);
    let mut replaced = 0;
    let args = args
        .iter()
        .map(|arg| {
            if arg.as_os_str() == from {
                replaced += 1;
                return to.as_os_str().to_owned();
            }
            if let (Some(arg_str), Some(suffix_str)) = (arg.to_str(), suffix.to_str())
                && let Some(prefix) = arg_str.strip_suffix(suffix_str)
            {
                replaced += 1;
                let mut out = OsString::from(prefix);
                out.push("=");
                out.push(to.as_os_str());
                return out;
            }
            arg.clone()
        })
        .collect();
    (args, replaced)
}

/// Write `bytes` to `path` atomically: temp file, fsync, rename.
pub(crate) fn write_atomic(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut tmp = path.as_os_str().to_owned();
    tmp.push(".tmp");
    let tmp = PathBuf::from(tmp);
    {
        let mut file = std::fs::File::create(&tmp)?;
        file.write_all(bytes)?;
        file.sync_all()?;
    }
    std::fs::rename(&tmp, path)
}

pub(crate) fn read(path: &Path) -> Option<Vec<u8>> {
    std::fs::read(path).ok()
}

pub(crate) fn display(path: &OsStr) -> String {
    path.to_string_lossy().into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn falls_back_only_to_a_different_last_good() {
        assert!(fall_back(false, Some(b"good"), Some(b"bad")));
        assert!(
            fall_back(false, Some(b"good"), None),
            "unreadable live file"
        );
        assert!(!fall_back(false, Some(b"same"), Some(b"same")));
        assert!(!fall_back(false, None, Some(b"bad")), "no last-good yet");
        assert!(
            !fall_back(true, Some(b"good"), Some(b"bad")),
            "last-good itself failed"
        );
    }

    #[test]
    fn last_good_is_used_until_the_live_file_changes() {
        let rejected = Snapshot(Some(b"bad".to_vec()));
        assert!(use_last_good(Some(&rejected), Some(b"bad")));
        assert!(!use_last_good(Some(&rejected), Some(b"fixed")));
        assert!(!use_last_good(None, Some(b"bad")), "nothing rejected");
        let unreadable = Snapshot(None);
        assert!(use_last_good(Some(&unreadable), None), "still unreadable");
        assert!(!use_last_good(Some(&unreadable), Some(b"now present")));
    }

    #[test]
    fn substitutes_plain_and_equals_forms() {
        let args: Vec<OsString> = [
            "--config",
            "/etc/rig.json",
            "--other=/etc/rig.json",
            "--x",
            "/etc/rig.jsonx",
        ]
        .iter()
        .map(OsString::from)
        .collect();
        let (out, n) = substitute(
            &args,
            Path::new("/etc/rig.json"),
            Path::new("/var/good.json"),
        );
        assert_eq!(n, 2);
        assert_eq!(out[1], "/var/good.json");
        assert_eq!(out[2], "--other=/var/good.json");
        assert_eq!(out[4], "/etc/rig.jsonx", "only whole-path matches");
    }

    #[test]
    fn default_last_good_sits_beside_the_config() {
        assert_eq!(
            ConfigFallback::new("/etc/vg360/rig.json").last_good,
            PathBuf::from("/etc/vg360/rig.json.last-good")
        );
    }
}
