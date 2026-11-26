//! The server's key: its iroh identity and its address. Every invite link
//! carries it, so losing it means every invite stops working. It's kept in
//! the data folder (`server.key`), made on first start.

use std::io::Write;
use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use iroh::SecretKey;
use rand::RngCore;

/// The key file's name in the data folder.
pub const FILE: &str = "server.key";

pub fn path(data_dir: &Path) -> PathBuf {
    data_dir.join(FILE)
}

/// Reads the server's key, or makes one if there's none yet.
pub fn load_or_make(data_dir: &Path) -> Result<SecretKey> {
    if let Some(key) = load(data_dir)? {
        return Ok(key);
    }
    std::fs::create_dir_all(data_dir)
        .with_context(|| format!("couldn't make the data folder {}", data_dir.display()))?;
    let mut bytes = [0u8; 32];
    rand::rngs::OsRng.fill_bytes(&mut bytes);
    // Written to a temporary file first, so a crash never leaves half a key.
    let file = path(data_dir);
    let tmp = data_dir.join(format!("{FILE}.tmp"));
    {
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create(true).truncate(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        let mut f = options
            .open(&tmp)
            .with_context(|| format!("couldn't write {}", tmp.display()))?;
        f.write_all(&bytes)?;
        f.sync_all()?;
    }
    std::fs::rename(&tmp, &file)?;
    tracing::info!(file = %file.display(), "made the server's key: back it up, every invite link depends on it");
    Ok(SecretKey::from_bytes(&bytes))
}

/// Reads the server's key, if it has one.
pub fn load(data_dir: &Path) -> Result<Option<SecretKey>> {
    let file = path(data_dir);
    let bytes = match std::fs::read(&file) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => {
            return Err(e)
                .with_context(|| format!("couldn't read the server's key {}", file.display()))
        }
    };
    let Ok(bytes) = <[u8; 32]>::try_from(bytes.as_slice()) else {
        bail!("{} isn't a server key (32 bytes)", file.display());
    };
    Ok(Some(SecretKey::from_bytes(&bytes)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn made_once_then_kept() {
        let dir = tempfile::tempdir().unwrap();
        assert!(load(dir.path()).unwrap().is_none());
        let made = load_or_make(dir.path()).unwrap();
        let again = load_or_make(dir.path()).unwrap();
        assert_eq!(made.public(), again.public());
        assert!(!dir.path().join(format!("{FILE}.tmp")).exists());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(path(dir.path()))
                .unwrap()
                .permissions()
                .mode();
            assert_eq!(mode & 0o777, 0o600);
        }
    }

    #[test]
    fn a_broken_key_file_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(path(dir.path()), b"short").unwrap();
        assert!(load_or_make(dir.path()).is_err());
    }
}
