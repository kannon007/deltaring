use std::fs;
use std::ops::Deref;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT_TEMP_SEQ: AtomicU64 = AtomicU64::new(1);

/// RAII temporary directory that cleans itself up on drop (including test panics).
#[derive(Debug)]
pub struct ScopedTempDir(PathBuf);

impl ScopedTempDir {
    pub fn new(tag: &str) -> Self {
        let seq = NEXT_TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!("deltaring_{tag}_{}_{}", std::process::id(), seq));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).expect("create scoped temp dir");
        Self(path)
    }

    #[inline]
    pub fn path(&self) -> &Path {
        &self.0
    }
}

impl Deref for ScopedTempDir {
    type Target = Path;

    #[inline]
    fn deref(&self) -> &Path {
        &self.0
    }
}

impl AsRef<Path> for ScopedTempDir {
    #[inline]
    fn as_ref(&self) -> &Path {
        &self.0
    }
}

impl Drop for ScopedTempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
