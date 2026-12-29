use std::ops::Deref;
use std::path::Path;

use tempfile::{Builder, TempDir};

/// RAII temporary directory backed by `tempfile::TempDir` that cleans itself up on drop.
#[derive(Debug)]
pub struct ScopedTempDir(TempDir);

impl ScopedTempDir {
    pub fn new(tag: &str) -> Self {
        let prefix = format!("deltaring_{tag}_");
        let dir = Builder::new()
            .prefix(&prefix)
            .tempdir()
            .expect("create scoped temp dir");
        Self(dir)
    }

    #[inline]
    pub fn path(&self) -> &Path {
        self.0.path()
    }
}

impl Deref for ScopedTempDir {
    type Target = Path;

    #[inline]
    fn deref(&self) -> &Path {
        self.0.path()
    }
}

impl AsRef<Path> for ScopedTempDir {
    #[inline]
    fn as_ref(&self) -> &Path {
        self.0.path()
    }
}
