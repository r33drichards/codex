//! Keep the common driver API available without linking local launch backends.
use std::collections::HashMap;
use std::ffi::OsStr;
use std::io;
use std::path::Path;

use crate::SpawnedProcess;

pub(crate) fn unsupported() -> io::Error {
    io::Error::new(
        io::ErrorKind::Unsupported,
        "local process execution is disabled on WASI",
    )
}

pub mod pipe {
    use super::*;

    pub async fn spawn_process(
        _program: impl AsRef<OsStr>,
        _args: &[String],
        _cwd: &Path,
        _env: &HashMap<String, String>,
        _arg0: &Option<String>,
        _inherited_fds: &[i32],
    ) -> anyhow::Result<SpawnedProcess> {
        Err(unsupported().into())
    }

    pub use spawn_process as spawn_process_no_stdin;
}

pub mod pty {
    use super::*;
    pub use crate::ChildFds;
    use crate::TerminalSize;

    pub fn conpty_supported() -> bool {
        false
    }

    pub async fn spawn_process(
        _program: impl AsRef<OsStr>,
        _args: &[String],
        _cwd: &Path,
        _env: &HashMap<String, String>,
        _arg0: &Option<String>,
        _size: TerminalSize,
        _inherited_fds: ChildFds<'_>,
    ) -> anyhow::Result<SpawnedProcess> {
        Err(unsupported().into())
    }
}
