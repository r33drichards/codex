#![cfg_attr(all(target_os = "wasi", target_vendor = "wasmer"), feature(wasi_ext))]

// Isolate the repository helper from the rest of the Git crate.
type GitToolingError = std::io::Error;
#[path = "../../../codex-rs/git-utils/src/platform.rs"]
mod platform;

#[tokio::main(worker_threads = 2)]
async fn main() -> std::io::Result<()> {
    use std::path::Path;

    let dir = std::env::temp_dir().join(format!("codex-check-{}", std::process::id()));
    std::fs::create_dir(&dir)?;
    let path = dir.join("target.txt");
    let link = dir.join("link.txt");
    std::fs::write(&path, "hello")?;
    let target = Path::new("target.txt");
    platform::create_symlink(&path, target, &link)?;
    assert_eq!(std::fs::read_link(&link)?, target);
    assert_eq!(std::fs::read_to_string(&link)?, "hello");
    std::fs::remove_file(link)?;
    std::fs::remove_file(path)?;
    std::fs::remove_dir(dir)?;
    #[cfg(target_os = "wasi")]
    {
        use codex_utils_pty as pty;
        use std::io::ErrorKind;
        let env = std::collections::HashMap::new();
        let cwd = Path::new(".");
        assert!(!pty::conpty_supported());
        assert_eq!(
            pty::Command::new("disabled").spawn().err().unwrap().kind(),
            ErrorKind::Unsupported
        );
        for result in [
            pty::spawn_pipe_process("disabled", &[], cwd, &env, &None, &[]).await,
            pty::spawn_pipe_process_no_stdin("disabled", &[], cwd, &env, &None, &[]).await,
            pty::spawn_pty_process(
                "disabled",
                &[],
                cwd,
                &env,
                &None,
                pty::TerminalSize::default(),
                pty::ChildFds::Attached(&[]),
            )
            .await,
        ] {
            let err = result.err().expect("local launch must fail");
            assert_eq!(
                err.downcast_ref::<std::io::Error>().unwrap().kind(),
                ErrorKind::Unsupported
            );
        }
        println!("All four local launch paths returned Unsupported");
    }
    println!("Runtime and Git symlink check passed");
    Ok(())
}
