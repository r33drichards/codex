//! One encrypted vault per private server. Hold the guard across refresh, including
//! publication of the rotated token. Never cache a volume record between locks.
use super::State;
use crate::storage::{directory, read_record};
use anyhow::{Context, Result, anyhow, bail, ensure};
use ring::aead;
use ring::rand::{SecureRandom, SystemRandom};
use std::fs;
use std::io::{ErrorKind, Write};
use std::path::PathBuf;
use tokio::sync::{Mutex, MutexGuard};
use tokio::time::{Duration, sleep, timeout};

// Separate both storage paths and AEAD domains so a loopback fixture can
// never load a deployed account, even if given the same volume and key.
const DOMAIN: &str = if super::LOOPBACK_ONLY {
    "codex-chatgpt-loopback-v1"
} else {
    "codex-chatgpt-v1"
};
const MAX_RECORD: usize = 512 * 1024;
const INVALID: &str = "invalid encrypted account record";

pub(super) struct Vault {
    local: Mutex<State>,
    volume: Option<Volume>,
}

struct Volume {
    dir: PathBuf,
    key: aead::LessSafeKey,
}

pub(super) struct Guard<'a> {
    pub(super) state: State,
    volume: Option<VolumeLock<'a>>,
    local: MutexGuard<'a, State>,
}

impl Vault {
    pub(super) fn new(root: Option<PathBuf>, key: Option<[u8; 32]>) -> Result<Self> {
        let volume = match (root, key) {
            (None, None) => None,
            (Some(root), Some(key)) => {
                ensure!(root.is_absolute(), "account volume must be absolute");
                directory(&root)?;
                let dir = root.join(DOMAIN);
                let builder = &mut fs::DirBuilder::new();
                #[cfg(unix)]
                std::os::unix::fs::DirBuilderExt::mode(builder, 0o700);
                if let Err(error) = builder.create(&dir)
                    && error.kind() != ErrorKind::AlreadyExists
                {
                    return Err(error.into());
                }
                directory(&dir)?;
                let key = aead::UnboundKey::new(&aead::CHACHA20_POLY1305, &key)
                    .map_err(|_| anyhow!("invalid account encryption key"))?;
                Some(Volume {
                    dir,
                    key: aead::LessSafeKey::new(key),
                })
            }
            _ => bail!("account persistence requires both a volume and a key"),
        };
        Ok(Self {
            local: Mutex::default(),
            volume,
        })
    }

    pub(super) async fn lock(&self) -> Result<Guard<'_>> {
        timeout(Duration::from_secs(600), async {
            let local = self.local.lock().await;
            let (volume, state) = match &self.volume {
                Some(volume) => {
                    let lock = volume.acquire().await?;
                    (Some(lock), volume.read()?)
                }
                None => (None, local.clone()),
            };
            Ok(Guard {
                state,
                volume,
                local,
            })
        })
        .await
        .context("account storage busy")?
    }
}

impl Guard<'_> {
    pub(super) fn save(&mut self) -> Result<()> {
        if let Some(lock) = &self.volume {
            lock.write(&self.state)?;
        } else {
            self.local.clone_from(&self.state);
        }
        Ok(())
    }
}

struct VolumeLock<'a>(&'a Volume);

impl Drop for VolumeLock<'_> {
    fn drop(&mut self) {
        let _ = fs::remove_dir(self.0.dir.join("lock"));
    }
}

impl Volume {
    async fn acquire(&self) -> Result<VolumeLock<'_>> {
        let lock = self.dir.join("lock");
        loop {
            directory(self.dir.parent().context("missing account volume")?)?;
            directory(&self.dir)?;
            match fs::create_dir(&lock) {
                Ok(()) => return Ok(VolumeLock(self)),
                Err(error) if error.kind() == ErrorKind::AlreadyExists => {
                    // A crashed/redeployed writer leaves the lock dir on
                    // the volume forever, wedging every turn with
                    // "account storage busy" (2026-12-22). Refresh HTTP
                    // is bounded well under 300s, so a lock older than
                    // that is stale and safe to steal.
                    match fs::symlink_metadata(&lock) {
                        Ok(meta) => {
                            ensure!(meta.is_dir(), "invalid account lock");
                            if meta
                                .modified()
                                .ok()
                                .and_then(|t| t.elapsed().ok())
                                .is_some_and(|age| age > Duration::from_secs(300))
                            {
                                let _ = fs::remove_dir(&lock);
                                continue;
                            }
                        }
                        Err(error) if error.kind() == ErrorKind::NotFound => {}
                        Err(error) => return Err(error.into()),
                    }
                    sleep(Duration::from_millis(100)).await;
                }
                Err(error) => return Err(error.into()),
            }
        }
    }

    fn read(&self) -> Result<State> {
        match fs::symlink_metadata(self.dir.join("record")) {
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(State::default()),
            Err(error) => return Err(error.into()),
            Ok(_) => {}
        }
        let mut record = read_record(&self.dir, MAX_RECORD)?;
        let (nonce, sealed) = record
            .split_at_mut_checked(aead::NONCE_LEN)
            .context(INVALID)?;
        let nonce = aead::Nonce::try_assume_unique_for_key(nonce).map_err(|_| anyhow!(INVALID))?;
        let plaintext = self
            .key
            .open_in_place(nonce, aead::Aad::from(DOMAIN.as_bytes()), sealed)
            .map_err(|_| anyhow!(INVALID))?;
        serde_json::from_slice(plaintext).map_err(|_| anyhow!(INVALID))
    }
}

impl VolumeLock<'_> {
    fn write(&self, state: &State) -> Result<()> {
        // File format: random 96-bit nonce, ciphertext, authentication tag.
        let mut nonce = [0; aead::NONCE_LEN];
        SystemRandom::new()
            .fill(&mut nonce)
            .map_err(|_| anyhow!("account nonce generation failed"))?;
        let mut sealed = serde_json::to_vec(state).map_err(|_| anyhow!(INVALID))?;
        ensure!(
            sealed.len() <= MAX_RECORD - nonce.len() - aead::MAX_TAG_LEN,
            "account record too large"
        );
        self.0
            .key
            .seal_in_place_append_tag(
                aead::Nonce::assume_unique_for_key(nonce),
                aead::Aad::from(DOMAIN.as_bytes()),
                &mut sealed,
            )
            .map_err(|_| anyhow!("account encryption failed"))?;

        let dir = &self.0.dir;
        directory(dir.parent().context("missing account volume")?)?;
        directory(dir)?;
        directory(&dir.join("lock"))?;
        let record = dir.join("record");
        match fs::symlink_metadata(&record) {
            Ok(meta) => ensure!(meta.is_file(), "invalid account record"),
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        let stage = dir.join("lock/next");
        let mut options = fs::OpenOptions::new();
        options.create_new(true).write(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        let mut file = options.open(&stage)?;
        let result = (|| {
            file.write_all(&nonce)?;
            file.write_all(&sealed)?;
            file.sync_all()?;
            drop(file);
            fs::rename(&stage, record)
        })();
        if result.is_err() {
            let _ = fs::remove_file(&stage);
        }
        result.map_err(Into::into)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn reloads_with_fresh_nonces_and_fails_closed_on_corruption() -> Result<()> {
        let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        fs::create_dir(&root)?;
        let open = |key| Vault::new(Some(root.clone()), Some([key; 32]));
        let dir = root.join(DOMAIN);
        let record = dir.join("record");
        let vault = open(1)?;
        let mut guard = vault.lock().await?;
        assert!(fs::create_dir(dir.join("lock")).is_err());
        guard.save()?;
        drop(guard);
        let first = fs::read(&record)?;
        assert!(open(2)?.lock().await.is_err());
        open(1)?.lock().await?.save()?;
        let mut second = fs::read(&record)?;
        assert_ne!(&first[..aead::NONCE_LEN], &second[..aead::NONCE_LEN]);
        second[aead::NONCE_LEN] ^= 1;
        fs::write(&record, second)?;
        assert!(vault.lock().await.is_err());
        fs::remove_file(record)?;
        fs::remove_dir(dir)?;
        fs::remove_dir(root)?;
        Ok(())
    }
}
