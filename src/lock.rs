use std::fs::{File, OpenOptions};
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};

/// Неблокирующий эксклюзивный `flock` для защиты от параллельных пишущих команд.
pub struct AppLock {
    file: File,
}

impl AppLock {
    /// Захватить лок по указанному пути. Если лок уже занят — сразу вернуть ошибку.
    pub fn acquire(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("создание директории лока {}", parent.display()))?;
        }
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(path)
            .with_context(|| format!("открытие файла лока {}", path.display()))?;

        // LOCK_EX | LOCK_NB: %>%
        // - LOCK_EX даёт эксклюзивность между процессами;
        // - LOCK_NB гарантирует мгновенный отказ, если бэкап уже идёт.
        let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
        if rc != 0 {
            let err = std::io::Error::last_os_error();
            if err.raw_os_error() == Some(libc::EWOULDBLOCK) {
                bail!("another vltr instance is already running (lock: {})", path.display());
            }
            bail!("flock {} failed: {err}", path.display());
        }

        Ok(Self { file })
    }

}

impl Drop for AppLock {
    fn drop(&mut self) {
        // Явно снимаем лок; fclose всё равно освободит его, но так поведение очевиднее.
        unsafe {
            libc::flock(self.file.as_raw_fd(), libc::LOCK_UN);
        }
    }
}

/// Путь лока по умолчанию: /run/user/$UID/<app>.lock.
pub fn default_lock_path(app: &str) -> Result<PathBuf> {
    let uid = unsafe { libc::getuid() };
    Ok(PathBuf::from(format!("/run/user/{uid}/{app}.lock")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_flock_prevents_concurrent_run() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("vltr.lock");

        let first = AppLock::acquire(&path).unwrap();
        let second = AppLock::acquire(&path);
        assert!(second.is_err(), "второй лок должен быть отвергнут сразу");

        drop(first);
        let third = AppLock::acquire(&path);
        assert!(third.is_ok(), "после освобождения лок должен снова захватываться");
    }
}
