use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};

const MAX_TORN_READ_ATTEMPTS: u32 = 3;
const TORN_READ_PAUSE: Duration = Duration::from_millis(500);

/// Метаданные исходного файла, зафиксированные при чтении.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileMeta {
    pub size: u64,
    pub mode: u32,
    pub mtime_unix: i64,
}

impl FileMeta {
    fn from_metadata(meta: &fs::Metadata) -> Self {
        let mtime_unix = meta
            .modified()
            .ok()
            .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
            .map(|d| d.as_secs() as i64)
            .unwrap_or(0);
        Self {
            size: meta.len(),
            mode: meta.permissions().mode() & 0o777,
            mtime_unix,
        }
    }
}

/// Прочитать файл, защищаясь от torn-read: сверяем `(len, mtime)` до и после
/// чтения. Если файл менялся во время чтения — повторяем до 3 раз с паузой 500 мс.
pub fn read_file_safe(path: &Path) -> Result<(Vec<u8>, FileMeta)> {
    for attempt in 0..=MAX_TORN_READ_ATTEMPTS {
        // symlink_metadata, а не metadata: хотим видеть сам симлинк как спецфайл,
        // а не его цель, иначе будет разрешено читать за пределы таргета.
        let before = fs::symlink_metadata(path)
            .with_context(|| format!("stat до чтения {}", path.display()))?;
        if !before.is_file() {
            bail!("{} не является обычным файлом", path.display());
        }
        let before_meta = FileMeta::from_metadata(&before);

        let data = fs::read(path).with_context(|| format!("чтение {}", path.display()))?;

        let after = fs::symlink_metadata(path)
            .with_context(|| format!("stat после чтения {}", path.display()))?;
        let after_meta = FileMeta::from_metadata(&after);

        if before_meta == after_meta && data.len() as u64 == before_meta.size {
            return Ok((data, before_meta));
        }
        if attempt < MAX_TORN_READ_ATTEMPTS {
            thread::sleep(TORN_READ_PAUSE);
        }
    }
    bail!(
        "не удалось стабильно прочитать {}: файл постоянно меняется",
        path.display()
    )
}

/// `fsync` самой директории нужен, чтобы запись имени файла в каталог
/// пережила потерю питания/размонтирование.
pub fn fsync_dir(dir: &Path) -> Result<()> {
    let handle =
        File::open(dir).with_context(|| format!("открытие директории {}", dir.display()))?;
    handle
        .sync_all()
        .with_context(|| format!("fsync директории {}", dir.display()))
}

/// Сбросить страницы файла из Page Cache, чтобы последующее чтение шло с диска.
pub fn drop_page_cache(file: &File) -> Result<()> {
    use std::os::unix::io::AsRawFd;
    let fd = file.as_raw_fd();
    // SAFETY: fd валиден, пока живет `file`. posix_fadvise не владеет fd.
    let ret = unsafe { libc::posix_fadvise(fd, 0, 0, libc::POSIX_FADV_DONTNEED) };
    if ret != 0 {
        bail!("posix_fadvise(POSIX_FADV_DONTNEED) вернул ошибку {ret}");
    }
    Ok(())
}

/// Записать объект в CAS-директорию с полным пайплайном отказоустойчивости:
/// tmp-файл → sync_all → rename → fsync_dir → chmod 0400 → drop_page_cache →
/// перечитать с диска и сверить BLAKE3. Если объект уже есть — не трогаем.
pub fn write_object_verified(objects_dir: &Path, hash: &str, data: &[u8]) -> Result<()> {
    let final_path = objects_dir.join(hash);
    if final_path.exists() {
        return Ok(());
    }

    let tmp_path = objects_dir.join(format!("{hash}.tmp.{}", std::process::id()));
    write_tmp_and_rename(&tmp_path, &final_path, data)?;
    fsync_dir(objects_dir)?;

    // Объекты неизменяемы: делаем их read-only.
    fs::set_permissions(&final_path, fs::Permissions::from_mode(0o400))
        .with_context(|| format!("chmod 0400 {}", final_path.display()))?;

    verify_object_no_cache(&final_path, hash).inspect_err(|_| {
        // Битый объект не оставляем, чтобы не отравить последующие запуски.
        let _ = fs::remove_file(&final_path);
    })
}

fn write_tmp_and_rename(tmp_path: &Path, final_path: &Path, data: &[u8]) -> Result<()> {
    let mut tmp = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(tmp_path)
        .with_context(|| format!("создание временного объекта {}", tmp_path.display()))?;
    tmp.write_all(data)
        .with_context(|| format!("запись временного объекта {}", tmp_path.display()))?;
    tmp.sync_all()
        .with_context(|| format!("sync_all {}", tmp_path.display()))?;
    drop(tmp);

    fs::rename(tmp_path, final_path)
        .with_context(|| format!("rename {} -> {}", tmp_path.display(), final_path.display()))?;
    Ok(())
}

/// Прочитать объект с диска (минуя Page Cache) и сверить его BLAKE3.
pub fn verify_object_no_cache(path: &Path, expected_hash: &str) -> Result<()> {
    let mut file =
        File::open(path).with_context(|| format!("открытие объекта {}", path.display()))?;
    drop_page_cache(&file)?;

    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)
        .with_context(|| format!("чтение объекта {}", path.display()))?;

    let actual = blake3::hash(&bytes).to_hex().to_string();
    if actual != expected_hash {
        bail!(
            "хеш объекта {} не совпал: ожидался {expected_hash}, получен {actual}",
            path.display()
        );
    }
    Ok(())
}

/// Хешировать байты BLAKE3 в hex.
pub fn blake3_hex(data: &[u8]) -> String {
    blake3::hash(data).to_hex().to_string()
}

/// Текущее время в unix-секундах (используется для метаданных файлов).
#[allow(dead_code)]
pub fn now_unix() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn test_write_object_verified_and_permissions() {
        let dir = tempfile::tempdir().unwrap();
        let data = b"hello cas";
        let hash = blake3_hex(data);

        write_object_verified(dir.path(), &hash, data).unwrap();

        let path = dir.path().join(&hash);
        assert!(path.exists());
        let mode = fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o400, "объект должен быть read-only");
        assert!(!dir.path().join(format!("{hash}.tmp")).exists());
    }

    #[test]
    fn test_write_object_idempotent() {
        let dir = tempfile::tempdir().unwrap();
        let data = b"same";
        let hash = blake3_hex(data);
        write_object_verified(dir.path(), &hash, data).unwrap();
        // Повторная запись существующего объекта — no-op, не падает на 0400.
        write_object_verified(dir.path(), &hash, data).unwrap();
    }

    #[test]
    fn test_verify_detects_corruption() {
        let dir = tempfile::tempdir().unwrap();
        let data = b"important";
        let hash = blake3_hex(data);
        let path = dir.path().join(&hash);
        write_object_verified(dir.path(), &hash, data).unwrap();

        // Снимаем read-only и портим один байт.
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        let mut bytes = fs::read(&path).unwrap();
        bytes[0] ^= 0xFF;
        fs::write(&path, &bytes).unwrap();

        assert!(verify_object_no_cache(&path, &hash).is_err());
    }

    #[test]
    fn test_read_file_safe_metadata() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("f.txt");
        fs::write(&path, b"abc").unwrap();
        let (data, meta) = read_file_safe(&path).unwrap();
        assert_eq!(data, b"abc");
        assert_eq!(meta.size, 3);
    }

    #[test]
    fn test_read_file_safe_rejects_special() {
        let dir = tempfile::tempdir().unwrap();
        let link = dir.path().join("link");
        let target = dir.path().join("real");
        fs::write(&target, b"x").unwrap();
        std::os::unix::fs::symlink(&target, &link).unwrap();
        assert!(read_file_safe(&link).is_err());
    }

    #[test]
    fn test_fsync_dir_ok() {
        let dir = tempfile::tempdir().unwrap();
        fsync_dir(dir.path()).unwrap();
    }
}
