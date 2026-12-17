use std::collections::BTreeSet;
use std::fs;
use std::io::{self, Write};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use chrono::Utc;

use crate::cas::{SnapshotManifest, load_manifest};
use crate::config::Config;
use crate::fs_safe::{blake3_hex, fsync_dir, verify_object_no_cache};
use crate::syncthing::SyncthingApi;

/// RAII-guard: удаляет временную директорию inspect при drop (в т.ч. при ошибке).
pub struct InspectGuard {
    path: PathBuf,
}

impl InspectGuard {
    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for InspectGuard {
    fn drop(&mut self) {
        // Гарантируем очистку tmpfs даже при раннем возврате/панике.
        let _ = fs::remove_dir_all(&self.path);
    }
}

/// Распаковать снапшот во временную директорию tmpfs и дождаться Enter.
/// Директория удаляется автоматически при выходе из функции (в т.ч. по SIGINT/SIGTERM).
pub fn inspect(dest: &Path, snapshot_id: &str, tmpfs_base: &Path) -> Result<()> {
    let manifest = load_manifest(&dest.join("snapshots").join(format!("{snapshot_id}.json")))?;
    verify_manifest_objects(dest, &manifest)?;

    let inspect_root = tmpfs_base.join(format!("inspect-{snapshot_id}"));
    if inspect_root.exists() {
        fs::remove_dir_all(&inspect_root)
            .with_context(|| format!("очистка старой директории {}", inspect_root.display()))?;
    }
    fs::create_dir_all(&inspect_root)
        .with_context(|| format!("создание {}", inspect_root.display()))?;
    // tmpfs-директория должна быть доступна только владельцу.
    fs::set_permissions(&inspect_root, fs::Permissions::from_mode(0o700))
        .with_context(|| format!("chmod 0700 {}", inspect_root.display()))?;

    let guard = InspectGuard {
        path: inspect_root.clone(),
    };
    extract_manifest(dest, &manifest, guard.path())?;

    print_inspect_summary(&manifest, guard.path());
    wait_for_enter_or_signal();
    // guard удалит директорию при drop.
    drop(guard);
    Ok(())
}

fn print_inspect_summary(manifest: &SnapshotManifest, root: &Path) {
    println!("Snapshot: {}", manifest.timestamp_utc);
    println!("Распаковано в RAM (tmpfs): {}", root.display());
    println!("Эта копия не пишется на SSD и не видна Syncthing.");
    println!();

    if !manifest.targets.is_empty() {
        println!("Таргеты:");
        for name in manifest.targets.keys() {
            println!("  - {}/", name);
        }
        println!();
    }

    let mut kdbx_files = Vec::new();
    for (target_name, files) in &manifest.targets {
        for rel in files.keys() {
            if rel.to_ascii_lowercase().ends_with(".kdbx") {
                kdbx_files.push(root.join(target_name).join(rel));
            }
        }
    }

    if kdbx_files.is_empty() {
        println!("KDBX-файлы: не найдены");
    } else {
        println!("KDBX-файлы (можно открыть напрямую):");
        for p in &kdbx_files {
            println!("  - {}", p.display());
        }
    }
    println!();
    println!("Нажмите Enter для удаления временной директории (или Ctrl+C)...");
}

/// Распаковать снапшот в tmpfs без ожидания ввода (используется в тестах).
#[cfg(test)]
pub fn inspect_once(dest: &Path, snapshot_id: &str, tmpfs_base: &Path) -> Result<InspectGuard> {
    let manifest = load_manifest(&dest.join("snapshots").join(format!("{snapshot_id}.json")))?;
    verify_manifest_objects(dest, &manifest)?;

    let inspect_root = tmpfs_base.join(format!("inspect-{snapshot_id}"));
    if inspect_root.exists() {
        fs::remove_dir_all(&inspect_root)
            .with_context(|| format!("очистка старой директории {}", inspect_root.display()))?;
    }
    fs::create_dir_all(&inspect_root)
        .with_context(|| format!("создание {}", inspect_root.display()))?;
    fs::set_permissions(&inspect_root, fs::Permissions::from_mode(0o700))
        .with_context(|| format!("chmod 0700 {}", inspect_root.display()))?;

    let guard = InspectGuard { path: inspect_root.clone() };
    extract_manifest(dest, &manifest, guard.path())?;
    Ok(guard)
}

fn wait_for_enter_or_signal() {
    use std::sync::atomic::{AtomicBool, Ordering};
    static SIGNALED: AtomicBool = AtomicBool::new(false);

    unsafe extern "C" fn handler(_: libc::c_int) {
        SIGNALED.store(true, Ordering::SeqCst);
    }

    // Устанавливаем простые обработчики SIGINT/SIGTERM, чтобы выйти из ожидания и дать RAII отработать.
    unsafe {
        let mut sa: libc::sigaction = std::mem::zeroed();
        sa.sa_sigaction = handler as *const () as usize;
        libc::sigemptyset(&mut sa.sa_mask);
        sa.sa_flags = 0;
        let _ = libc::sigaction(libc::SIGINT, &sa, std::ptr::null_mut());
        let _ = libc::sigaction(libc::SIGTERM, &sa, std::ptr::null_mut());
    }

    let mut buf = [0u8; 1];
    loop {
        if SIGNALED.load(Ordering::SeqCst) {
            // Не печатаем из обработчика/цикла сигнала: важен только выход и RAII-очистка.
            return;
        }
        let mut pfd = libc::pollfd {
            fd: 0,
            events: libc::POLLIN,
            revents: 0,
        };
        // Короткий таймаут, чтобы увидеть флаг сигнала даже если poll не прервётся.
        let rc = unsafe { libc::poll(&mut pfd as *mut libc::pollfd, 1, 250) };
        if rc < 0 {
            let err = std::io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                // EINTR: сигнал мог установить флаг.
                continue;
            }
            return;
        }
        if rc == 0 {
            continue;
        }
        if (pfd.revents & libc::POLLIN) != 0 {
            let n = unsafe { libc::read(0, buf.as_mut_ptr() as *mut libc::c_void, 1) };
            if n <= 0 {
                return;
            }
            // Любой ввод (включая Enter) завершает inspect.
            return;
        }
        if (pfd.revents & (libc::POLLHUP | libc::POLLERR)) != 0 {
            return;
        }
    }
}

/// Выполнить restore выбранного снапшота.
pub fn restore(
    dest: &Path,
    config: &Config,
    snapshot_id: &str,
    targets_filter: Option<&[String]>,
    syncthing_api: Option<&dyn SyncthingApi>,
    _force: bool,
) -> Result<()> {
    let manifest = load_manifest(&dest.join("snapshots").join(format!("{snapshot_id}.json")))?;
    let selected = select_targets(&manifest, targets_filter)?;
    verify_manifest_objects_for_targets(dest, &manifest, &selected)?;

    // Аварийный локальный бэкап текущих файлов перед изменением.
    create_emergency_backup(config, &selected)?;

    // Если восстанавливаем таргет Syncthing — ставим папку на паузу до записи.
    let paused_folders = pause_syncthing_folders(config, &selected, syncthing_api)?;

    let restore_result = restore_selected(dest, config, &manifest, &selected);

    // Снимаем паузу только после явного подтверждения пользователя.
    if !paused_folders.is_empty() {
        prompt_resume_syncthing(&paused_folders, syncthing_api);
    }

    restore_result
}

fn restore_selected(
    dest: &Path,
    config: &Config,
    manifest: &SnapshotManifest,
    selected: &[String],
) -> Result<()> {
    for name in selected {
        let target_cfg = config.targets.get(name).with_context(|| {
            format!("таргет `{name}` есть в снапшоте, но отсутствует в конфиге")
        })?;
        let entries = manifest
            .targets
            .get(name)
            .with_context(|| format!("в снапшоте нет таргета `{name}`"))?;
        restore_target(dest, name, target_cfg.path.as_path(), entries)?;
        apply_target_permissions(name, &target_cfg.path)?;
    }
    Ok(())
}

fn restore_target(
    dest: &Path,
    target_name: &str,
    target_root: &Path,
    entries: &std::collections::BTreeMap<String, crate::cas::FileEntry>,
) -> Result<()> {
    fs::create_dir_all(target_root)
        .with_context(|| format!("создание корня таргета {}", target_root.display()))?;

    for (rel_path, entry) in entries {
        let src_object = dest.join("objects").join(&entry.blake3);
        let dst_path = target_root.join(rel_path);
        if let Some(parent) = dst_path.parent() {
            fs::create_dir_all(parent)
                .with_context(|| format!("создание директории {}", parent.display()))?;
        }

        if is_known_hosts(target_name, rel_path) && dst_path.exists() {
            restore_known_hosts_merged(&src_object, &dst_path)?;
            continue;
        }

        if dst_path.exists() {
            maybe_backup_existing(&dst_path, &src_object, target_name)?;
        }
        copy_object_atomic(&src_object, &dst_path, entry.mode)?;
    }
    Ok(())
}

fn maybe_backup_existing(dst_path: &Path, src_object: &Path, target_name: &str) -> Result<()> {
    // Для ssh/gnupg не затираем отличающийся локальный файл молча.
    if target_name != "ssh" && target_name != "gnupg" {
        return Ok(());
    }
    let existing = fs::read(dst_path)
        .with_context(|| format!("чтение существующего файла {}", dst_path.display()))?;
    let incoming = fs::read(src_object)
        .with_context(|| format!("чтение объекта снапшота {}", src_object.display()))?;
    let existing_hash = blake3_hex(&existing);
    let incoming_hash = blake3_hex(&incoming);
    if existing_hash == incoming_hash {
        return Ok(());
    }
    let bak_path = backup_path_for(dst_path);
    if bak_path.exists() {
        // Уже есть bak от предыдущего restore — не перетираем его.
        return Ok(());
    }
    fs::copy(dst_path, &bak_path)
        .with_context(|| format!("создание bak {} -> {}", dst_path.display(), bak_path.display()))?;
    Ok(())
}

fn backup_path_for(path: &Path) -> PathBuf {
    let name = path
        .file_name()
        .map(|n| n.to_string_lossy().to_string())
        .unwrap_or_else(|| "file".to_string());
    path.with_file_name(format!("{name}.pre-restore.bak"))
}

fn restore_known_hosts_merged(src_object: &Path, dst_path: &Path) -> Result<()> {
    let incoming = fs::read_to_string(src_object)
        .with_context(|| format!("чтение known_hosts из снапшота {}", src_object.display()))?;
    let local = fs::read_to_string(dst_path)
        .with_context(|| format!("чтение локального known_hosts {}", dst_path.display()))?;
    let merged = merge_known_hosts(&local, &incoming);
    write_text_atomic(dst_path, &merged, 0o600)
}

/// Построчный union-merge: сохраняет уникальные непустые строки, сохраняя порядок.
pub fn merge_known_hosts(local: &str, incoming: &str) -> String {
    let mut seen: BTreeSet<String> = BTreeSet::new();
    let mut out: Vec<String> = Vec::new();

    for line in local.lines().chain(incoming.lines()) {
        let trimmed_end = line.trim_end();
        if trimmed_end.trim().is_empty() {
            continue;
        }
        let key = trimmed_end.to_string();
        if seen.insert(key.clone()) {
            out.push(key);
        }
    }
    if out.is_empty() {
        String::new()
    } else {
        let mut s = out.join("\n");
        s.push('\n');
        s
    }
}

fn is_known_hosts(target_name: &str, rel_path: &str) -> bool {
    target_name == "ssh" && (rel_path == "known_hosts" || rel_path.ends_with("/known_hosts"))
}

fn copy_object_atomic(src_object: &Path, dst_path: &Path, mode: u32) -> Result<()> {
    let data = fs::read(src_object)
        .with_context(|| format!("чтение объекта {}", src_object.display()))?;
    // Проверяем целостность объекта по имени (имя = blake3 hex).
    let expected = src_object
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("");
    if !expected.is_empty() {
        let actual = blake3_hex(&data);
        if actual != expected {
            bail!(
                "объект {} повреждён: ожидался {}, получен {}",
                src_object.display(),
                expected,
                actual
            );
        }
    }
    write_bytes_atomic(dst_path, &data, mode)
}

fn write_bytes_atomic(path: &Path, data: &[u8], mode: u32) -> Result<()> {
    let tmp = tmp_path_for(path);
    {
        let mut f = fs::File::create(&tmp)
            .with_context(|| format!("создание временного файла {}", tmp.display()))?;
        f.write_all(data)
            .with_context(|| format!("запись {}", tmp.display()))?;
        f.sync_all()
            .with_context(|| format!("sync_all {}", tmp.display()))?;
    }
    fs::set_permissions(&tmp, fs::Permissions::from_mode(mode & 0o777))
        .with_context(|| format!("chmod {:o} {}", mode & 0o777, tmp.display()))?;
    fs::rename(&tmp, path)
        .with_context(|| format!("rename {} -> {}", tmp.display(), path.display()))?;
    fsync_parent_dir(path)?;
    Ok(())
}

fn write_text_atomic(path: &Path, text: &str, mode: u32) -> Result<()> {
    write_bytes_atomic(path, text.as_bytes(), mode)
}

fn tmp_path_for(path: &Path) -> PathBuf {
    let name = path
        .file_name()
        .map(|n| n.to_string_lossy().to_string())
        .unwrap_or_else(|| "file".to_string());
    path.with_file_name(format!(".{name}.tmp.{}", std::process::id()))
}

fn fsync_parent_dir(path: &Path) -> Result<()> {
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    fsync_dir(parent)
}

fn extract_manifest(dest: &Path, manifest: &SnapshotManifest, root: &Path) -> Result<()> {
    for (target_name, entries) in &manifest.targets {
        let target_root = root.join(target_name);
        fs::create_dir_all(&target_root)
            .with_context(|| format!("создание {}", target_root.display()))?;
        // Корень таргета в inspect доступен только владельцу.
        fs::set_permissions(&target_root, fs::Permissions::from_mode(0o700))
            .with_context(|| format!("chmod 0700 {}", target_root.display()))?;

        for (rel_path, entry) in entries {
            let src = dest.join("objects").join(&entry.blake3);
            let dst = target_root.join(rel_path);
            if let Some(parent) = dst.parent() {
                fs::create_dir_all(parent)
                    .with_context(|| format!("создание {}", parent.display()))?;
                fs::set_permissions(parent, fs::Permissions::from_mode(0o700))
                    .with_context(|| format!("chmod 0700 {}", parent.display()))?;
            }
            let data = fs::read(&src).with_context(|| format!("чтение объекта {}", src.display()))?;
            let actual = blake3_hex(&data);
            if actual != entry.blake3 {
                bail!("объект {} повреждён при inspect", src.display());
            }
            fs::write(&dst, &data).with_context(|| format!("запись {}", dst.display()))?;
            // В inspect все файлы только для владельца.
            fs::set_permissions(&dst, fs::Permissions::from_mode(0o600))
                .with_context(|| format!("chmod 0600 {}", dst.display()))?;
        }
    }
    Ok(())
}

fn verify_manifest_objects(dest: &Path, manifest: &SnapshotManifest) -> Result<()> {
    let objects_dir = dest.join("objects");
    for entries in manifest.targets.values() {
        for (rel_path, entry) in entries {
            verify_object_no_cache(&objects_dir.join(&entry.blake3), &entry.blake3)
                .with_context(|| format!("проверка объекта для {rel_path} перед операцией"))?;
        }
    }
    Ok(())
}

fn verify_manifest_objects_for_targets(
    dest: &Path,
    manifest: &SnapshotManifest,
    selected: &[String],
) -> Result<()> {
    let objects_dir = dest.join("objects");
    for name in selected {
        let entries = manifest
            .targets
            .get(name)
            .with_context(|| format!("в снапшоте нет таргета `{name}`"))?;
        for (rel_path, entry) in entries {
            verify_object_no_cache(&objects_dir.join(&entry.blake3), &entry.blake3)
                .with_context(|| format!("проверка объекта для {name}:{rel_path} перед restore"))?;
        }
    }
    Ok(())
}

fn select_targets(
    manifest: &SnapshotManifest,
    targets_filter: Option<&[String]>,
) -> Result<Vec<String>> {
    let Some(filter) = targets_filter else {
        return Ok(manifest.targets.keys().cloned().collect());
    };
    if filter.is_empty() {
        bail!("список --target пуст");
    }
    for name in filter {
        if !manifest.targets.contains_key(name) {
            bail!("в снапшоте нет таргета `{name}`");
        }
    }
    Ok(filter.to_vec())
}

fn create_emergency_backup(config: &Config, selected: &[String]) -> Result<()> {
    let ts = Utc::now().format("%Y%m%dT%H%M%SZ").to_string();
    for name in selected {
        let Some(target) = config.targets.get(name) else {
            continue;
        };
        let root = &target.path;
        if !root.exists() {
            continue;
        }
        let backup_dir = emergency_backup_dir(root, name, &ts);
        // Копируем текущее состояние таргета как есть (best-effort safety net).
        copy_tree_simple(root, &backup_dir)
            .with_context(|| format!("создание аварийного бэкапа {}", backup_dir.display()))?;
        eprintln!("emergency backup: {} -> {}", root.display(), backup_dir.display());
    }
    Ok(())
}

fn emergency_backup_dir(root: &Path, target_name: &str, ts: &str) -> PathBuf {
    // Кладём рядом с таргетом, а не внутрь, чтобы не попасть в рекурсию копирования
    // и не загрязнить восстанавливаемый каталог.
    let base = root.file_name().and_then(|n| n.to_str()).unwrap_or(target_name);
    let parent = root.parent().unwrap_or(root);
    parent.join(format!(".{base}.emergency-pre-restore-{ts}"))
}

fn copy_tree_simple(src: &Path, dst: &Path) -> Result<()> {
    fs::create_dir_all(dst).with_context(|| format!("создание {}", dst.display()))?;
    for entry in walkdir::WalkDir::new(src).follow_links(false).into_iter() {
        let entry = entry.with_context(|| format!("обход {}", src.display()))?;
        let rel = entry
            .path()
            .strip_prefix(src)
            .with_context(|| format!("strip_prefix {}", entry.path().display()))?;
        if rel.as_os_str().is_empty() {
            continue;
        }
        // Не копируем предыдущие аварийные бэкапы в новый.
        if rel
            .components()
            .any(|c| c.as_os_str().to_string_lossy().starts_with(".emergency-pre-restore-"))
        {
            continue;
        }
        let out = dst.join(rel);
        if entry.file_type().is_dir() {
            fs::create_dir_all(&out).with_context(|| format!("создание {}", out.display()))?;
        } else if entry.file_type().is_file() {
            if let Some(parent) = out.parent() {
                fs::create_dir_all(parent)?;
            }
            fs::copy(entry.path(), &out)
                .with_context(|| format!("копирование {} -> {}", entry.path().display(), out.display()))?;
        }
        // спецфайлы/симлинки пропускаем
    }
    Ok(())
}

fn pause_syncthing_folders(
    config: &Config,
    selected: &[String],
    syncthing_api: Option<&dyn SyncthingApi>,
) -> Result<Vec<String>> {
    let mut paused = Vec::new();
    let Some(api) = syncthing_api else {
        return Ok(paused);
    };
    for name in selected {
        let Some(target) = config.targets.get(name) else { continue; };
        let Some(folder_id) = target.syncthing_folder_id.as_deref() else { continue; };
        api.set_folder_paused(folder_id, true)
            .with_context(|| format!("пауза Syncthing folder {folder_id} для таргета {name}"))?;
        eprintln!("Syncthing folder '{folder_id}' paused for restore of '{name}'");
        paused.push(folder_id.to_string());
    }
    Ok(paused)
}

fn prompt_resume_syncthing(paused_folders: &[String], syncthing_api: Option<&dyn SyncthingApi>) {
    let Some(api) = syncthing_api else {
        return;
    };
    eprintln!("Syncthing folders paused: {}", paused_folders.join(", "));
    eprint!("Снять папку с паузы в Syncthing? [y/N]: ");
    let _ = io::stderr().flush();
    let mut answer = String::new();
    if io::stdin().read_line(&mut answer).is_err() {
        eprintln!("не удалось прочитать ответ; папки остаются на паузе");
        return;
    }
    let yes = matches!(answer.trim(), "y" | "Y" | "yes" | "YES");
    if !yes {
        eprintln!("папки остаются на паузе (снимите паузу вручную в Syncthing)");
        return;
    }
    for folder_id in paused_folders {
        match api.set_folder_paused(folder_id, false) {
            Ok(()) => eprintln!("Syncthing folder '{folder_id}' resumed"),
            Err(err) => eprintln!("warning: не удалось снять паузу {folder_id}: {err:#}"),
        }
    }
}

fn apply_target_permissions(target_name: &str, root: &Path) -> Result<()> {
    if target_name != "ssh" && target_name != "gnupg" {
        return Ok(());
    }
    if !root.exists() {
        return Ok(());
    }
    // Корень таргета 0700.
    fs::set_permissions(root, fs::Permissions::from_mode(0o700))
        .with_context(|| format!("chmod 0700 {}", root.display()))?;

    for entry in walkdir::WalkDir::new(root).follow_links(false).into_iter() {
        let entry = entry.with_context(|| format!("обход {}", root.display()))?;
        let path = entry.path();
        if entry.file_type().is_dir() {
            let name = entry.file_name().to_string_lossy();
            if name == "private-keys-v1.d" || path == root {
                fs::set_permissions(path, fs::Permissions::from_mode(0o700))
                    .with_context(|| format!("chmod 0700 {}", path.display()))?;
            } else {
                // Директории внутри ssh/gnupg по умолчанию приватные.
                fs::set_permissions(path, fs::Permissions::from_mode(0o700))
                    .with_context(|| format!("chmod 0700 {}", path.display()))?;
            }
        } else if entry.file_type().is_file() {
            let mode = mode_for_sensitive_file(path);
            fs::set_permissions(path, fs::Permissions::from_mode(mode))
                .with_context(|| format!("chmod {:o} {}", mode, path.display()))?;
        }
    }
    Ok(())
}

fn mode_for_sensitive_file(path: &Path) -> u32 {
    let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
    if name.ends_with(".pub") || name == "known_hosts" || name == "config" {
        0o644
    } else {
        // Приватные ключи и прочие секретные файлы.
        0o600
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cas::{CasStore, prune};
    use crate::syncthing::{DeviceStat, FolderStatus};
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    fn write_config(dir: &Path, dest: &Path, targets: &[(&str, &Path, Option<&str>)]) -> PathBuf {
        let mut toml = format!("dest = \"{}\"\n\n", dest.display());
        for (name, path, fid) in targets {
            toml.push_str(&format!("[targets.{name}]\npath = \"{}\"\n", path.display()));
            if let Some(id) = fid { toml.push_str(&format!("syncthing_folder_id = \"{id}\"\n")); }
            toml.push('\n');
        }
        let p = dir.join("config.toml");
        fs::write(&p, toml).unwrap();
        p
    }

    fn make_snapshot(dir: &Path, dest: &Path, vault: &Path, ssh: &Path) -> (Config, String) {
        let cfg_path = write_config(
            dir,
            dest,
            &[("vault", vault, Some("vault-folder")), ("ssh", ssh, None)],
        );
        let config = Config::load(&cfg_path).unwrap();
        fs::create_dir_all(vault).unwrap();
        fs::write(vault.join("secret.txt"), b"vault-data").unwrap();
        fs::create_dir_all(ssh).unwrap();
        fs::write(ssh.join("id_ed25519"), b"private-key").unwrap();
        fs::write(ssh.join("known_hosts"), b"host-a key-a\n").unwrap();

        let store = CasStore::new(dest.to_path_buf());
        store.backup_with_syncthing(&config, false, None, None).unwrap();
        let name = fs::read_dir(dest.join("snapshots")).unwrap()
            .next().unwrap().unwrap().file_name().to_string_lossy().to_string();
        let id = name.trim_end_matches(".json").to_string();
        (config, id)
    }

    #[test]
    fn test_inspect_permissions_and_cleanup() {
        let root = tempfile::tempdir().unwrap();
        let dest = root.path().join("cas");
        let vault = root.path().join("vault");
        let ssh = root.path().join("ssh");
        fs::create_dir_all(&vault).unwrap();
        let (_config, id) = make_snapshot(root.path(), &dest, &vault, &ssh);

        let tmpfs = root.path().join("tmpfs");
        fs::create_dir_all(&tmpfs).unwrap();
        {
            let guard = inspect_once(&dest, &id, &tmpfs).unwrap();
            let mode = fs::metadata(guard.path()).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o700);
            let file = guard.path().join("vault/secret.txt");
            let fmode = fs::metadata(&file).unwrap().permissions().mode() & 0o777;
            assert_eq!(fmode, 0o600);
            assert_eq!(fs::read(&file).unwrap(), b"vault-data");
        }
        assert!(!tmpfs.join(format!("inspect-{id}")).exists());
    }

    #[test]
    fn test_merge_known_hosts() {
        let local = "host-a key-a\n\nhost-b key-b\nhost-a key-a\n";
        let incoming = "host-c key-c\nhost-b key-b\nhost-d key-d\n";
        let merged = merge_known_hosts(local, incoming);
        let lines: Vec<&str> = merged.lines().collect();
        assert_eq!(lines, vec![
            "host-a key-a",
            "host-b key-b",
            "host-c key-c",
            "host-d key-d",
        ]);
    }

    #[test]
    fn test_restore_creates_bak_and_sets_perms() {
        let root = tempfile::tempdir().unwrap();
        let dest = root.path().join("cas");
        let vault = root.path().join("vault");
        let ssh = root.path().join("ssh");
        let (_config, id) = make_snapshot(root.path(), &dest, &vault, &ssh);

        // Локальный файл отличается от снапшота.
        fs::write(ssh.join("id_ed25519"), b"local-modified-key").unwrap();
        let filter = vec!["ssh".to_string()];

        restore(&dest, &_config, &id, Some(&filter), None, false).unwrap();

        let bak = ssh.join("id_ed25519.pre-restore.bak");
        assert!(bak.exists(), "должен создаться .pre-restore.bak");
        assert_eq!(fs::read(&bak).unwrap(), b"local-modified-key");
        assert_eq!(fs::read(ssh.join("id_ed25519")).unwrap(), b"private-key");

        let mode = fs::metadata(ssh.join("id_ed25519")).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
        let dir_mode = fs::metadata(&ssh).unwrap().permissions().mode() & 0o777;
        assert_eq!(dir_mode, 0o700);
    }

    #[test]
    fn test_restore_pauses_syncthing() {
        struct PauseRecorder {
            paused: Arc<AtomicBool>,
            calls: Arc<std::sync::Mutex<Vec<(String, bool)>>>,
        }
        impl SyncthingApi for PauseRecorder {
            fn folder_status(&self, _folder_id: &str) -> Result<FolderStatus> {
                Ok(FolderStatus { state: "idle".to_string(), need_bytes: 0 })
            }
            fn device_stats(&self) -> Result<BTreeMap<String, DeviceStat>> { Ok(BTreeMap::new()) }
            fn device_completion(&self, _f: &str, _d: &str) -> Result<f64> { Ok(100.0) }
            fn set_folder_paused(&self, folder_id: &str, paused: bool) -> Result<()> {
                self.calls.lock().unwrap().push((folder_id.to_string(), paused));
                if paused { self.paused.store(true, Ordering::SeqCst); }
                Ok(())
            }
            fn local_device_id(&self) -> Result<String> { Ok("LOCAL".to_string()) }
        }

        let root = tempfile::tempdir().unwrap();
        let dest = root.path().join("cas");
        let vault = root.path().join("vault");
        let ssh = root.path().join("ssh");
        let (config, id) = make_snapshot(root.path(), &dest, &vault, &ssh);

        let paused = Arc::new(AtomicBool::new(false));
        let calls = Arc::new(std::sync::Mutex::new(Vec::new()));
        let recorder = PauseRecorder { paused: paused.clone(), calls: calls.clone() };

        let filter = vec!["vault".to_string()];
        restore(&dest, &config, &id, Some(&filter), Some(&recorder), false).unwrap();

        assert!(paused.load(Ordering::SeqCst), "set_folder_paused(true) должен вызваться до записи vault");
        let calls = calls.lock().unwrap();
        assert!(calls.iter().any(|(id, p)| id == "vault-folder" && *p));
    }

    #[test]
    fn test_prune_gc_safety() {
        // Создаём 5 снапшотов с разными наборами файлов вручную (манифесты v1).
        let root = tempfile::tempdir().unwrap();
        let dest = root.path().join("cas");
        let objects = dest.join("objects");
        let snapshots = dest.join("snapshots");
        fs::create_dir_all(&objects).unwrap();
        fs::create_dir_all(&snapshots).unwrap();

        let hashes: Vec<String> = (0..5).map(|i| {
            let data = format!("object-{i}");
            let h = blake3_hex(data.as_bytes());
            fs::write(objects.join(&h), data.as_bytes()).unwrap();
            fs::set_permissions(objects.join(&h), fs::Permissions::from_mode(0o400)).unwrap();
            h
        }).collect();

        let names = [
            "2026-01-01T00-00-00Z.json",
            "2026-01-02T00-00-00Z.json",
            "2026-01-03T00-00-00Z.json",
            "2026-01-04T00-00-00Z.json",
            "2026-01-05T00-00-00Z.json",
        ];
        for (i, name) in names.iter().enumerate() {
            let mut files = BTreeMap::new();
            files.insert(
                "common.txt".to_string(),
                crate::cas::FileEntry {
                    blake3: hashes[0].clone(), size: 7, mode: 0o600, mtime_unix: 0,
                },
            );
            if i > 0 {
                files.insert(
                    format!("file-{i}.txt"),
                    crate::cas::FileEntry {
                        blake3: hashes[i].clone(), size: 8, mode: 0o600, mtime_unix: 0,
                    },
                );
            }
            let mut targets = BTreeMap::new();
            targets.insert("vault".to_string(), files);
            let manifest = crate::cas::SnapshotManifest {
                version: 1,
                timestamp_utc: name.trim_end_matches(".json").to_string(),
                hostname: "test".to_string(),
                targets,
                syncthing: None,
            };
            let text = serde_json::to_string_pretty(&manifest).unwrap();
            fs::write(snapshots.join(name), text).unwrap();
        }

        let report = prune(&dest, 3, 0, false).unwrap();
        assert_eq!(report.removed_snapshots.len(), 2);
        assert_eq!(fs::read_dir(&snapshots).unwrap().count(), 3);
        assert!(objects.join(&hashes[0]).exists(), "общий объект должен остаться");
        assert!(objects.join(&hashes[2]).exists(), "объект из последних 3 должен остаться");
        assert!(!objects.join(&hashes[1]).exists(), "объект удалённого снапшота должен быть стёрт");

        let store = CasStore::new(dest.clone());
        store.verify().unwrap();
    }
}
