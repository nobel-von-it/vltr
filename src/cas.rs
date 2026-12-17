use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::Write;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use chrono::{SecondsFormat, Utc};
use serde::{Deserialize, Serialize};
use walkdir::WalkDir;

use crate::config::{Config, TargetConfig, is_ignored};
use crate::fs_safe::{
    blake3_hex, fsync_dir, read_file_safe, verify_object_no_cache,
    write_object_verified,
};
use crate::syncthing::{
    SyncthingApi, SyncthingAuth, collect_snapshot_meta, find_sync_conflicts,
};

pub const MANIFEST_VERSION: u32 = 1;

/// Magic-байты заголовка KDBX (`03 D9 A2 9A 67 FB 4B B5`).
const KDBX_MAGIC: [u8; 8] = [0x03, 0xD9, 0xA2, 0x9A, 0x67, 0xFB, 0x4B, 0xB5];
/// Допустимое падение размера .kdbx относительно прошлого снапшота (20%).
const KDBX_MAX_SIZE_DROP_PERCENT: u64 = 20;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SnapshotManifest {
    pub version: u32,
    pub timestamp_utc: String,
    pub hostname: String,
    pub targets: BTreeMap<String, BTreeMap<String, FileEntry>>,
    #[serde(default)]
    pub syncthing: Option<serde_json::Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct FileEntry {
    pub blake3: String,
    pub size: u64,
    pub mode: u32,
    pub mtime_unix: i64,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct DiffReport {
    pub added: BTreeMap<String, Vec<String>>,
    pub modified: BTreeMap<String, Vec<String>>,
    pub deleted: BTreeMap<String, Vec<String>>,
}

impl DiffReport {
    pub fn is_empty(&self) -> bool {
        self.added.values().all(|v| v.is_empty())
            && self.modified.values().all(|v| v.is_empty())
            && self.deleted.values().all(|v| v.is_empty())
    }
}

/// Итог backup: создан ли новый снапшот или хранилище уже актуально.
#[derive(Debug, PartialEq, Eq)]
pub enum BackupOutcome {
    Created(PathBuf),
    UpToDate,
}

pub struct CasStore {
    dest: PathBuf,
}

impl CasStore {
    pub fn new(dest: PathBuf) -> Self {
        Self { dest }
    }

    fn objects_dir(&self) -> PathBuf {
        self.dest.join("objects")
    }

    fn snapshots_dir(&self) -> PathBuf {
        self.dest.join("snapshots")
    }

    /// Создать поддиректории CAS при необходимости.
    pub fn ensure_layout(&self) -> Result<()> {
        for dir in [self.objects_dir(), self.snapshots_dir()] {
            fs::create_dir_all(&dir)
                .with_context(|| format!("создание директории {}", dir.display()))?;
        }
        Ok(())
    }

    /// Найти последний снапшот сортировкой имён в `snapshots/` (без симлинка latest).
    pub fn latest_manifest(&self) -> Result<Option<SnapshotManifest>> {
        let dir = self.snapshots_dir();
        if !dir.exists() {
            return Ok(None);
        }
        let Some(name) = latest_snapshot_name(&dir)? else {
            return Ok(None);
        };
        let manifest = load_manifest(&dir.join(name))?;
        Ok(Some(manifest))
    }

    /// Backup с опциональной интеграцией Syncthing (конфликты + метаданные в манифест).
    pub fn backup_with_syncthing(
        &self,
        config: &Config,
        force: bool,
        syncthing_api: Option<&dyn SyncthingApi>,
        syncthing_auth: Option<&SyncthingAuth>,
    ) -> Result<BackupOutcome> {
        self.ensure_layout()?;
        let latest = self.latest_manifest()?;

        // Конфликты Syncthing жёстко блокируют backup (даже при чистых других таргетах).
        check_syncthing_conflicts(config, force)?;

        let mut targets: BTreeMap<String, BTreeMap<String, FileEntry>> = BTreeMap::new();
        for (name, target) in &config.targets {
            let entries = collect_target(name, target, &self.objects_dir())?;
            check_kdbx_guards(&entries, latest.as_ref(), name, force)?;
            targets.insert(name.clone(), entries);
        }

        if let Some(prev) = &latest
            && prev.targets == targets
        {
            return Ok(BackupOutcome::UpToDate);
        }

        let syncthing = build_syncthing_meta(config, syncthing_api, syncthing_auth);

        let manifest = SnapshotManifest {
            version: MANIFEST_VERSION,
            timestamp_utc: Utc::now().to_rfc3339_opts(SecondsFormat::Secs, true),
            hostname: hostname(),
            targets,
            syncthing,
        };
        let path = write_manifest(&self.snapshots_dir(), &manifest)?;
        Ok(BackupOutcome::Created(path))
    }

    /// Проверить все манифесты и все упомянутые ими объекты мимо Page Cache.
    pub fn verify(&self) -> Result<()> {
        let dir = self.snapshots_dir();
        if !dir.exists() {
            bail!("директория снапшотов {} отсутствует", dir.display());
        }
        let objects_dir = self.objects_dir();
        let mut checked_objects: Vec<String> = Vec::new();
        let mut manifest_count = 0usize;

        for entry in sorted_json_files(&dir)? {
            let manifest = load_manifest(&entry)?;
            manifest_count += 1;
            for entries in manifest.targets.values() {
                for (rel_path, file) in entries {
                    verify_object_no_cache(&objects_dir.join(&file.blake3), &file.blake3)
                        .with_context(|| {
                            format!("верификация {} из манифеста {}", rel_path, entry.display())
                        })?;
                    if !checked_objects.contains(&file.blake3) {
                        checked_objects.push(file.blake3.clone());
                    }
                }
            }
        }
        if manifest_count == 0 {
            bail!("в {} нет манифестов для проверки", dir.display());
        }
        println!(
            "Verified {manifest_count} manifest(s), {} unique object(s)",
            checked_objects.len()
        );
        Ok(())
    }
}

/// Сравнить текущее состояние таргетов с последним снапшотом.
pub fn diff_with_latest(config: &Config, latest: Option<&SnapshotManifest>) -> Result<DiffReport> {
    let mut report = DiffReport::default();
    let empty: BTreeMap<String, FileEntry> = BTreeMap::new();

    for (name, target) in &config.targets {
        let current = collect_target_metadata(name, target)?;
        let previous = latest
            .and_then(|m| m.targets.get(name))
            .unwrap_or(&empty);

        let mut added = Vec::new();
        let mut modified = Vec::new();
        let mut deleted = Vec::new();

        for (path, cur) in &current {
            match previous.get(path) {
                None => added.push(path.clone()),
                Some(prev) if prev.blake3 != cur.blake3 || prev.size != cur.size => {
                    modified.push(path.clone())
                }
                Some(_) => {}
            }
        }
        for path in previous.keys() {
            if !current.contains_key(path) {
                deleted.push(path.clone());
            }
        }

        if !added.is_empty() {
            report.added.insert(name.clone(), added);
        }
        if !modified.is_empty() {
            report.modified.insert(name.clone(), modified);
        }
        if !deleted.is_empty() {
            report.deleted.insert(name.clone(), deleted);
        }
    }
    Ok(report)
}

fn check_syncthing_conflicts(config: &Config, force: bool) -> Result<()> {
    let mut all_conflicts: Vec<PathBuf> = Vec::new();
    for target in config.targets.values() {
        if target.syncthing_folder_id.is_some() {
            let mut conflicts = find_sync_conflicts(&target.path)?;
            all_conflicts.append(&mut conflicts);
        }
    }
    if all_conflicts.is_empty() || force {
        if !all_conflicts.is_empty() {
            eprintln!(
                "warning: обнаружены sync-conflict файлы, но --force разрешает продолжить ({} шт.)",
                all_conflicts.len()
            );
        }
        return Ok(());
    }
    let mut msg = String::from("обнаружены Syncthing conflict-файлы, backup заблокирован:\n");
    for p in &all_conflicts {
        msg.push_str(&format!("  - {}\n", p.display()));
    }
    msg.push_str("разрешите конфликты или запустите с --force");
    bail!(msg)
}

fn build_syncthing_meta(
    config: &Config,
    syncthing_api: Option<&dyn SyncthingApi>,
    syncthing_auth: Option<&SyncthingAuth>,
) -> Option<serde_json::Value> {
    let (Some(api), Some(auth)) = (syncthing_api, syncthing_auth) else {
        return None;
    };
    // Берём первый таргет с syncthing_folder_id как основной для статуса папки.
    let folder_id = config
        .targets
        .values()
        .find_map(|t| t.syncthing_folder_id.as_deref());
    let meta = collect_snapshot_meta(api, auth, folder_id);
    match serde_json::to_value(&meta) {
        Ok(v) => Some(v),
        Err(err) => {
            eprintln!("warning: не удалось сериализовать метаданные Syncthing: {err}");
            None
        }
    }
}

/// Обойти таргет и записать новые объекты в CAS (для backup).
fn collect_target(
    name: &str,
    target: &TargetConfig,
    objects_dir: &Path,
) -> Result<BTreeMap<String, FileEntry>> {
    let mut entries = BTreeMap::new();
    let root = &target.path;
    if !root.exists() {
        bail!("таргет `{name}`: путь {} не существует", root.display());
    }

    for abs in walk_target_files(root, name, &target.ignore)? {
        let rel = abs
            .strip_prefix(root)
            .with_context(|| format!("относительный путь для {}", abs.display()))?;
        let entry_data = process_file(&abs, rel, name, objects_dir)?;
        entries.insert(rel_to_key(rel), entry_data);
    }
    Ok(entries)
}

/// Обойти таргет и собрать только метаданные (без записи в CAS) — для diff/status.
fn collect_target_metadata(
    name: &str,
    target: &TargetConfig,
) -> Result<BTreeMap<String, FileEntry>> {
    let mut entries = BTreeMap::new();
    let root = &target.path;
    if !root.exists() {
        // Для status/diff отсутствующий таргет считаем пустым.
        return Ok(entries);
    }
    for abs in walk_target_files(root, name, &target.ignore)? {
        let rel = abs
            .strip_prefix(root)
            .with_context(|| format!("относительный путь для {}", abs.display()))?;
        let (data, meta) = read_file_safe(&abs)?;
        check_kdbx_magic(&abs, &data)?;
        entries.insert(
            rel_to_key(rel),
            FileEntry {
                blake3: blake3_hex(&data),
                size: meta.size,
                mode: meta.mode,
                mtime_unix: meta.mtime_unix,
            },
        );
    }
    Ok(entries)
}

fn walk_target_files(root: &Path, name: &str, ignore: &[String]) -> Result<Vec<PathBuf>> {
    let mut out = Vec::new();
    let walker = WalkDir::new(root)
        .follow_links(false)
        .into_iter()
        .filter_entry(|e| !e.file_type().is_symlink());

    for entry in walker {
        let entry = entry.with_context(|| format!("обход таргета `{name}`"))?;
        // Спецфайлы (сокеты, FIFO, симлинки) строго пропускаем.
        if !entry.file_type().is_file() {
            continue;
        }
        let abs = entry.path().to_path_buf();
        let rel = abs
            .strip_prefix(root)
            .with_context(|| format!("относительный путь для {}", abs.display()))?;
        if is_ignored(rel, ignore) {
            continue;
        }
        out.push(abs);
    }
    Ok(out)
}

fn process_file(
    abs: &Path,
    rel: &Path,
    target_name: &str,
    objects_dir: &Path,
) -> Result<FileEntry> {
    let (data, meta) = read_file_safe(abs)?;

    check_kdbx_magic(abs, &data)?;
    if meta.size == 0 {
        eprintln!(
            "warning: таргет `{target_name}`: файл {} пустой (0 байт)",
            rel.display()
        );
    }

    let hash = blake3_hex(&data);
    write_object_verified(objects_dir, &hash, &data)?;
    Ok(FileEntry {
        blake3: hash,
        size: meta.size,
        mode: meta.mode,
        mtime_unix: meta.mtime_unix,
    })
}

/// Проверка magic-байт для `.kdbx` (только для непустых файлов).
fn check_kdbx_magic(path: &Path, data: &[u8]) -> Result<()> {
    if !is_kdbx(path) || data.is_empty() {
        return Ok(());
    }
    if data.len() < KDBX_MAGIC.len() || data[..KDBX_MAGIC.len()] != KDBX_MAGIC {
        bail!(
            "файл {} имеет некорректный заголовок KDBX (ожидались magic-байты)",
            path.display()
        );
    }
    Ok(())
}

/// Защита от резкого падения размера `.kdbx` относительно прошлого снапшота.
fn check_kdbx_guards(
    entries: &BTreeMap<String, FileEntry>,
    latest: Option<&SnapshotManifest>,
    target_name: &str,
    force: bool,
) -> Result<()> {
    let Some(prev) = latest else {
        return Ok(());
    };
    let Some(prev_target) = prev.targets.get(target_name) else {
        return Ok(());
    };

    for (rel_key, entry) in entries {
        if !is_kdbx(Path::new(rel_key)) {
            continue;
        }
        let Some(prev_entry) = prev_target.get(rel_key) else {
            continue;
        };
        if prev_entry.size == 0 {
            continue;
        }
        let drop_amount = prev_entry.size.saturating_sub(entry.size);
        let drop_percent = drop_amount * 100 / prev_entry.size;
        if drop_percent > KDBX_MAX_SIZE_DROP_PERCENT && !force {
            bail!(
                "размер .kdbx `{}` упал на {drop_percent}% ({} -> {}) — блокирую backup; \
                 используйте --force, если это намеренно",
                rel_key,
                prev_entry.size,
                entry.size
            );
        }
    }
    Ok(())
}

fn is_kdbx(path: &Path) -> bool {
    path.extension()
        .is_some_and(|ext| ext.eq_ignore_ascii_case("kdbx"))
}

fn rel_to_key(rel: &Path) -> String {
    rel.components()
        .map(|c| c.as_os_str().to_string_lossy().into_owned())
        .collect::<Vec<_>>()
        .join("/")
}

fn hostname() -> String {
    fs::read_to_string("/etc/hostname")
        .map(|s| s.trim().to_string())
        .ok()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| std::env::var("HOSTNAME").unwrap_or_else(|_| "unknown".to_string()))
}

/// Имена файлов `*.json` в директории, отсортированные по возрастанию.
fn sorted_json_files(dir: &Path) -> Result<Vec<PathBuf>> {
    let mut names: Vec<PathBuf> = Vec::new();
    for entry in fs::read_dir(dir).with_context(|| format!("чтение {}", dir.display()))? {
        let entry = entry.with_context(|| format!("чтение {}", dir.display()))?;
        let path = entry.path();
        if path.is_file() && path.extension().is_some_and(|e| e == "json") {
            names.push(path);
        }
    }
    names.sort();
    Ok(names)
}

fn latest_snapshot_name(dir: &Path) -> Result<Option<std::ffi::OsString>> {
    let mut names: Vec<std::ffi::OsString> = Vec::new();
    for entry in fs::read_dir(dir).with_context(|| format!("чтение {}", dir.display()))? {
        let entry = entry.with_context(|| format!("чтение {}", dir.display()))?;
        let path = entry.path();
        if path.is_file() && path.extension().is_some_and(|e| e == "json") {
            names.push(entry.file_name());
        }
    }
    names.sort();
    Ok(names.pop())
}

pub fn load_manifest(path: &Path) -> Result<SnapshotManifest> {
    let text = fs::read_to_string(path).with_context(|| format!("чтение {}", path.display()))?;
    serde_json::from_str(&text).with_context(|| format!("разбор манифеста {}", path.display()))
}

/// Атомарно записать манифест в `snapshots/<ts>.json` через tmp + sync_all + rename + fsync_dir.
fn write_manifest(snapshots_dir: &Path, manifest: &SnapshotManifest) -> Result<PathBuf> {
    let json = serde_json::to_string_pretty(manifest).context("сериализация манифеста")?;
    let filename = format!("{}.json", Utc::now().format("%Y-%m-%dT%H-%M-%SZ"));
    let final_path = snapshots_dir.join(&filename);
    let tmp_path = snapshots_dir.join(format!("{filename}.tmp.{}", std::process::id()));

    let mut tmp =
        fs::File::create(&tmp_path).with_context(|| format!("создание {}", tmp_path.display()))?;
    tmp.write_all(json.as_bytes())
        .with_context(|| format!("запись {}", tmp_path.display()))?;
    tmp.sync_all()
        .with_context(|| format!("sync_all {}", tmp_path.display()))?;
    drop(tmp);

    fs::rename(&tmp_path, &final_path)
        .with_context(|| format!("rename {} -> {}", tmp_path.display(), final_path.display()))?;
    fsync_dir(snapshots_dir)?;
    Ok(final_path)
}

/// Для status: собрать живые конфликты по таргетам, связанным с Syncthing.
pub fn find_conflicts_for_config(config: &Config) -> Result<Vec<PathBuf>> {
    let mut all = Vec::new();
    let mut seen: BTreeSet<PathBuf> = BTreeSet::new();
    for target in config.targets.values() {
        if target.syncthing_folder_id.is_none() {
            continue;
        }
        for p in find_sync_conflicts(&target.path)? {
            if seen.insert(p.clone()) {
                all.push(p);
            }
        }
    }
    Ok(all)
}

/// Результат prune.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PruneReport {
    pub removed_snapshots: Vec<String>,
    pub removed_objects: Vec<String>,
    pub kept_snapshots: usize,
}

/// Удалить старые снапшоты и собрать мусорные объекты.
pub fn prune(dest: &Path, keep_last: usize, keep_monthly: usize, dry_run: bool) -> Result<PruneReport> {
    let snapshots_dir = dest.join("snapshots");
    let objects_dir = dest.join("objects");
    if !snapshots_dir.exists() {
        bail!("директория снапшотов {} отсутствует", snapshots_dir.display());
    }

    let names = snapshot_file_names(&snapshots_dir)?; // sorted asc
    if names.is_empty() {
        return Ok(PruneReport { removed_snapshots: vec![], removed_objects: vec![], kept_snapshots: 0 });
    }

    // Защитный инвариант: минимум 3 последних снапшота никогда не удаляются.
    let min_keep = 3usize;
    let effective_keep_last = keep_last.max(min_keep);

    let keep = select_snapshots_to_keep(
        &names,
        effective_keep_last,
        keep_monthly,
        min_keep,
        &snapshots_dir,
    )?;
    let mut removed_snapshots = Vec::new();
    for name in &names {
        if keep.contains(name) {
            continue;
        }
        removed_snapshots.push(name.clone());
        if !dry_run {
            let path = snapshots_dir.join(name);
            fs::remove_file(&path).with_context(|| format!("удаление снапшота {}", path.display()))?;
        }
    }

    // Mark-and-sweep GC: читаем все оставшиеся манифесты. Если хоть один не парсится — прерываем.
    let remaining = if dry_run {
        names.iter().filter(|n| keep.contains(*n)).cloned().collect::<Vec<_>>()
    } else {
        snapshot_file_names(&snapshots_dir)?
    };
    let mut live: BTreeSet<String> = BTreeSet::new();
    for name in &remaining {
        let manifest = load_manifest(&snapshots_dir.join(name))
            .with_context(|| format!("GC прерван: не удалось прочитать манифест {name}"))?;
        for entries in manifest.targets.values() {
            for entry in entries.values() {
                live.insert(entry.blake3.clone());
            }
        }
    }

    let mut removed_objects = Vec::new();
    if objects_dir.exists() {
        for entry in fs::read_dir(&objects_dir).with_context(|| format!("чтение {}", objects_dir.display()))? {
            let entry = entry.with_context(|| format!("чтение {}", objects_dir.display()))?;
            let path = entry.path();
            if !path.is_file() {
                continue;
            }
            let Some(fname) = path.file_name().and_then(|n| n.to_str()) else { continue; };
            // Не трогаем временные файлы.
            if fname.contains(".tmp.") {
                continue;
            }
            if !live.contains(fname) {
                removed_objects.push(fname.to_string());
                if !dry_run {
                    // Объекты могут быть read-only (0400) — снимаем режим перед удалением.
                    let _ = fs::set_permissions(&path, fs::Permissions::from_mode(0o600));
                    fs::remove_file(&path).with_context(|| format!("удаление объекта {}", path.display()))?;
                }
            }
        }
    }
    removed_objects.sort();

    Ok(PruneReport {
        kept_snapshots: keep.len(),
        removed_snapshots,
        removed_objects,
    })
}

fn snapshot_file_names(dir: &Path) -> Result<Vec<String>> {
    let mut names = Vec::new();
    for entry in fs::read_dir(dir).with_context(|| format!("чтение {}", dir.display()))? {
        let entry = entry.with_context(|| format!("чтение {}", dir.display()))?;
        let path = entry.path();
        if path.is_file()
            && path.extension().is_some_and(|e| e == "json")
            && let Some(name) = path.file_name().and_then(|n| n.to_str())
        {
            names.push(name.to_string());
        }
    }
    names.sort();
    Ok(names)
}

fn snapshot_file_names_desc(dir: &Path) -> Result<Vec<String>> {
    let mut names = snapshot_file_names(dir)?;
    names.reverse(); // reverse lexicographical => newest first for ISO-like names
    Ok(names)
}

/// Разрешить пользовательский запрос снапшота в конкретный snapshot id (без .json).
/// Поддерживает: "latest", 1-based индекс ("1" = самый свежий), точное имя, уникальный префикс.
pub fn resolve_snapshot_id(dest: &Path, query: &str) -> Result<String> {
    let snapshots_dir = dest.join("snapshots");
    let names_desc = snapshot_file_names_desc(&snapshots_dir)?;
    if names_desc.is_empty() {
        bail!("снапшоты не найдены в {}", snapshots_dir.display());
    }

    let query = query.trim();
    if query.eq_ignore_ascii_case("latest") {
        return Ok(strip_json_suffix(&names_desc[0]).to_string());
    }

    if let Ok(index) = query.parse::<usize>() {
        if index == 0 {
            bail!("индекс снапшота должен быть >= 1 (1 = самый свежий)");
        }
        let Some(name) = names_desc.get(index - 1) else {
            bail!(
                "снапшот с индексом {index} не найден (доступно: 1..={})",
                names_desc.len()
            );
        };
        return Ok(strip_json_suffix(name).to_string());
    }

    let normalized = strip_json_suffix(query);
    // Точное совпадение.
    if let Some(name) = names_desc.iter().find(|n| strip_json_suffix(n) == normalized) {
        return Ok(strip_json_suffix(name).to_string());
    }

    // Уникальный префикс.
    let matches: Vec<String> = names_desc
        .iter()
        .filter(|n| strip_json_suffix(n).starts_with(normalized))
        .map(|n| strip_json_suffix(n).to_string())
        .collect();
    match matches.len() {
        0 => bail!("снапшот по запросу '{query}' не найден"),
        1 => Ok(matches[0].clone()),
        _ => bail!(
            "префикс '{query}' неоднозначен, совпадения: {}",
            matches.join(", ")
        ),
    }
}

fn strip_json_suffix(name: &str) -> &str {
    name.strip_suffix(".json").unwrap_or(name)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotSummary {
    pub id: String,
    pub hostname: String,
    pub total_files: usize,
    pub vault_files: usize,
    pub ssh_files: usize,
    pub gnupg_files: usize,
    pub syncthing_status: String,
    pub syncthing_state: Option<String>,
}

/// Список снапшотов от новых к старым (для команды `list`).
pub fn list_snapshots(dest: &Path, limit: Option<usize>) -> Result<Vec<SnapshotSummary>> {
    let snapshots_dir = dest.join("snapshots");
    if !snapshots_dir.exists() {
        return Ok(Vec::new());
    }
    let names_desc = snapshot_file_names_desc(&snapshots_dir)?;
    let take = limit.unwrap_or(names_desc.len());
    let mut out = Vec::new();
    for name in names_desc.into_iter().take(take) {
        let manifest = load_manifest(&snapshots_dir.join(&name))
            .with_context(|| format!("чтение манифеста {}", name))?;
        let vault_files = manifest.targets.get("vault").map(|m| m.len()).unwrap_or(0);
        let ssh_files = manifest.targets.get("ssh").map(|m| m.len()).unwrap_or(0);
        let gnupg_files = manifest.targets.get("gnupg").map(|m| m.len()).unwrap_or(0);
        let total_files: usize = manifest.targets.values().map(|m| m.len()).sum();
        let (syncthing_status, syncthing_state) = match &manifest.syncthing {
            Some(v) => {
                let status = v.get("status").and_then(|s| s.as_str()).unwrap_or("unknown").to_string();
                let state = v.get("folder_state").and_then(|s| s.as_str()).map(|s| s.to_string());
                (status, state)
            }
            None => ("n/a".to_string(), None),
        };
        out.push(SnapshotSummary {
            id: strip_json_suffix(&name).to_string(),
            hostname: manifest.hostname,
            total_files,
            vault_files,
            ssh_files,
            gnupg_files,
            syncthing_status,
            syncthing_state,
        });
    }
    Ok(out)
}

fn select_snapshots_to_keep(
    names_asc: &[String],
    keep_last: usize,
    keep_monthly: usize,
    min_keep: usize,
    snapshots_dir: &Path,
) -> Result<BTreeSet<String>> {
    let mut keep: BTreeSet<String> = BTreeSet::new();
    let total = names_asc.len();
    let last_n = keep_last.min(total);
    for name in names_asc.iter().skip(total.saturating_sub(last_n)) {
        keep.insert(name.clone());
    }

    // Месячная ротация добавляет snapshots только для месяцев, которые иначе
    // были бы полностью потеряны. Если в месяце уже есть last-снапшот, дополнительный
    // не нужен: --keep-last 3 обязан оставить ровно 3 (при >3 всего).
    if keep_monthly > 0 {
        let mut months_with_kept: BTreeSet<String> = BTreeSet::new();
        for name in &keep {
            months_with_kept.insert(snapshot_month(snapshots_dir, name)?);
        }
        let mut months_added: BTreeSet<String> = BTreeSet::new();
        for name in names_asc.iter().rev() {
            let month = snapshot_month(snapshots_dir, name)?;
            if months_with_kept.contains(&month) || months_added.contains(&month) {
                continue;
            }
            months_added.insert(month.clone());
            months_with_kept.insert(month.clone());
            if let Some(first) = names_asc.iter().find(|n| {
                snapshot_month(snapshots_dir, n).is_ok_and(|m| m == month)
            }) {
                keep.insert(first.clone());
            }
            if months_added.len() >= keep_monthly {
                break;
            }
        }
    }

    // Инвариант: минимум min_keep последних.
    let min_keep = min_keep.min(total);
    for name in names_asc.iter().skip(total.saturating_sub(min_keep)) {
        keep.insert(name.clone());
    }
    Ok(keep)
}

/// Месяц берём из поля timestamp_utc манифеста, а не из имени файла.
fn snapshot_month(snapshots_dir: &Path, name: &str) -> Result<String> {
    let manifest = load_manifest(&snapshots_dir.join(name))
        .with_context(|| format!("частота: не удалось прочитать манифест {name}"))?;
    Ok(manifest.timestamp_utc.get(0..7).unwrap_or("unknown").to_string())
}



#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    use crate::syncthing::{DeviceStat, FolderStatus, SyncthingApi, SyncthingAuth};
    use std::os::unix::fs::PermissionsExt;

    struct FailingApi;

    impl SyncthingApi for FailingApi {
        fn folder_status(&self, _folder_id: &str) -> Result<FolderStatus> {
            bail!("network down")
        }
        fn device_stats(&self) -> Result<BTreeMap<String, DeviceStat>> {
            bail!("network down")
        }
        fn device_completion(&self, _folder_id: &str, _device_id: &str) -> Result<f64> {
            bail!("network down")
        }
        fn set_folder_paused(&self, _folder_id: &str, _paused: bool) -> Result<()> {
            bail!("network down")
        }
        fn local_device_id(&self) -> Result<String> {
            bail!("network down")
        }
    }

    fn write_config(dir: &Path, dest: &Path, targets: &[(&str, &Path)]) -> PathBuf {
        let mut toml = format!("dest = \"{}\"\n\n", dest.display());
        for (name, path) in targets {
            toml.push_str(&format!(
                "[targets.{name}]\npath = \"{}\"\n\n",
                path.display()
            ));
        }
        let cfg_path = dir.join("config.toml");
        fs::write(&cfg_path, toml).unwrap();
        cfg_path
    }

    fn write_config_with_folder_id(
        dir: &Path,
        dest: &Path,
        targets: &[(&str, &Path, Option<&str>)],
    ) -> PathBuf {
        let mut toml = format!("dest = \"{}\"\n\n", dest.display());
        for (name, path, folder_id) in targets {
            toml.push_str(&format!("[targets.{name}]\npath = \"{}\"\n", path.display()));
            if let Some(id) = folder_id {
                toml.push_str(&format!("syncthing_folder_id = \"{}\"\n", id));
            }
            toml.push('\n');
        }
        let cfg_path = dir.join("config.toml");
        fs::write(&cfg_path, toml).unwrap();
        cfg_path
    }

    fn add_kdbx(dir: &Path, name: &str, body: &[u8]) -> PathBuf {
        let path = dir.join(name);
        let mut data = KDBX_MAGIC.to_vec();
        data.extend_from_slice(body);
        fs::write(&path, data).unwrap();
        path
    }

    #[test]
    fn test_resolve_snapshot_id() {
        let root = tempfile::tempdir().unwrap();
        let dest = root.path().join("dest");
        let snaps = dest.join("snapshots");
        fs::create_dir_all(&snaps).unwrap();
        // newest to oldest by name: b, a
        for name in ["2026-12-10T10-00-00Z.json", "2026-12-17T14-57-53Z.json"] {
            let manifest = serde_json::json!({
                "version": 1,
                "timestamp_utc": name.trim_end_matches(".json"),
                "hostname": "host",
                "targets": {"vault": {}, "ssh": {}, "gnupg": {}}
            });
            fs::write(snaps.join(name), serde_json::to_string(&manifest).unwrap()).unwrap();
        }

        assert_eq!(resolve_snapshot_id(&dest, "latest").unwrap(), "2026-12-17T14-57-53Z");
        assert_eq!(resolve_snapshot_id(&dest, "1").unwrap(), "2026-12-17T14-57-53Z");
        assert_eq!(resolve_snapshot_id(&dest, "2").unwrap(), "2026-12-10T10-00-00Z");
        assert_eq!(resolve_snapshot_id(&dest, "2026-12-10").unwrap(), "2026-12-10T10-00-00Z");
        assert_eq!(resolve_snapshot_id(&dest, "2026-12-17T14-57-53Z").unwrap(), "2026-12-17T14-57-53Z");

        let ambiguous = resolve_snapshot_id(&dest, "2026-12");
        assert!(ambiguous.is_err());
        let msg = ambiguous.unwrap_err().to_string();
        assert!(msg.contains("неоднозначен"));

        let missing = resolve_snapshot_id(&dest, "3");
        assert!(missing.is_err());
        let msg = missing.unwrap_err().to_string();
        assert!(msg.contains("не найден"));
    }

    #[test]
    fn test_list_snapshots_order() {
        let root = tempfile::tempdir().unwrap();
        let dest = root.path().join("dest");
        let snaps = dest.join("snapshots");
        fs::create_dir_all(&snaps).unwrap();

        let older = serde_json::json!({
            "version": 1,
            "timestamp_utc": "2026-12-10T10-00-00Z",
            "hostname": "old-host",
            "targets": {
                "vault": {"a.kdbx": {"blake3":"h1","size":1,"mode":384,"mtime_unix":0}},
                "ssh": {},
                "gnupg": {}
            },
            "syncthing": {"status":"unreachable"}
        });
        let newer = serde_json::json!({
            "version": 1,
            "timestamp_utc": "2026-12-17T14-57-53Z",
            "hostname": "new-host",
            "targets": {
                "vault": {"a.kdbx": {"blake3":"h1","size":1,"mode":384,"mtime_unix":0}, "b.txt": {"blake3":"h2","size":1,"mode":420,"mtime_unix":0}},
                "ssh": {"id": {"blake3":"h3","size":1,"mode":384,"mtime_unix":0}},
                "gnupg": {}
            },
            "syncthing": {"status":"ok","folder_state":"idle"}
        });
        fs::write(snaps.join("2026-12-10T10-00-00Z.json"), serde_json::to_string(&older).unwrap()).unwrap();
        fs::write(snaps.join("2026-12-17T14-57-53Z.json"), serde_json::to_string(&newer).unwrap()).unwrap();

        let list = list_snapshots(&dest, None).unwrap();
        assert_eq!(list.len(), 2);
        assert_eq!(list[0].id, "2026-12-17T14-57-53Z");
        assert_eq!(list[1].id, "2026-12-10T10-00-00Z");

        let first = resolve_snapshot_id(&dest, "1").unwrap();
        assert_eq!(first, list[0].id);

        assert_eq!(list[0].vault_files, 2);
        assert_eq!(list[0].ssh_files, 1);
        assert_eq!(list[0].gnupg_files, 0);
        assert_eq!(list[0].syncthing_status, "ok");
        assert_eq!(list[0].syncthing_state.as_deref(), Some("idle"));
    }

    #[test]
    fn test_backup_and_dedup() {
        let root = tempfile::tempdir().unwrap();
        let vault = root.path().join("vault");
        fs::create_dir_all(&vault).unwrap();
        add_kdbx(&vault, "passwords.kdbx", b"secret-body");
        fs::write(vault.join("notes.txt"), b"hello").unwrap();

        let dest = root.path().join("cas");
        let cfg_path = write_config(root.path(), &dest, &[("vault", &vault)]);
        let config = Config::load(&cfg_path).unwrap();
        let store = CasStore::new(dest.clone());

        let outcome = store.backup_with_syncthing(&config, false, None, None).unwrap();
        assert!(matches!(outcome, BackupOutcome::Created(_)));

        let snapshots = fs::read_dir(dest.join("snapshots")).unwrap().count();
        assert_eq!(snapshots, 1);

        for entry in fs::read_dir(dest.join("objects")).unwrap() {
            let entry = entry.unwrap();
            let mode = fs::metadata(entry.path()).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o400, "объект должен быть 0400");
        }

        let manifest = store.latest_manifest().unwrap().unwrap();
        let files = manifest.targets.get("vault").unwrap();
        assert!(files.contains_key("passwords.kdbx"));
        assert!(files.contains_key("notes.txt"));

        let outcome2 = store.backup_with_syncthing(&config, false, None, None).unwrap();
        assert_eq!(outcome2, BackupOutcome::UpToDate);
        let snapshots_after = fs::read_dir(dest.join("snapshots")).unwrap().count();
        assert_eq!(snapshots_after, 1);
    }

    #[test]
    fn test_skip_special_files_and_ignore() {
        let root = tempfile::tempdir().unwrap();
        let gnupg = root.path().join("gnupg");
        fs::create_dir_all(&gnupg).unwrap();
        fs::write(gnupg.join("pubring.kbx"), b"keyring").unwrap();
        fs::write(gnupg.join("S.gpg-agent"), b"agent").unwrap();
        fs::write(gnupg.join("foo.lock"), b"lock").unwrap();
        fs::write(gnupg.join("random_seed"), b"seed").unwrap();
        fs::write(gnupg.join("backup~"), b"tilde").unwrap();

        let real = gnupg.join("real.txt");
        fs::write(&real, b"real").unwrap();
        std::os::unix::fs::symlink(&real, gnupg.join("link.txt")).unwrap();

        let dest = root.path().join("cas");
        let cfg_path = write_config(root.path(), &dest, &[("gnupg", &gnupg)]);
        let config = Config::load(&cfg_path).unwrap();
        let store = CasStore::new(dest.clone());
        store.backup_with_syncthing(&config, false, None, None).unwrap();

        let manifest = store.latest_manifest().unwrap().unwrap();
        let files = manifest.targets.get("gnupg").unwrap();
        assert!(files.contains_key("pubring.kbx"));
        assert!(files.contains_key("real.txt"));
        for ignored in [
            "S.gpg-agent",
            "foo.lock",
            "random_seed",
            "backup~",
            "link.txt",
        ] {
            assert!(
                !files.contains_key(ignored),
                "{ignored} не должен попасть в манифест"
            );
        }
    }

    #[test]
    fn test_vault_default_ignore_dirs() {
        let root = tempfile::tempdir().unwrap();
        let vault = root.path().join("vault");
        fs::create_dir_all(vault.join(".stfolder")).unwrap();
        fs::write(vault.join(".stfolder/state"), b"x").unwrap();
        fs::write(vault.join(".last_backup"), b"ts").unwrap();
        fs::write(vault.join("scratch.tmp"), b"t").unwrap();
        fs::write(vault.join("keep.txt"), b"k").unwrap();

        let dest = root.path().join("cas");
        let cfg_path = write_config(root.path(), &dest, &[("vault", &vault)]);
        let config = Config::load(&cfg_path).unwrap();
        let store = CasStore::new(dest.clone());
        store.backup_with_syncthing(&config, false, None, None).unwrap();

        let manifest = store.latest_manifest().unwrap().unwrap();
        let files = manifest.targets.get("vault").unwrap();
        assert!(files.contains_key("keep.txt"));
        assert!(!files.contains_key(".stfolder/state"));
        assert!(!files.contains_key(".last_backup"));
        assert!(!files.contains_key("scratch.tmp"));
    }

    #[test]
    fn test_kdbx_magic_validation() {
        let root = tempfile::tempdir().unwrap();
        let vault = root.path().join("vault");
        fs::create_dir_all(&vault).unwrap();
        fs::write(vault.join("bad.kdbx"), b"not a real kdbx header").unwrap();

        let dest = root.path().join("cas");
        let cfg_path = write_config(root.path(), &dest, &[("vault", &vault)]);
        let config = Config::load(&cfg_path).unwrap();
        let store = CasStore::new(dest.clone());

        assert!(
            store.backup_with_syncthing(&config, false, None, None).is_err(),
            "битый kdbx должен блокировать backup"
        );

        add_kdbx(&vault, "bad.kdbx", b"body");
        assert!(store.backup_with_syncthing(&config, false, None, None).is_ok());
    }

    #[test]
    fn test_kdbx_size_drop_guard() {
        let root = tempfile::tempdir().unwrap();
        let vault = root.path().join("vault");
        fs::create_dir_all(&vault).unwrap();
        let body = vec![b'A'; 1000];
        add_kdbx(&vault, "passwords.kdbx", &body);

        let dest = root.path().join("cas");
        let cfg_path = write_config(root.path(), &dest, &[("vault", &vault)]);
        let config = Config::load(&cfg_path).unwrap();
        let store = CasStore::new(dest.clone());

        store.backup_with_syncthing(&config, false, None, None).unwrap();

        let small = vec![b'B'; 500];
        add_kdbx(&vault, "passwords.kdbx", &small);

        assert!(
            store.backup_with_syncthing(&config, false, None, None).is_err(),
            "падение >20% должно блокировать"
        );
        assert!(
            store.backup_with_syncthing(&config, true, None, None).is_ok(),
            "--force должен разрешить"
        );
    }

    #[test]
    fn test_verify_detects_bitrot() {
        let root = tempfile::tempdir().unwrap();
        let vault = root.path().join("vault");
        fs::create_dir_all(&vault).unwrap();
        fs::write(vault.join("data.bin"), b"payload").unwrap();

        let dest = root.path().join("cas");
        let cfg_path = write_config(root.path(), &dest, &[("vault", &vault)]);
        let config = Config::load(&cfg_path).unwrap();
        let store = CasStore::new(dest.clone());
        store.backup_with_syncthing(&config, false, None, None).unwrap();

        store.verify().unwrap();

        let object_path = fs::read_dir(dest.join("objects"))
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        fs::set_permissions(&object_path, fs::Permissions::from_mode(0o600)).unwrap();
        let mut bytes = fs::read(&object_path).unwrap();
        bytes[0] ^= 0xFF;
        fs::write(&object_path, &bytes).unwrap();

        assert!(store.verify().is_err(), "verify должен обнаружить bitrot");
    }

    #[test]
    fn test_conflict_blocks_backup() {
        let root = tempfile::tempdir().unwrap();
        let vault = root.path().join("vault");
        fs::create_dir_all(&vault).unwrap();
        add_kdbx(&vault, "passwords.kdbx", b"secret-body");
        // Конфликтный файл с валидным KDBX-заголовком (имя из требования спринта).
        add_kdbx(&vault, "system_data.sync-conflict-20261217.kdbx", b"conflict");

        let dest = root.path().join("cas");
        let cfg_path =
            write_config_with_folder_id(root.path(), &dest, &[("vault", &vault, Some("fld1"))]);
        let config = Config::load(&cfg_path).unwrap();
        let store = CasStore::new(dest.clone());

        let err = store
            .backup_with_syncthing(&config, false, None, None)
            .unwrap_err();
        let msg = format!("{err:#}");
        assert!(msg.contains("sync-conflict"), "ошибка должна упоминать конфликт: {msg}");
        // Ничего не должно быть записано на флешку.
        assert!(
            !dest.join("snapshots").exists()
                || fs::read_dir(dest.join("snapshots")).unwrap().count() == 0
        );

        let outcome = store
            .backup_with_syncthing(&config, true, None, None)
            .unwrap();
        assert!(matches!(outcome, BackupOutcome::Created(_)));
    }

    #[test]
    fn test_syncthing_unreachable_graceful() {
        let root = tempfile::tempdir().unwrap();
        let vault = root.path().join("vault");
        fs::create_dir_all(&vault).unwrap();
        fs::write(vault.join("notes.txt"), b"hello").unwrap();

        let dest = root.path().join("cas");
        let cfg_path =
            write_config_with_folder_id(root.path(), &dest, &[("vault", &vault, Some("fld1"))]);
        let config = Config::load(&cfg_path).unwrap();
        let store = CasStore::new(dest.clone());

        let auth = SyncthingAuth {
            address: "127.0.0.1:8384".to_string(),
            tls: false,
            api_key: "k".to_string(),
            devices: BTreeMap::from([("DEV1".to_string(), "phone".to_string())]),
        };
        let api = FailingApi;

        let outcome = store
            .backup_with_syncthing(&config, false, Some(&api), Some(&auth))
            .unwrap();
        assert!(matches!(outcome, BackupOutcome::Created(_)));

        let manifest = store.latest_manifest().unwrap().unwrap();
        let st = manifest.syncthing.expect("syncthing meta present");
        assert_eq!(
            st.get("status").and_then(|v| v.as_str()),
            Some("unreachable")
        );
    }

    #[test]
    fn test_status_diff() {
        let root = tempfile::tempdir().unwrap();
        let vault = root.path().join("vault");
        fs::create_dir_all(&vault).unwrap();
        fs::write(vault.join("a.txt"), b"a").unwrap();
        fs::write(vault.join("b.txt"), b"b").unwrap();

        let dest = root.path().join("cas");
        let cfg_path = write_config(root.path(), &dest, &[("vault", &vault)]);
        let config = Config::load(&cfg_path).unwrap();
        let store = CasStore::new(dest.clone());
        store
            .backup_with_syncthing(&config, false, None, None)
            .unwrap();

        fs::remove_file(vault.join("b.txt")).unwrap();
        fs::write(vault.join("a.txt"), b"changed").unwrap();
        fs::write(vault.join("c.txt"), b"new").unwrap();

        let latest = store.latest_manifest().unwrap();
        let diff = diff_with_latest(&config, latest.as_ref()).unwrap();

        let added = diff.added.get("vault").cloned().unwrap_or_default();
        let modified = diff.modified.get("vault").cloned().unwrap_or_default();
        let deleted = diff.deleted.get("vault").cloned().unwrap_or_default();
        assert!(added.contains(&"c.txt".to_string()));
        assert!(modified.contains(&"a.txt".to_string()));
        assert!(deleted.contains(&"b.txt".to_string()));
    }
}
