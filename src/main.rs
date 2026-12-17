mod cas;
mod cli;
mod config;
mod fs_safe;
mod lock;
mod merge;
mod notify;
mod syncthing;

use std::path::PathBuf;

use anyhow::{Context, Result, bail};
use clap::Parser;

use crate::cas::{
    BackupOutcome, CasStore, diff_with_latest, find_conflicts_for_config, list_snapshots, prune,
    resolve_snapshot_id,
};
use crate::cli::{Cli, Command, TargetKind};
use crate::config::Config;
use crate::lock::AppLock;
use crate::syncthing::{
    HttpSyncthingClient, SyncthingAuth, collect_snapshot_meta, load_syncthing_config,
};

fn main() {
    if let Err(err) = run() {
        eprintln!("error: {err:#}");
        std::process::exit(1);
    }
}

fn run() -> Result<()> {
    let cli = Cli::parse();
    match cli.command {
        Command::Backup { force, config } => run_backup(force, config)?,
        Command::Verify { config } => run_verify(config)?,
        Command::Status { config } => run_status(config)?,
        Command::List { limit, config } => run_list(limit, config)?,
        Command::Inspect {
            snapshot_id,
            config,
        } => run_inspect(snapshot_id.as_deref(), config)?,
        Command::Restore {
            snapshot_id,
            target,
            force,
            config,
        } => run_restore(&snapshot_id, &target, force, config)?,
        Command::Prune {
            keep_last,
            keep_monthly,
            dry_run,
            config,
        } => run_prune(keep_last, keep_monthly, dry_run, config)?,
        Command::Auto {
            force,
            no_unmount,
            config,
        } => run_auto(force, no_unmount, config)?,
    }
    Ok(())
}

fn run_backup(force: bool, config_path: Option<PathBuf>) -> Result<()> {
    let _lock = acquire_app_lock()?;
    let config = load_config(config_path)?;
    let store = CasStore::new(config.dest.clone());

    let auth = try_load_syncthing_auth();
    let api_client = auth.as_ref().map(HttpSyncthingClient::new);
    let api_ref = api_client.as_ref().map(|c| c as &dyn crate::syncthing::SyncthingApi);
    let auth_ref = auth.as_ref();

    match store.backup_with_syncthing(&config, force, api_ref, auth_ref)? {
        BackupOutcome::UpToDate => println!("Up to date"),
        BackupOutcome::Created(path) => {
            println!("Snapshot created: {}", path.display());
        }
    }
    Ok(())
}

fn run_verify(config_path: Option<PathBuf>) -> Result<()> {
    let config = load_config(config_path)?;
    let store = CasStore::new(config.dest.clone());
    store.verify()?;
    Ok(())
}

fn run_status(config_path: Option<PathBuf>) -> Result<()> {
    let config = load_config(config_path)?;
    let store = CasStore::new(config.dest.clone());
    let latest = store.latest_manifest()?;

    print_conflicts(&config)?;
    print_syncthing_status(&config);
    print_last_snapshot(latest.as_ref());
    print_diff(&config, latest.as_ref())?;
    Ok(())
}

fn run_list(limit: Option<usize>, config_path: Option<PathBuf>) -> Result<()> {
    let config = load_config(config_path)?;
    let snapshots = list_snapshots(&config.dest, limit)?;
    if snapshots.is_empty() {
        println!("No snapshots found.");
        return Ok(());
    }

    println!(
        "{:<4} {:<24} {:<12} {:<22} SYNCTHING",
        "#", "SNAPSHOT ID", "HOST", "FILES (v/ssh/gpg)"
    );
    for (idx, s) in snapshots.iter().enumerate() {
        let files = format!("{}/{}/{}", s.vault_files, s.ssh_files, s.gnupg_files);
        let syn = match &s.syncthing_state {
            Some(state) => format!("{} ({})", s.syncthing_status, state),
            None => s.syncthing_status.clone(),
        };
        println!(
            "{:<4} {:<24} {:<12} {:<22} {}",
            idx + 1,
            s.id,
            s.hostname,
            files,
            syn
        );
    }
    Ok(())
}

fn run_inspect(snapshot_id: Option<&str>, config_path: Option<PathBuf>) -> Result<()> {
    let config = load_config(config_path)?;
    let query = snapshot_id.unwrap_or("latest");
    let resolved = resolve_snapshot_id(&config.dest, query)?;
    let tmpfs_base = default_runtime_dir()?;
    merge::inspect(&config.dest, &resolved, &tmpfs_base)
}

fn run_restore(
    snapshot_id: &str,
    targets: &[TargetKind],
    force: bool,
    config_path: Option<PathBuf>,
) -> Result<()> {
    let _lock = acquire_app_lock()?;
    let config = load_config(config_path)?;
    let resolved = resolve_snapshot_id(&config.dest, snapshot_id)?;
    let selected: Option<Vec<String>> = if targets.is_empty() {
        None
    } else {
        Some(targets.iter().map(|t| t.as_str().to_string()).collect())
    };

    let auth = try_load_syncthing_auth();
    let api_client = auth.as_ref().map(HttpSyncthingClient::new);
    let api_ref = api_client.as_ref().map(|c| c as &dyn crate::syncthing::SyncthingApi);

    merge::restore(
        &config.dest,
        &config,
        &resolved,
        selected.as_deref(),
        api_ref,
        force,
    )?;
    println!("Restore completed from snapshot {resolved}");
    Ok(())
}

fn run_prune(
    keep_last: usize,
    keep_monthly: usize,
    dry_run: bool,
    config_path: Option<PathBuf>,
) -> Result<()> {
    let _lock = acquire_app_lock()?;
    let config = load_config(config_path)?;
    let report = prune(&config.dest, keep_last, keep_monthly, dry_run)?;
    if dry_run {
        println!("Dry run: no changes written");
    }
    println!("Kept snapshots: {}", report.kept_snapshots);
    println!("Removed snapshots: {}", report.removed_snapshots.len());
    for name in &report.removed_snapshots {
        println!("  - snapshot {name}");
    }
    println!("Removed objects: {}", report.removed_objects.len());
    for name in &report.removed_objects {
        println!("  - object {name}");
    }
    Ok(())
}


fn acquire_app_lock() -> Result<AppLock> {
    let path = lock::default_lock_path("vltr")?;
    AppLock::acquire(&path)
}

fn run_auto(force: bool, no_unmount: bool, config_path: Option<PathBuf>) -> Result<()> {
    let _lock = acquire_app_lock()?;
    let config = load_config(config_path)?;

    let Some(uuid) = config.usb_uuid.as_deref() else {
        let msg = "Снапшот не создан: в конфиге не задан usb_uuid";
        eprintln!("{msg}");
        notify::send_notification("Бэкап заблокирован", msg, true);
        bail!(msg);
    };

    let device = format!("/dev/disk/by-uuid/{uuid}");
    let mut mounted_by_us = false;

    // udisksctl info позволяет узнать, смонтирован ли раздел.
    let check = std::process::Command::new("udisksctl")
        .args(["info", "-b", &device])
        .output();
    let is_mounted = match &check {
        Ok(out) if out.status.success() => {
            let text = String::from_utf8_lossy(&out.stdout);
            text.contains("Mounted at:")
        }
        _ => false,
    };

    if !is_mounted {
        let status = std::process::Command::new("udisksctl")
            .args(["mount", "-b", &device])
            .status()
            .with_context(|| format!("запуск udisksctl mount для {device}"))?;
        if !status.success() {
            let msg = format!("Не удалось смонтировать {device}");
            eprintln!("{msg}");
            notify::send_notification("Бэкап заблокирован", &msg, true);
            bail!(msg);
        }
        mounted_by_us = true;
    }

    let backup_result = run_backup_unlocked(force, &config);

    // Уведомление отправляется строго после успешного unmount.
    if no_unmount {
        // Без успешного unmount уведомление "можно извлекать" отправлять нельзя.
        eprintln!("--no-unmount: уведомление не отправлено (размонтирование не выполнялось)");
        return backup_result.map(|_| ());
    }

    let unmount_status = std::process::Command::new("udisksctl")
        .args(["unmount", "-b", &device])
        .status()
        .with_context(|| format!("запуск udisksctl unmount для {device}"))?;

    if !unmount_status.success() {
        let msg = format!("Не удалось размонтировать {device}: уведомление не отправлено");
        eprintln!("{msg}");
        bail!(msg);
    }

    // Если смонтировали сами — unmount уже сделан; флаг оставлен для читаемости.
    let _ = mounted_by_us;

    match &backup_result {
        Ok(BackupOutcome::UpToDate) => notify::send_notification(
            "Нет изменений",
            "Нет изменений — флешку можно извлекать",
            false,
        ),
        Ok(BackupOutcome::Created(_)) => notify::send_notification(
            "Снапшот создан",
            "Снапшот создан — флешку можно извлекать",
            false,
        ),
        Err(err) => notify::send_notification(
            "Бэкап заблокирован",
            &format!("Бэкап заблокирован: {err:#}"),
            true,
        ),
    }

    backup_result.map(|_| ())
}

fn run_backup_unlocked(force: bool, config: &Config) -> Result<BackupOutcome> {
    let store = CasStore::new(config.dest.clone());
    let auth = try_load_syncthing_auth();
    let api_client = auth.as_ref().map(HttpSyncthingClient::new);
    let api_ref = api_client.as_ref().map(|c| c as &dyn crate::syncthing::SyncthingApi);
    let auth_ref = auth.as_ref();
    store.backup_with_syncthing(config, force, api_ref, auth_ref)
}

fn print_conflicts(config: &Config) -> Result<()> {
    let conflicts = find_conflicts_for_config(config)?;
    if conflicts.is_empty() {
        println!("Conflicts: none");
    } else {
        println!("Conflicts ({}):", conflicts.len());
        for c in conflicts {
            println!("  - {}", c.display());
        }
    }
    Ok(())
}

fn print_syncthing_status(config: &Config) {
    let auth = match try_load_syncthing_auth() {
        Some(a) => a,
        None => {
            println!("Syncthing: config not found");
            return;
        }
    };
    let api = HttpSyncthingClient::new(&auth);
    let folder_id = config
        .targets
        .values()
        .find_map(|t| t.syncthing_folder_id.as_deref());
    let meta = collect_snapshot_meta(&api, &auth, folder_id);

    println!("Syncthing: {}", meta.status);
    if let Some(state) = &meta.folder_state {
        println!("  Folder state: {state}");
    }
    if let Some(need) = meta.need_bytes {
        println!("  Need bytes: {need}");
    }
    if !meta.devices.is_empty() {
        println!("  Devices:");
        for (id, dev) in &meta.devices {
            let stale = !dev.local && is_device_stale(&dev.last_seen);
            let warn = if stale {
                " [WARNING: >24h or unknown]"
            } else {
                ""
            };
            let local = if dev.local { " [local]" } else { "" };
            let completion = dev
                .completion_pct
                .map(|v| format!("{v:.1}%"))
                .unwrap_or_else(|| "n/a".to_string());
            println!(
                "    - {} ({}): last_seen={}, completion={}{}{}",
                dev.name,
                short_id(id),
                dev.last_seen,
                completion,
                local,
                warn
            );
        }
    }
}

fn print_last_snapshot(latest: Option<&crate::cas::SnapshotManifest>) {
    match latest {
        Some(m) => {
            println!("Last snapshot: {}", m.timestamp_utc);
            if let Some(st) = &m.syncthing {
                let status = st
                    .get("status")
                    .and_then(|v| v.as_str())
                    .unwrap_or("unknown");
                println!("  Snapshot syncthing status: {status}");
            }
        }
        None => println!("Last snapshot: none"),
    }
}

fn print_diff(config: &Config, latest: Option<&crate::cas::SnapshotManifest>) -> Result<()> {
    let diff = diff_with_latest(config, latest)?;
    if diff.is_empty() {
        println!("Diff: no local changes since last snapshot");
        return Ok(());
    }
    println!("Diff since last snapshot:");
    for (target, items) in &diff.added {
        for p in items {
            println!("  + {target}:{p}");
        }
    }
    for (target, items) in &diff.modified {
        for p in items {
            println!("  ~ {target}:{p}");
        }
    }
    for (target, items) in &diff.deleted {
        for p in items {
            println!("  - {target}:{p}");
        }
    }
    Ok(())
}

fn try_load_syncthing_auth() -> Option<SyncthingAuth> {
    match load_syncthing_config(None) {
        Ok(auth) => Some(auth),
        Err(err) => {
            // Для backup это не фатально; статус выведет причину отдельно.
            eprintln!("warning: не удалось загрузить config Syncthing: {err:#}");
            None
        }
    }
}

fn is_device_stale(last_seen: &str) -> bool {
    if last_seen.is_empty() || last_seen == "1970-01-01T00:00:00Z" {
        return true;
    }
    let Ok(ts) = chrono::DateTime::parse_from_rfc3339(last_seen) else {
        return true;
    };
    let age = chrono::Utc::now().signed_duration_since(ts.with_timezone(&chrono::Utc));
    age.num_hours() > 24
}

fn short_id(id: &str) -> &str {
    id.get(0..7).unwrap_or(id)
}

fn load_config(path: Option<PathBuf>) -> Result<Config> {
    let path = match path {
        Some(p) => p,
        None => default_config_path()?,
    };
    Config::load(&path)
}

fn default_config_path() -> Result<PathBuf> {
    let base = std::env::var_os("XDG_CONFIG_HOME")
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|home| PathBuf::from(home).join(".config")))
        .context("не удалось определить директорию конфигурации (XDG_CONFIG_HOME/HOME)")?;
    Ok(base.join("vltr").join("config.toml"))
}

fn default_runtime_dir() -> Result<PathBuf> {
    let uid = unsafe { libc::getuid() };
    let base = PathBuf::from(format!("/run/user/{uid}/vltr"));
    fs_create_dir_all(&base)?;
    Ok(base)
}

fn fs_create_dir_all(path: &PathBuf) -> Result<()> {
    std::fs::create_dir_all(path).with_context(|| format!("создание {}", path.display()))?;
    Ok(())
}
