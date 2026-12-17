# TASKS.md — План разработки по спринтам

Работай строго по одному спринту за раз. Перед началом каждого спринта перечитай `AGENTS.md`.
Не добавляй функциональность из будущих спринтов. После завершения спринта обязательно прогони `cargo test` и `cargo clippy --all-targets -- -D warnings`.

---

## Спринт 1: Ядро CAS, безопасный I/O и мульти-таргетный `backup` / `verify`

### Цель
Собрать рабочий фундамент: чтение конфига, отказоустойчивая запись объектов в CAS-хранилище на флешке, создание иммутабельных снапшотов для таргетов (`vault`, `ssh`, `gnupg`) и верификация целостности мимо Page Cache.

### Файлы для создания
- `Cargo.toml` — только зависимости, нужные для Спринта 1 (`clap`, `serde`, `serde_json`, `toml`, `blake3`, `anyhow`, `walkdir`, `chrono`, `libc`, `tempfile` в dev-dependencies).
- `src/cli.rs` — команды `backup [--force] [--config <path>]` и `verify [--config <path>]`.
- `src/config.rs` — структуры конфига:
  - `dest: PathBuf` (например, `/mnt/vault/vault-snapshots`)
  - `targets: BTreeMap<String, TargetConfig>`
  - `TargetConfig { path: PathBuf, ignore: Vec<String>, syncthing_folder_id: Option<String> }`
  - Дефолтные игнор-листы, если не указаны явно (см. `AGENTS.md` §5.3).
- `src/fs_safe.rs` — низкоуровневые функции:
  - `read_file_safe(path: &Path) -> Result<(Vec<u8>, FileMeta)>` — защита от torn-read (сравнение `(len, mtime)` до и после чтения; до 3 попыток с паузой 500 мс).
  - `fsync_dir(dir: &Path) -> Result<()>` — открытие директории и `sync_all()`.
  - `drop_page_cache(file: &File) -> Result<()>` — вызов `libc::posix_fadvise(fd, 0, 0, libc::POSIX_FADV_DONTNEED)`.
  - `write_object_verified(objects_dir: &Path, hash: &str, data: &[u8]) -> Result<()>` — если объект уже существует, ничего не писать; иначе: запись в `<hash>.tmp.<pid>` → `sync_all()` → `rename` → `fsync_dir(objects_dir)` → `chmod 0400` → `drop_page_cache` → повторное чтение с диска и сверка BLAKE3 (при ошибке удалить битый файл и вернуть `Err`).
  - `verify_object_no_cache(path: &Path, expected_hash: &str) -> Result<()>` — сброс Page Cache + пересчёт BLAKE3.
- `src/cas.rs` — логика хранилища:
  - `SnapshotManifest`:
    ```rust
    pub struct SnapshotManifest {
        pub version: u32, // 1
        pub timestamp_utc: String,
        pub hostname: String,
        pub targets: BTreeMap<String, BTreeMap<String, FileEntry>>, // target -> rel_path -> entry
        pub syncthing: Option<serde_json::Value>, // в Спринте 1 всегда None
    }
    pub struct FileEntry {
        pub blake3: String,
        pub size: u64,
        pub mode: u32,
        pub mtime_unix: i64,
    }
    ```
  - Обход каждого таргета через `walkdir`: **строго пропускать** любые не-обычные файлы (`!entry.file_type().is_file()` — сокеты, симлинки, FIFO) и пути из `ignore`.
  - Sanity-checks перед записью:
    1. Для `*.kdbx` с размером > 0 проверять первые 8 байт: `[0x03, 0xD9, 0xA2, 0x9A, 0x67, 0xFB, 0x4B, 0xB5]`. При несовпадении — ошибка.
    2. При 0-байтном файле — печатать предупреждение в `stderr` (не блокировать).
    3. Если в предыдущем снапшоте есть этот же `.kdbx` и его новый размер упал более чем на 20% — блокировать бэкап с понятной ошибкой, если не передан `--force`.
  - Дедупликация: сравнить собранные `targets` с последним снапшотом (по `rel_path` и `blake3`). Если идентично — вывести `"Up to date"`, новый манифест не создавать.
  - Атомарная запись манифеста `snapshots/<YYYY-MM-DDTHH-MM-SSZ>.json` (через `.tmp` + `sync_all` + `rename` + `fsync_dir`).
  - `verify`: проверить все манифесты в `snapshots/` и все упомянутые объекты в `objects/` через `verify_object_no_cache`.
- `src/main.rs` — связывание CLI, конфига и `cas.rs`.

### Чего НЕ делать в Спринте 1
- Не подключать Syncthing, `ureq`, `quick-xml`, `flock`, `notify-rust`.
- Не писать `inspect`, `restore`, `prune`.

### Обязательные тесты (все строго в `tempfile::tempdir()`)
1. `test_backup_and_dedup`: первый `backup` создаёт снапшот и объекты с правами `0400`; повторный `backup` без изменений не создаёт новый файл в `snapshots/`.
2. `test_skip_special_files_and_ignore`: симлинки и файлы из `ignore` (например, `.stfolder/*`, `*.lock`) не попадают в манифест.
3. `test_kdbx_magic_validation`: битый `.kdbx` с мусорным заголовком блокирует `backup`; валидный заголовок проходит.
4. `test_kdbx_size_drop_guard`: уменьшение `.kdbx` на >20% блокирует `backup`, но проходит с `--force`.
5. `test_verify_detects_bitrot`: после `backup` вручную поменять 1 байт в одном из файлов `objects/` (предварительно сняв `0400`) → `verify` обязан вернуть `Err`.

---

## Спринт 2: Интеграция с Syncthing REST API и команда `status`

### Цель
Научить утилиту видеть состояние mesh-сети Syncthing (включая телефон, на котором нет нашей утилиты), жёстко блокировать бэкап при наличии `*.sync-conflict-*` и выдавать полную диагностику по команде `status`.

### Файлы для создания / изменения
- `Cargo.toml` — добавить `ureq` (с фичей `json`) и `quick-xml`.
- `src/syncthing.rs`:
  - `load_syncthing_config(override_path: Option<&Path>) -> Result<SyncthingAuth>` — парсинг `config.xml` (`~/.local/state/syncthing/config.xml`, fallback `~/.config/syncthing/config.xml`) → извлечение `address`, `tls`, `apikey` и списка устройств `(id, name)`.
  - `find_sync_conflicts(vault_dir: &Path) -> Result<Vec<PathBuf>>` — поиск всех файлов, содержащих `.sync-conflict-` в имени.
  - Трейт `SyncthingApi` (единственный трейт для удобства мокирования в тестах):
    - `folder_status(&self, folder_id: &str) -> Result<FolderStatus>` (`/rest/db/status`)
    - `device_stats(&self) -> Result<BTreeMap<String, DeviceStat>>` (`/rest/stats/device`)
    - `device_completion(&self, folder_id: &str, device_id: &str) -> Result<f64>` (`/rest/db/completion`)
  - Реализация `HttpSyncthingClient` на `ureq` с таймаутом 3 секунды и заголовком `X-API-Key`.
  - Структура `SyncthingSnapshotMeta` для сохранения в манифест:
    - `status: "ok" | "unreachable"`
    - `folder_state: Option<String>`, `need_bytes: Option<u64>`
    - `devices: BTreeMap<String, DeviceSyncInfo>` (`name`, `last_seen`, `completion_pct`).
- `src/cas.rs`:
  - Перед `backup`: для каждого таргета, у которого задан `syncthing_folder_id`, вызвать `find_sync_conflicts`. Если найдены конфликты и не передан `--force` — немедленный выход с ошибкой и списком файлов.
  - Опросить `SyncthingApi` и сохранить `SyncthingSnapshotMeta` в поле `syncthing` манифеста. Если Syncthing не отвечает — не падать, записать `status: "unreachable"` и вывести предупреждение в `stderr`.
  - Добавить функцию `diff_with_latest(...)` для сравнения текущего состояния всех таргетов с последним снапшотом (списки `added`, `modified`, `deleted`).
- `src/cli.rs` и `src/main.rs`:
  - Добавить команду `status`: выводит конфликты, статус Syncthing (с предупреждением, если какое-то устройство не выходило на связь > 24 часов), дату последнего снапшота и diff локальных изменений.

### Чего НЕ делать в Спринте 2
- Не реализовывать паузу папки (`PATCH`) — это задача Спринта 3.

### Обязательные тесты
1. `test_parse_syncthing_xml`: парсинг тестового `config.xml` (адрес, `tls`, `apikey`, имена устройств).
2. `test_conflict_blocks_backup`: наличие `system_data.sync-conflict-20261217.kdbx` блокирует `backup` без `--force` и ничего не пишет на флешку.
3. `test_syncthing_unreachable_graceful`: мок возвращает ошибку сети → `backup` успешно завершается, в манифесте `syncthing.status == "unreachable"`.
4. `test_status_diff`: проверка корректного определения `added`, `modified`, `deleted` относительно последнего снапшота.

---

## Спринт 3: Безопасная распаковка (`inspect`, `restore`) и ротация (`prune`)

### Цель
Реализовать безопасный просмотр старых снапшотов в RAM (`tmpfs`), отказоустойчивое восстановление с защитой от Syncthing и умным слиянием `.ssh`/`.gnupg`, а также сборку мусора.

### Файлы для создания / изменения
- `src/syncthing.rs`:
  - Добавить в `SyncthingApi` метод `set_folder_paused(&self, folder_id: &str, paused: bool) -> Result<()>` (`PATCH /rest/config/folders/<id>` с телом `{"paused": true/false}`).
- `src/merge.rs`:
  - `InspectGuard` (RAII-структура, реализующая `Drop` для гарантированного `remove_dir_all`):
    - `inspect(dest, snapshot_id, tmpfs_base)`: проверяет целостность нужных объектов, создаёт `<tmpfs_base>/inspect-<id>` с правами `0700`, распаковывает файлы с правами `0600`. Выводит путь и ждёт нажатия Enter (или `SIGINT`), после чего удаляет директорию.
  - `merge_known_hosts(local: &str, incoming: &str) -> String`: построчный union-merge (сохраняет все уникальные непустые строки, сохраняя порядок).
  - `restore(dest, config, snapshot_id, targets_filter, syncthing_api, force)`:
    1. Проверить целостность всех объектов выбранного снапшота до начала записи.
    2. Создать локальный аварийный бэкап текущих файлов восстанавливаемых таргетов (например, в `<target>/.emergency-pre-restore-<ts>/` или во временной папке рядом).
    3. Если восстанавливается таргет с `syncthing_folder_id` — поставить папку на паузу через `set_folder_paused(id, true)`.
    4. Для каждого файла из снапшота:
       - Если это `.ssh/known_hosts` и локальный файл существует → `merge_known_hosts`.
       - Иначе, если локальный файл существует и его BLAKE3 отличается (для `ssh`/`gnupg`) → скопировать локальный в `<file>.pre-restore.bak` перед заменой.
       - Записать файл атомарно (`tmp` + `rename`).
    5. Принудительно выставить права: `0700` на корни `ssh`/`gnupg` и `private-keys-v1.d`, `0600` на приватные ключи (все файлы в `ssh`/`gnupg`, кроме `*.pub`, `known_hosts`, `config`).
    6. Если Syncthing ставился на паузу — спросить у пользователя подтверждение в терминале (`Снять папку с паузы в Syncthing? [y/N]`) перед вызовом `set_folder_paused(id, false)`.
- `src/cas.rs`:
  - `prune(dest, keep_last: usize, keep_monthly: usize, dry_run: bool)`:
    - Защитный инвариант: **минимум 3 последних снапшота** никогда не удаляются.
    - Сначала удалить лишние JSON-манифесты.
    - Затем (Mark-and-Sweep GC): прочитать все оставшиеся манифесты (если хоть один не парсится — прервать GC!), собрать `HashSet` живых хешей, удалить из `objects/` только неиспользуемые.
- `src/cli.rs` и `src/main.rs`:
  - Добавить команды `inspect <snapshot_id>`, `restore <snapshot_id> [--target <list>] [--force]`, `prune [--keep-last 20] [--keep-monthly 12] [--dry-run]`.

### Обязательные тесты
1. `test_inspect_permissions_and_cleanup`: проверить, что распакованная папка имеет `0700`, файлы `0600`, а после `drop(guard)` директория полностью удалена.
2. `test_merge_known_hosts`: объединение двух списков с дубликатами и уникальными строками с обеих сторон.
3. `test_restore_creates_bak_and_sets_perms`: при конфликте файла в `ssh` создаётся `.pre-restore.bak`, права на `id_ed25519` равны `0600`, на папку `.ssh` — `0700`.
4. `test_restore_pauses_syncthing`: мок `SyncthingApi` фиксирует вызов `set_folder_paused(id, true)` до записи файлов `vault`.
5. `test_prune_gc_safety`: создать 5 снапшотов с общими и уникальными файлами → `prune --keep-last 3` → осталось 3 снапшота, общие объекты целы, уникальные от удалённых стёрты, `verify` проходит.

---

## Спринт 4: Автоматизация на Linux (`flock`, `udisksctl`, уведомления, `udev` / `systemd`)

### Цель
Сделать работу с флешкой полностью автоматической при подключении: защита от двойного запуска, монтирование/размонтирование и уведомление о безопасном извлечении.

### Файлы для создания / изменения
- `Cargo.toml` — добавить `notify-rust`.
- `src/lock.rs`:
  - RAII-структура `AppLock` на базе `libc::flock(fd, LOCK_EX | LOCK_NB)` для файла `/run/user/$UID/<app>.lock` (путь настраивается параметром для тестов). При занятом локе — мгновенная ошибка.
- `src/notify.rs`:
  - Обёртка над `notify-rust` (`send_notification(summary, body, is_error)`). Если D-Bus недоступен — не падать, просто логировать в `stderr`.
- `src/cli.rs` и `src/main.rs`:
  - Подключить `AppLock` ко всем пишущим командам (`backup`, `restore`, `prune`, `auto`).
  - Добавить команду `auto` (для вызова из `systemd`):
    1. Взять `AppLock`.
    2. Проверить, смонтирован ли раздел по UUID из конфига (`usb_uuid`). Если нет — смонтировать через `udisksctl mount -b /dev/disk/by-uuid/<uuid>`.
    3. Выполнить `backup`.
    4. Вызвать `udisksctl unmount -b /dev/disk/by-uuid/<uuid>` (только если не было флага `--no-unmount`).
    5. **Строго после успешного `unmount`** отправить уведомление:
       - Успех: `"Снапшот создан — флешку можно извлекать"` / `"Нет изменений — флешку можно извлекать"`.
       - Ошибка / конфликт: `"Бэкап заблокирован: <причина>"` (с `urgency: Critical`).
- `deploy/99-vault-backup.rules` — шаблон `udev`-правила для `ENV{ID_FS_UUID}=="aa3f14c9-f443-47d4-8c52-5c09f9b56a10"`, запускающего `systemd` user unit.
- `deploy/vault-backup.service` — шаблон `systemd --user` сервиса (`Type=oneshot`, вызов `<bin> auto`).

### Обязательные тесты
1. `test_flock_prevents_concurrent_run`: взятие первого `AppLock` успешно, попытка взять второй на тот же файл возвращает `Err`, после `drop` первого — снова успешно.
2. `cargo clippy --all-targets -- -D warnings` и полный прогон `cargo test` без единого предупреждения.

## Спринт 5: Улучшение CLI и UX (`list`, резолвер ID, вывод `inspect`)

### Цель
Убрать необходимость копировать длинные ISO-таймстемпы, добавить просмотр истории снапшотов (`list`) и сделать вывод `inspect` понятным без знания устройства `/run/user/$UID`.

### Задачи
1. **Резолвер `resolve_snapshot_id(dest: &Path, query: &str) -> Result<String>` в `src/cas.rs`:**
   - Получает список всех `.json` в `snapshots/`, отсортированный от **новейшего к старейшему** (reverse lexicographical).
   - Поддерживает 4 варианта `query`:
     - `"latest"` → первый элемент списка.
     - Положительное число (`"1"`, `"2"`, ...) → элемент по 1-based индексу (где `1` — самый свежий).
     - Точное совпадение с именем файла (без `.json`).
     - Уникальный префикс имени (например, `"2026-12-17"`). Если под префикс подходит больше одного снапшота — вернуть `Err` со списком совпадений.
   - Использовать этот резолвер в командах `inspect` и `restore`.
   - В `src/cli.rs` сделать аргумент `snapshot_id` для `inspect` опциональным (`Option<String>`, по умолчанию `"latest"`).

2. **Команда `vltr list [--limit <N>]`:**
   - Читает манифесты из `snapshots/` (от новых к старым).
   - Печатает компактную таблицу:
     ```text
     #   SNAPSHOT ID            HOST        FILES (vault/ssh/gnupg)   SYNCTHING
     1   2026-12-17T14-57-53Z   archlinux   21 / 3 / 5                ok (idle)
     ```
   - Если снапшотов нет — выводит `No snapshots found.`

3. **Улучшенный вывод `vltr inspect` в `src/merge.rs`:**
   - После распаковки печатать:
     - какой снапшот открыт и что он находится в оперативной памяти (`tmpfs`, не пишется на SSD и не виден Syncthing);
     - путь к корневой папке распаковки;
     - прямые пути к распакованным `.kdbx` файлам (если есть) и список папок таргетов (`vault/`, `ssh/`, `gnupg/`).
   - Сохранить текущее поведение очистки по Enter и `SIGINT`/`SIGTERM`.

### Обязательные тесты
1. `test_resolve_snapshot_id`: проверка `"latest"`, индекса `"1"` / `"2"`, уникального префикса, неоднозначного префикса (`Err`) и несуществующего индекса (`Err`).
2. `test_list_snapshots_order`: создание 2 снапшотов с разными именами → проверка, что `1` всегда указывает на более свежий.
3. Прогон `cargo test` и `cargo clippy --all-targets -- -D warnings`.
