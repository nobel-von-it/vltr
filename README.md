# vltr

`vltr` is a synchronous Rust CLI for snapshot-based backups of local sensitive data to a USB (ext4) directory.

## Scope

The tool backs up configured targets into a content-addressed store (CAS) under a destination directory:

- `objects/<blake3>`: immutable file objects (written once, mode `0400`, verified after write)
- `snapshots/<YYYY-MM-DDTHH-MM-SSZ>.json`: immutable snapshot manifests

Default targets and ignore rules are defined in code/config:
- `vault`: ignores `.stfolder`, `.last_backup`, `*.tmp`; optional Syncthing folder binding
- `ssh`: ignores `agent/`, `*.sock`
- `gnupg`: ignores `S.*`, `*.lock`, `random_seed`, `*~`

Only regular files are stored. Symlinks, sockets, FIFOs, and other special files are skipped.

## Commands

- `vltr backup [--force] [--config <path>]`
- `vltr verify [--config <path>]`
- `vltr status [--config <path>]`
- `vltr list [--limit <N>] [--config <path>]`
- `vltr inspect [snapshot_id] [--config <path>]`
- `vltr restore <snapshot_id> [--target vault,ssh,gnupg] [--force] [--config <path>]`
- `vltr prune [--keep-last 20] [--keep-monthly 12] [--dry-run] [--config <path>]`
- `vltr auto [--force] [--no-unmount] [--config <path>]`

`snapshot_id` accepts `latest`, a 1-based index (`1` is newest), an exact snapshot name, or a unique prefix.

## Behavior

- Backup: deduplicates by BLAKE3 content hash. If nothing changed, prints `Up to date` and does not create a new manifest.
- Safety checks: torn-read detection (size/mtime before and after read), KDBX magic validation, warning on zero-byte files, and backup blocked when a `.kdbx` shrinks by more than 20% unless `--force` is passed.
- CAS writes: temp file + `fsync` + rename + directory `fsync`, then page-cache drop and hash verification from disk.
- Verify: recalculates object hashes with page cache dropped.
- Syncthing: reads API key/address from Syncthing `config.xml` (`~/.local/state/syncthing/config.xml`, fallback `~/.config/syncthing/config.xml`). Backup is blocked when `*.sync-conflict-*` files are present (unless `--force`). `status` reports conflicts, Syncthing folder/device state, last snapshot, and local diff. The local Syncthing device is marked as local.
- Inspect: extracts a snapshot into `/run/user/$UID/vltr/inspect-<id>` (tmpfs) with `0700/0600` permissions and removes it on Enter or SIGINT/SIGTERM.
- Restore: verifies snapshot objects, creates an emergency local backup, pauses Syncthing for vault restores, writes atomically, creates `.pre-restore.bak` for conflicting `ssh`/`gnupg` files, union-merges `ssh/known_hosts`, and restores secure permissions.
- Prune: keeps a minimum of 3 latest snapshots, applies retention, then performs mark-and-sweep GC over objects referenced by remaining manifests.
- Auto: takes a non-blocking flock lock, mounts/unmounts USB by configured UUID via `udisksctl`, runs backup, and sends a desktop notification only after successful unmount.

## Configuration

Default config path: `~/.config/vltr/config.toml` (or `$XDG_CONFIG_HOME/vltr/config.toml`).

```toml
dest = "/mnt/vault/vault-snapshots"
usb_uuid = "xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx" # required for `auto`

[targets.vault]
path = "/home/user/.vault"
syncthing_folder_id = "ryvt3-xcatm"

[targets.ssh]
path = "/home/user/.ssh"

[targets.gnupg]
path = "/home/user/.gnupg"
```

## Build and test

```bash
cargo build
cargo test
cargo clippy --all-targets -- -D warnings
```

## Deployment templates

`deploy/99-vault-backup.rules` and `deploy/vault-backup.service` contain example udev and `systemd --user` templates for the `auto` command. Adjust UUID, binary path, and config path before use.
