use std::path::PathBuf;

use clap::{Parser, Subcommand, ValueEnum};

#[derive(Debug, Parser)]
#[command(name = "vltr", version, about = "Vault Sync & Snapshot Utility")]
pub struct Cli {
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Clone, ValueEnum)]
pub enum TargetKind {
    Vault,
    Ssh,
    Gnupg,
}

impl TargetKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            TargetKind::Vault => "vault",
            TargetKind::Ssh => "ssh",
            TargetKind::Gnupg => "gnupg",
        }
    }
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Создать снапшот всех таргетов в CAS-хранилище
    Backup {
        /// Игнорировать блокирующие sanity-checks и конфликты Syncthing
        #[arg(long)]
        force: bool,
        /// Путь к TOML-конфигу (по умолчанию ~/.config/vltr/config.toml)
        #[arg(long, value_name = "PATH")]
        config: Option<PathBuf>,
    },
    /// Проверить целостность всех снапшотов и объектов, минуя Page Cache
    Verify {
        /// Путь к TOML-конфигу (по умолчанию ~/.config/vltr/config.toml)
        #[arg(long, value_name = "PATH")]
        config: Option<PathBuf>,
    },
    /// Показать состояние Syncthing, конфликты и diff относительно последнего снапшота
    Status {
        /// Путь к TOML-конфигу (по умолчанию ~/.config/vltr/config.toml)
        #[arg(long, value_name = "PATH")]
        config: Option<PathBuf>,
    },
    /// Показать список снапшотов (от новых к старым)
    List {
        /// Максимальное число строк (по умолчанию: все)
        #[arg(long)]
        limit: Option<usize>,
        /// Путь к TOML-конфигу (по умолчанию ~/.config/vltr/config.toml)
        #[arg(long, value_name = "PATH")]
        config: Option<PathBuf>,
    },
    /// Распаковать снапшот в tmpfs для безопасного просмотра
    Inspect {
        /// Идентификатор снапшота: latest, номер (1 = самый свежий), имя или префикс
        snapshot_id: Option<String>,
        /// Путь к TOML-конфигу (по умолчанию ~/.config/vltr/config.toml)
        #[arg(long, value_name = "PATH")]
        config: Option<PathBuf>,
    },
    /// Восстановить файлы из снапшота
    Restore {
        /// Идентификатор снапшота: latest, номер (1 = самый свежий), имя или префикс
        snapshot_id: String,
        /// Ограничить восстановление таргетами (можно указать несколько через запятую)
        #[arg(long, value_enum, value_delimiter = ',')]
        target: Vec<TargetKind>,
        /// Пропустить подтверждающие проверки (зарезервировано)
        #[arg(long)]
        force: bool,
        /// Путь к TOML-конфигу (по умолчанию ~/.config/vltr/config.toml)
        #[arg(long, value_name = "PATH")]
        config: Option<PathBuf>,
    },
    /// Удалить старые снапшоты и мусорные объекты
    Prune {
        /// Сколько последних снапшотов хранить (минимум 3)
        #[arg(long, default_value_t = 20)]
        keep_last: usize,
        /// Сколько месячных снапшотов хранить
        #[arg(long, default_value_t = 12)]
        keep_monthly: usize,
        /// Только показать, что будет удалено
        #[arg(long)]
        dry_run: bool,
        /// Путь к TOML-конфигу (по умолчанию ~/.config/vltr/config.toml)
        #[arg(long, value_name = "PATH")]
        config: Option<PathBuf>,
    },
    /// Автоматический бэкап для systemd/udev (mount → backup → unmount → notify)
    Auto {
        /// Игнорировать блокирующие sanity-checks и конфликты Syncthing
        #[arg(long)]
        force: bool,
        /// Не размонтировать флешку после бэкапа
        #[arg(long)]
        no_unmount: bool,
        /// Путь к TOML-конфигу (по умолчанию ~/.config/vltr/config.toml)
        #[arg(long, value_name = "PATH")]
        config: Option<PathBuf>,
    },
}
