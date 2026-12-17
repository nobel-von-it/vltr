use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use serde::Deserialize;

/// Куда пишется CAS-хранилище (`<dest>/objects`, `<dest>/snapshots`).
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub dest: PathBuf,
    pub targets: BTreeMap<String, TargetConfig>,
    /// UUID раздела USB (нужен только для режима `auto`).
    #[serde(default)]
    pub usb_uuid: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TargetConfig {
    pub path: PathBuf,
    #[serde(default)]
    pub ignore: Vec<String>,
    #[serde(default)]
    pub syncthing_folder_id: Option<String>,
}

impl Config {
    /// Загрузить конфиг из файла и подставить дефолтные игнор-листы таргетов.
    pub fn load(path: &Path) -> Result<Self> {
        let text = fs::read_to_string(path)
            .with_context(|| format!("чтение конфига {}", path.display()))?;
        let mut config: Config =
            toml::from_str(&text).with_context(|| format!("разбор TOML {}", path.display()))?;

        if config.targets.is_empty() {
            bail!("в конфиге {} не описан ни один таргет", path.display());
        }
        for (name, target) in config.targets.iter_mut() {
            target.ignore = merged_ignore(name, &target.ignore);
        }
        Ok(config)
    }
}

/// Игнор-листы по умолчанию (AGENTS.md §5.3) дополняются явными из конфига.
fn merged_ignore(name: &str, explicit: &[String]) -> Vec<String> {
    let mut patterns: Vec<String> = default_ignore(name)
        .iter()
        .map(|s| (*s).to_string())
        .collect();
    for pat in explicit {
        if !patterns.iter().any(|p| p == pat) {
            patterns.push(pat.clone());
        }
    }
    patterns
}

fn default_ignore(target: &str) -> &'static [&'static str] {
    match target {
        "vault" => &[".stfolder", ".last_backup", "*.tmp"],
        "ssh" => &["agent", "*.sock"],
        "gnupg" => &["S.*", "*.lock", "random_seed", "*~"],
        _ => &[],
    }
}

/// Проверка, попадает ли путь (относительно корня таргета) под glob-паттерн
/// или имя компонента пути. Поддерживает `*` в любом месте паттерна.
pub fn is_ignored(rel_path: &Path, patterns: &[String]) -> bool {
    patterns.iter().any(|pattern| {
        rel_path.components().any(|component| {
            let name = component.as_os_str().to_string_lossy();
            glob_match(pattern, &name)
        })
    })
}

/// Минимальный glob: `*` совпадает с любой последовательностью символов.
fn glob_match(pattern: &str, text: &str) -> bool {
    let Some(first_star) = pattern.find('*') else {
        return pattern == text;
    };
    let prefix = &pattern[..first_star];
    let suffix = &pattern[first_star + 1..];
    if !text.starts_with(prefix) || !text.ends_with(suffix) {
        return false;
    }
    text.len() >= prefix.len() + suffix.len()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_default_ignore_merged() {
        let merged = merged_ignore("vault", &["custom".to_string(), "*.tmp".to_string()]);
        assert!(merged.contains(&".stfolder".to_string()));
        assert!(merged.contains(&"*.tmp".to_string()));
        assert!(merged.contains(&"custom".to_string()));
        assert_eq!(merged.iter().filter(|p| *p == "*.tmp").count(), 1);
    }

    #[test]
    fn test_ignore_matching() {
        let pats = vec![
            ".stfolder".to_string(),
            "*.lock".to_string(),
            "agent".to_string(),
        ];
        assert!(is_ignored(Path::new(".stfolder/sync"), &pats));
        assert!(is_ignored(Path::new("dir/foo.lock"), &pats));
        assert!(is_ignored(Path::new("agent/sock"), &pats));
        assert!(!is_ignored(Path::new("notes.txt"), &pats));
        assert!(!is_ignored(Path::new("foo.tmp"), &pats));
    }
}
