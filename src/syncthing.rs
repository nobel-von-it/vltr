use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use quick_xml::Reader;
use quick_xml::events::Event;
use serde::{Deserialize, Serialize};
use walkdir::WalkDir;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncthingAuth {
    pub address: String,
    pub tls: bool,
    pub api_key: String,
    pub devices: BTreeMap<String, String>, // id -> name
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct FolderStatus {
    pub state: String,
    #[serde(default, rename = "needBytes")]
    pub need_bytes: u64,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct DeviceStat {
    #[serde(default, rename = "lastSeen")]
    pub last_seen: String,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
pub struct CompletionInfo {
    #[serde(default)]
    pub completion: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct DeviceSyncInfo {
    pub name: String,
    pub last_seen: String,
    pub completion_pct: Option<f64>,
    /// Локальное устройство (myID). Syncthing отдаёт для него lastSeen=1970-01-01.
    #[serde(default)]
    pub local: bool,
}

#[derive(Debug, Clone, Deserialize)]
struct SystemStatus {
    #[serde(default, rename = "myID")]
    my_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SyncthingSnapshotMeta {
    pub status: String, // "ok" | "unreachable"
    pub folder_state: Option<String>,
    pub need_bytes: Option<u64>,
    pub devices: BTreeMap<String, DeviceSyncInfo>,
}

/// Трейт нужен для подмены HTTP-клиента в тестах (единственный трейт по AGENTS).
pub trait SyncthingApi {
    fn folder_status(&self, folder_id: &str) -> Result<FolderStatus>;
    fn device_stats(&self) -> Result<BTreeMap<String, DeviceStat>>;
    fn device_completion(&self, folder_id: &str, device_id: &str) -> Result<f64>;
    fn set_folder_paused(&self, folder_id: &str, paused: bool) -> Result<()>;
    fn local_device_id(&self) -> Result<String>;
}

pub struct HttpSyncthingClient {
    base_url: String,
    api_key: String,
    agent: ureq::Agent,
}

impl HttpSyncthingClient {
    pub fn new(auth: &SyncthingAuth) -> Self {
        let scheme = if auth.tls { "https" } else { "http" };
        // В config.xml адрес может быть "127.0.0.1:8384" или "[::]:8384".
        let base_url = format!("{}://{}", scheme, auth.address);
        let agent = ureq::AgentBuilder::new()
            .timeout(Duration::from_secs(3))
            .build();
        Self {
            base_url,
            api_key: auth.api_key.clone(),
            agent,
        }
    }

    fn get_json<T: for<'de> Deserialize<'de>>(&self, path: &str) -> Result<T> {
        let url = format!("{}{}", self.base_url, path);
        let resp = self
            .agent
            .get(&url)
            .set("X-API-Key", &self.api_key)
            .call()
            .with_context(|| format!("запрос Syncthing API {url}"))?;
        resp.into_json()
            .with_context(|| format!("разбор JSON ответа {url}"))
    }
}

impl SyncthingApi for HttpSyncthingClient {
    fn folder_status(&self, folder_id: &str) -> Result<FolderStatus> {
        self.get_json(&format!("/rest/db/status?folder={}", folder_id))
    }

    fn device_stats(&self) -> Result<BTreeMap<String, DeviceStat>> {
        self.get_json("/rest/stats/device")
    }

    fn device_completion(&self, folder_id: &str, device_id: &str) -> Result<f64> {
        let info: CompletionInfo = self.get_json(&format!(
            "/rest/db/completion?folder={}&device={}",
            folder_id, device_id
        ))?;
        Ok(info.completion)
    }

    fn set_folder_paused(&self, folder_id: &str, paused: bool) -> Result<()> {
        let url = format!("{}/rest/config/folders/{}", self.base_url, folder_id);
        let body = serde_json::json!({ "paused": paused });
        self.agent
            .patch(&url)
            .set("X-API-Key", &self.api_key)
            .send_json(body)
            .with_context(|| format!("запрос Syncthing API {url}"))?;
        Ok(())
    }

    fn local_device_id(&self) -> Result<String> {
        let info: SystemStatus = self.get_json("/rest/system/status")?;
        if info.my_id.is_empty() {
            bail!("Syncthing /rest/system/status вернул пустой myID");
        }
        Ok(info.my_id)
    }
}

/// Загрузить auth/устройства из config.xml Syncthing.
pub fn load_syncthing_config(override_path: Option<&Path>) -> Result<SyncthingAuth> {
    let path = match override_path {
        Some(p) => p.to_path_buf(),
        None => default_config_path()?,
    };
    let xml = fs::read_to_string(&path)
        .with_context(|| format!("чтение Syncthing config {}", path.display()))?;
    parse_syncthing_config(&xml).with_context(|| format!("разбор Syncthing config {}", path.display()))
}

fn default_config_path() -> Result<PathBuf> {
    // Пробуем state dir, потом config dir.
    if let Some(state) = std::env::var_os("XDG_STATE_HOME") {
        let p = PathBuf::from(state).join("syncthing/config.xml");
        if p.exists() {
            return Ok(p);
        }
    }
    if let Some(home) = std::env::var_os("HOME") {
        let p = PathBuf::from(&home).join(".local/state/syncthing/config.xml");
        if p.exists() {
            return Ok(p);
        }
        let fallback = PathBuf::from(home).join(".config/syncthing/config.xml");
        if fallback.exists() {
            return Ok(fallback);
        }
        // Если ничего не найдено, возвращаем основной путь для понятной ошибки.
        return Ok(PathBuf::from(std::env::var_os("HOME").unwrap()).join(".local/state/syncthing/config.xml"));
    }
    bail!("не удалось определить путь к Syncthing config.xml (нет HOME)")
}

fn parse_syncthing_config(xml: &str) -> Result<SyncthingAuth> {
    let mut reader = Reader::from_str(xml);
    reader.config_mut().trim_text(true);
    let mut buf = Vec::new();

    let mut address: Option<String> = None;
    let mut tls: Option<bool> = None;
    let mut api_key: Option<String> = None;
    let mut devices: BTreeMap<String, String> = BTreeMap::new();

    // Простое состояние парсера: внутри <gui> читаем address/apikey/tls.
    let mut in_gui = false;
    let mut in_gui_address = false;
    let mut in_gui_apikey = false;
    let mut in_gui_tls = false;
    // <device> внутри <folder> — это участник папки без атрибута name.
    // Настоящие определения (с именами) лежат на верхнем уровне <configuration>.
    let mut folder_depth: usize = 0;

    loop {
        match reader.read_event_into(&mut buf) {
            Ok(Event::Start(e)) if e.name().as_ref() == b"folder" => {
                folder_depth += 1;
            }
            Ok(Event::Start(e)) | Ok(Event::Empty(e)) => {
                let name = e.name();
                let name = name.as_ref();
                match name {
                    b"gui" => {
                        in_gui = true;
                        // tls может быть атрибутом <gui tls="true"> или вложенным элементом.
                        for attr in e.attributes().flatten() {
                            if attr.key.as_ref() == b"tls" {
                                let v = String::from_utf8_lossy(&attr.value).to_string();
                                tls = Some(parse_boolish(&v));
                            }
                        }
                    }
                    b"address" if in_gui => in_gui_address = true,
                    b"apikey" if in_gui => in_gui_apikey = true,
                    b"tls" if in_gui => in_gui_tls = true,
                    b"device" if folder_depth == 0 => {
                        let mut id = None;
                        let mut dev_name = None;
                        for attr in e.attributes().flatten() {
                            match attr.key.as_ref() {
                                b"id" => id = Some(String::from_utf8_lossy(&attr.value).to_string()),
                                b"name" => {
                                    dev_name = Some(String::from_utf8_lossy(&attr.value).to_string())
                                }
                                _ => {}
                            }
                        }
                        if let Some(id) = id.filter(|id| !id.is_empty()) {
                            // Именное определение на верхнем уровне важнее безымянного.
                            if dev_name.is_some() || !devices.contains_key(&id) {
                                let name = dev_name.unwrap_or_else(|| id.clone());
                                devices.insert(id, name);
                            }
                        }
                    }
                    _ => {}
                }
            }
            Ok(Event::Text(e)) => {
                let text = e.unescape().unwrap_or_default().to_string();
                if in_gui_address && address.is_none() {
                    address = Some(text.clone());
                } else if in_gui_apikey && api_key.is_none() {
                    api_key = Some(text.clone());
                } else if in_gui_tls && tls.is_none() {
                    tls = Some(parse_boolish(&text));
                }
            }
            Ok(Event::End(e)) => {
                let name = e.name();
                match name.as_ref() {
                    b"folder" => folder_depth = folder_depth.saturating_sub(1),
                    b"gui" => in_gui = false,
                    b"address" => in_gui_address = false,
                    b"apikey" => in_gui_apikey = false,
                    b"tls" => in_gui_tls = false,
                    _ => {}
                }
            }
            Ok(Event::Eof) => break,
            Err(e) => return Err(anyhow::anyhow!("ошибка XML-парсера: {e}")),
            _ => {}
        }
        buf.clear();
    }

    let address = address.unwrap_or_else(|| "127.0.0.1:8384".to_string());
    let api_key = api_key.context("в config.xml не найден <gui><apikey>")?;
    let tls = tls.unwrap_or(false);
    Ok(SyncthingAuth {
        address,
        tls,
        api_key,
        devices,
    })
}

fn parse_boolish(v: &str) -> bool {
    matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes")
}

/// Найти файлы `*.sync-conflict-*` в директории таргета.
pub fn find_sync_conflicts(dir: &Path) -> Result<Vec<PathBuf>> {
    if !dir.exists() {
        return Ok(Vec::new());
    }
    let mut conflicts = Vec::new();
    let walker = WalkDir::new(dir).follow_links(false).into_iter();
    for entry in walker {
        let entry = entry.with_context(|| format!("обход {} для поиска конфликтов", dir.display()))?;
        if !entry.file_type().is_file() {
            continue;
        }
        let name = entry.file_name().to_string_lossy();
        if name.contains(".sync-conflict-") {
            conflicts.push(entry.into_path());
        }
    }
    conflicts.sort();
    Ok(conflicts)
}

/// Собрать метаданные Syncthing для манифеста. При ошибке сети возвращает
/// `status: "unreachable"` (не падает), чтобы backup мог продолжиться.
pub fn collect_snapshot_meta(
    api: &dyn SyncthingApi,
    auth: &SyncthingAuth,
    folder_id: Option<&str>,
) -> SyncthingSnapshotMeta {
    match collect_snapshot_meta_inner(api, auth, folder_id) {
        Ok(meta) => meta,
        Err(err) => {
            eprintln!("warning: Syncthing недоступен: {err:#}");
            SyncthingSnapshotMeta {
                status: "unreachable".to_string(),
                folder_state: None,
                need_bytes: None,
                devices: BTreeMap::new(),
            }
        }
    }
}

fn collect_snapshot_meta_inner(
    api: &dyn SyncthingApi,
    auth: &SyncthingAuth,
    folder_id: Option<&str>,
) -> Result<SyncthingSnapshotMeta> {
    let (folder_state, need_bytes) = if let Some(fid) = folder_id {
        let st = api.folder_status(fid)?;
        (Some(st.state), Some(st.need_bytes))
    } else {
        (None, None)
    };

    // myID нужен только для маркировки локального устройства; если endpoint
    // недоступен, не валим весь status.
    let my_id = api.local_device_id().ok();

    let stats = api.device_stats()?;
    let mut devices = BTreeMap::new();
    for (id, name) in &auth.devices {
        let last_seen = stats
            .get(id)
            .map(|s| s.last_seen.clone())
            .unwrap_or_default();
        let local = my_id.as_deref() == Some(id.as_str());
        let completion_pct = match folder_id {
            Some(fid) => api.device_completion(fid, id).ok(),
            None => None,
        };
        devices.insert(
            id.clone(),
            DeviceSyncInfo {
                name: name.clone(),
                last_seen,
                completion_pct,
                local,
            },
        );
    }

    Ok(SyncthingSnapshotMeta {
        status: "ok".to_string(),
        folder_state,
        need_bytes,
        devices,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_syncthing_xml() {
        let xml = r#"
<configuration version="37">
  <gui enabled="true" tls="true" debugging="false">
    <address>127.0.0.1:8384</address>
    <apikey>TEST-API-KEY-123</apikey>
  </gui>
  <device id="AAAAAAA-AAAAAAA-AAAAAAA-AAAAAAA-AAAAAAA-AAAAAAA-AAAAAAA-AAAAAAA" name="laptop" compression="metadata" introducer="false">
    <address>dynamic</address>
  </device>
  <device id="BBBBBBB-BBBBBBB-BBBBBBB-BBBBBBB-BBBBBBB-BBBBBBB-BBBBBBB-BBBBBBB" name="phone" compression="metadata" introducer="false">
    <address>dynamic</address>
  </device>
</configuration>
"#;
        let auth = parse_syncthing_config(xml).unwrap();
        assert_eq!(auth.address, "127.0.0.1:8384");
        assert!(auth.tls);
        assert_eq!(auth.api_key, "TEST-API-KEY-123");
        assert_eq!(auth.devices.len(), 2);
        assert_eq!(
            auth.devices
                .get("BBBBBBB-BBBBBBB-BBBBBBB-BBBBBBB-BBBBBBB-BBBBBBB-BBBBBBB-BBBBBBB")
                .unwrap(),
            "phone"
        );
    }

    #[test]
    fn test_parse_syncthing_ignores_folder_devices_and_empty_id() {
        let xml = r#"
<configuration version="37">
  <folder id="vault" label="Vault" path="~/.vault">
    <device id="AAAAAAA-AAAAAAA-AAAAAAA-AAAAAAA-AAAAAAA-AAAAAAA-AAAAAAA-AAAAAAA" introducedBy="">
    </device>
  </folder>
  <device id="AAAAAAA-AAAAAAA-AAAAAAA-AAAAAAA-AAAAAAA-AAAAAAA-AAAAAAA-AAAAAAA" name="2602BRT18C"/>
  <device id="BBBBBBB-BBBBBBB-BBBBBBB-BBBBBBB-BBBBBBB-BBBBBBB-BBBBBBB-BBBBBBB" name="LT"/>
  <device id="" compression="metadata"/>
  <gui enabled="true" tls="false">
    <address>127.0.0.1:8384</address>
    <apikey>KEY</apikey>
  </gui>
</configuration>
"#;
        let auth = parse_syncthing_config(xml).unwrap();
        assert_eq!(auth.devices.len(), 2);
        assert_eq!(
            auth.devices
                .get("AAAAAAA-AAAAAAA-AAAAAAA-AAAAAAA-AAAAAAA-AAAAAAA-AAAAAAA-AAAAAAA")
                .unwrap(),
            "2602BRT18C"
        );
        assert_eq!(
            auth.devices
                .get("BBBBBBB-BBBBBBB-BBBBBBB-BBBBBBB-BBBBBBB-BBBBBBB-BBBBBBB-BBBBBBB")
                .unwrap(),
            "LT"
        );
    }
}
