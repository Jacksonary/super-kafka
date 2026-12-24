//! SASL credential storage.
//!
//! The backend is chosen per platform:
//!
//! * **macOS** stores passwords in an AES-256-GCM encrypted file under the
//!   application config directory. Builds are distributed unsigned, so macOS
//!   does not identify them as the same app across launches and updates; a
//!   Keychain item would re-prompt for the login password on every access. The
//!   Keychain is never touched on macOS.
//! * **Windows / Linux** keep using the OS credential store (Windows
//!   Credential Manager / Linux Secret Service), keyed by cluster id.
//!
//! Encrypted file layout:
//!
//! ```text
//! <config dir>/super-kafka/secrets/secrets.key   32 random bytes (0600 on unix)
//! <config dir>/super-kafka/secrets/secrets.enc   magic || nonce(12) || ciphertext
//! ```
//!
//! The plaintext is a JSON object mapping cluster id -> SASL password.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use aes_gcm::aead::{Aead, KeyInit};
use aes_gcm::{Aes256Gcm, Nonce};
use rand::rngs::OsRng;
use rand::RngCore;

#[cfg(not(target_os = "macos"))]
const KEYRING_SERVICE: &str = "super-kafka";

#[cfg(target_os = "macos")]
const SECRETS_DIR: &str = "secrets";

const MAGIC: &[u8] = b"SUPER-KAFKA-SECRETS-1\n";
const KEY_FILE: &str = "secrets.key";
const DATA_FILE: &str = "secrets.enc";

/// Serialises read-modify-write cycles on the encrypted secret files.
static FILE_LOCK: Mutex<()> = Mutex::new(());

/// Storage backend for SASL passwords.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SecretBackend {
    /// AES-256-GCM encrypted file in the application config directory.
    EncryptedFile,
    /// OS credential store (Windows Credential Manager / Linux Secret Service).
    OsKeyring,
}

/// Backend used by [`save_sasl_password`] and friends on this platform.
pub fn platform_backend() -> SecretBackend {
    #[cfg(target_os = "macos")]
    {
        SecretBackend::EncryptedFile
    }
    #[cfg(not(target_os = "macos"))]
    {
        SecretBackend::OsKeyring
    }
}

pub fn save_sasl_password(cluster_id: &str, password: &str) -> Result<(), String> {
    #[cfg(target_os = "macos")]
    {
        platform_file_store()?.set(cluster_id, password)
    }
    #[cfg(not(target_os = "macos"))]
    {
        os_keyring::save(cluster_id, password)
    }
}

pub fn load_sasl_password(cluster_id: &str) -> Result<Option<String>, String> {
    #[cfg(target_os = "macos")]
    {
        platform_file_store()?.get(cluster_id)
    }
    #[cfg(not(target_os = "macos"))]
    {
        os_keyring::load(cluster_id)
    }
}

pub fn delete_sasl_password(cluster_id: &str) -> Result<(), String> {
    #[cfg(target_os = "macos")]
    {
        platform_file_store()?.delete(cluster_id)
    }
    #[cfg(not(target_os = "macos"))]
    {
        os_keyring::delete(cluster_id)
    }
}

#[cfg(target_os = "macos")]
fn platform_file_store() -> Result<SecretFileStore, String> {
    Ok(SecretFileStore::new(
        crate::config::config_dir()?.join(SECRETS_DIR),
    ))
}

/// AES-256-GCM encrypted file store. Used on macOS at runtime and by tests on
/// every platform.
pub struct SecretFileStore {
    dir: PathBuf,
}

impl SecretFileStore {
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self { dir: dir.into() }
    }

    /// Read a password. `Ok(None)` means no entry for `cluster_id`.
    pub fn get(&self, cluster_id: &str) -> Result<Option<String>, String> {
        let _guard = lock_files();
        let map = self.read_map_unlocked()?;
        Ok(map.get(cluster_id).cloned())
    }

    /// Create or replace the password for `cluster_id`.
    pub fn set(&self, cluster_id: &str, password: &str) -> Result<(), String> {
        let _guard = lock_files();
        let mut map = self.read_map_unlocked()?;
        map.insert(cluster_id.to_string(), password.to_string());
        self.write_map_unlocked(&map)
    }

    /// Remove the password for `cluster_id`. Missing entries are not an error.
    pub fn delete(&self, cluster_id: &str) -> Result<(), String> {
        let _guard = lock_files();
        let mut map = self.read_map_unlocked()?;
        if map.remove(cluster_id).is_some() {
            self.write_map_unlocked(&map)?;
        }
        Ok(())
    }

    fn read_map_unlocked(&self) -> Result<BTreeMap<String, String>, String> {
        let path = self.dir.join(DATA_FILE);
        let bytes = match fs::read(&path) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(BTreeMap::new()),
            Err(e) => {
                return Err(format!(
                    "[SECRETS] failed to read {}: {e}",
                    path.display()
                ))
            }
        };
        if bytes.is_empty() {
            return Ok(BTreeMap::new());
        }
        let key = self.read_key()?;
        let plaintext = decrypt(&key, &bytes, &path)?;
        serde_json::from_slice(&plaintext)
            .map_err(|e| format!("[SECRETS] {} is not valid JSON: {e}", path.display()))
    }

    fn write_map_unlocked(&self, map: &BTreeMap<String, String>) -> Result<(), String> {
        let plaintext = serde_json::to_vec(map)
            .map_err(|e| format!("[SECRETS] failed to encode secrets: {e}"))?;
        let key = self.load_or_create_key()?;
        let encrypted = encrypt(&key, &plaintext)?;
        write_private(&self.dir.join(DATA_FILE), &encrypted)
    }

    /// Read an existing key. Never creates one: a missing key while data exists
    /// must be reported instead of generating a key that cannot decrypt the data.
    fn read_key(&self) -> Result<[u8; 32], String> {
        let path = self.dir.join(KEY_FILE);
        let bytes = fs::read(&path).map_err(|e| {
            if e.kind() == std::io::ErrorKind::NotFound {
                format!(
                    "[SECRETS] secret key file {} is missing; cannot decrypt existing secrets",
                    path.display()
                )
            } else {
                format!(
                    "[SECRETS] failed to read secret key file {}: {e}",
                    path.display()
                )
            }
        })?;
        parse_key(&path, &bytes)
    }

    fn load_or_create_key(&self) -> Result<[u8; 32], String> {
        let path = self.dir.join(KEY_FILE);
        match fs::read(&path) {
            Ok(bytes) => parse_key(&path, &bytes),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                fs::create_dir_all(&self.dir).map_err(|e| {
                    format!(
                        "[SECRETS] failed to create secret directory {}: {e}",
                        self.dir.display()
                    )
                })?;
                let mut key = [0u8; 32];
                let mut rng = OsRng;
                rng.fill_bytes(&mut key);
                write_private(&path, &key)?;
                Ok(key)
            }
            Err(e) => Err(format!(
                "[SECRETS] failed to read secret key file {}: {e}",
                path.display()
            )),
        }
    }
}

#[cfg(not(target_os = "macos"))]
mod os_keyring {
    use super::KEYRING_SERVICE;

    pub fn save(cluster_id: &str, password: &str) -> Result<(), String> {
        let entry = keyring::Entry::new(KEYRING_SERVICE, cluster_id)
            .map_err(|e| format!("[CONFIG] keyring entry: {e}"))?;
        entry
            .set_password(password)
            .map_err(|e| format!("[CONFIG] keyring set_password: {e}"))
    }

    pub fn load(cluster_id: &str) -> Result<Option<String>, String> {
        let entry = keyring::Entry::new(KEYRING_SERVICE, cluster_id)
            .map_err(|e| format!("[CONFIG] keyring entry: {e}"))?;
        match entry.get_password() {
            Ok(p) => Ok(Some(p)),
            Err(keyring::Error::NoEntry) => Ok(None),
            Err(e) => Err(format!("[CONFIG] keyring get_password: {e}")),
        }
    }

    pub fn delete(cluster_id: &str) -> Result<(), String> {
        let entry = keyring::Entry::new(KEYRING_SERVICE, cluster_id)
            .map_err(|e| format!("[CONFIG] keyring entry: {e}"))?;
        match entry.delete_credential() {
            Ok(_) => Ok(()),
            Err(keyring::Error::NoEntry) => Ok(()),
            Err(e) => Err(format!("[CONFIG] keyring delete: {e}")),
        }
    }
}

fn lock_files() -> std::sync::MutexGuard<'static, ()> {
    FILE_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn parse_key(path: &Path, bytes: &[u8]) -> Result<[u8; 32], String> {
    if bytes.len() != 32 {
        return Err(format!(
            "[SECRETS] secret key file {} is corrupt (expected 32 bytes, found {})",
            path.display(),
            bytes.len()
        ));
    }
    let mut key = [0u8; 32];
    key.copy_from_slice(bytes);
    Ok(key)
}

fn encrypt(key: &[u8; 32], plaintext: &[u8]) -> Result<Vec<u8>, String> {
    let cipher =
        Aes256Gcm::new_from_slice(key).map_err(|e| format!("[SECRETS] invalid AES key: {e}"))?;
    let mut nonce = [0u8; 12];
    let mut rng = OsRng;
    rng.fill_bytes(&mut nonce);
    let ciphertext = cipher
        .encrypt(Nonce::from_slice(&nonce), plaintext)
        .map_err(|e| format!("[SECRETS] encryption failed: {e}"))?;

    let mut out = Vec::with_capacity(MAGIC.len() + nonce.len() + ciphertext.len());
    out.extend_from_slice(MAGIC);
    out.extend_from_slice(&nonce);
    out.extend_from_slice(&ciphertext);
    Ok(out)
}

fn decrypt(key: &[u8; 32], bytes: &[u8], path: &Path) -> Result<Vec<u8>, String> {
    if !bytes.starts_with(MAGIC) {
        return Err(format!(
            "[SECRETS] {} has an unknown format (magic mismatch)",
            path.display()
        ));
    }
    let rest = &bytes[MAGIC.len()..];
    if rest.len() < 12 + 16 {
        return Err(format!("[SECRETS] {} is truncated", path.display()));
    }
    let (nonce, ciphertext) = rest.split_at(12);
    let cipher =
        Aes256Gcm::new_from_slice(key).map_err(|e| format!("[SECRETS] invalid AES key: {e}"))?;
    cipher.decrypt(Nonce::from_slice(nonce), ciphertext).map_err(|_| {
        format!(
            "[SECRETS] {} could not be decrypted (key file changed or data corrupted)",
            path.display()
        )
    })
}

/// Write a file atomically with owner-only permissions (0600 on unix).
fn write_private(path: &Path, bytes: &[u8]) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|e| {
            format!(
                "[SECRETS] failed to create directory {}: {e}",
                parent.display()
            )
        })?;
    }

    let tmp = temp_path(path);
    // Remove any stale temp file so `mode(0o600)` applies to a fresh inode.
    let _ = fs::remove_file(&tmp);

    #[cfg(unix)]
    {
        use std::io::Write;
        use std::os::unix::fs::OpenOptionsExt;

        let mut file = fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(&tmp)
            .map_err(|e| format!("[SECRETS] failed to write {}: {e}", tmp.display()))?;
        file.write_all(bytes)
            .and_then(|_| file.sync_all())
            .map_err(|e| format!("[SECRETS] failed to write {}: {e}", tmp.display()))?;
        drop(file);
        fs::rename(&tmp, path).map_err(|e| {
            let _ = fs::remove_file(&tmp);
            format!("[SECRETS] failed to replace {}: {e}", path.display())
        })?;
        Ok(())
    }

    #[cfg(not(unix))]
    {
        fs::write(&tmp, bytes)
            .map_err(|e| format!("[SECRETS] failed to write {}: {e}", tmp.display()))?;
        if path.exists() {
            let _ = fs::remove_file(path);
        }
        fs::rename(&tmp, path).map_err(|e| {
            let _ = fs::remove_file(&tmp);
            format!("[SECRETS] failed to replace {}: {e}", path.display())
        })?;
        Ok(())
    }
}

fn temp_path(path: &Path) -> PathBuf {
    let name = path
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_else(|| "secrets.tmp".to_string());
    path.with_file_name(format!(".{name}.tmp"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn file_store(dir: &Path) -> SecretFileStore {
        SecretFileStore::new(dir)
    }

    #[test]
    fn platform_default_backend_is_encrypted_file_only_on_macos() {
        let expected = if cfg!(target_os = "macos") {
            SecretBackend::EncryptedFile
        } else {
            SecretBackend::OsKeyring
        };
        assert_eq!(platform_backend(), expected);
    }

    #[test]
    fn file_store_round_trips_passwords() {
        let dir = tempfile::tempdir().expect("temp dir");
        let store = file_store(dir.path());

        assert_eq!(store.get("cluster-a").expect("get"), None);

        store.set("cluster-a", "hunter2").expect("set");
        store.set("cluster-b", "other").expect("set other");

        assert_eq!(
            store.get("cluster-a").expect("get").as_deref(),
            Some("hunter2")
        );
        assert_eq!(
            store.get("cluster-b").expect("get").as_deref(),
            Some("other")
        );

        // A fresh instance must see the persisted values.
        let reopened = file_store(dir.path());
        assert_eq!(
            reopened.get("cluster-a").expect("get").as_deref(),
            Some("hunter2")
        );

        // Neither the key file nor the data file may contain plaintext secrets.
        let key = fs::read(dir.path().join(KEY_FILE)).expect("read key file");
        assert_eq!(key.len(), 32);
        let raw = fs::read(dir.path().join(DATA_FILE)).expect("read data file");
        assert!(raw.starts_with(MAGIC));
        let text = String::from_utf8_lossy(&raw);
        assert!(!text.contains("hunter2"));
        assert!(!text.contains("other"));

        reopened.delete("cluster-a").expect("delete");
        assert_eq!(reopened.get("cluster-a").expect("get"), None);
        assert_eq!(
            reopened.get("cluster-b").expect("get").as_deref(),
            Some("other")
        );

        // Deleting a missing entry is a no-op.
        reopened.delete("missing").expect("delete missing");
    }

    #[cfg(unix)]
    #[test]
    fn secret_files_are_owner_only() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().expect("temp dir");
        let store = file_store(dir.path());
        store.set("cluster-a", "hunter2").expect("set");

        for name in [KEY_FILE, DATA_FILE] {
            let mode = fs::metadata(dir.path().join(name))
                .expect("metadata")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600, "{name} must be 0600, was {mode:o}");
        }
    }

    #[test]
    fn corrupt_key_file_is_reported() {
        let dir = tempfile::tempdir().expect("temp dir");
        fs::write(dir.path().join(KEY_FILE), b"short").expect("write key");
        let store = file_store(dir.path());

        let error = store.set("cluster-a", "hunter2").expect_err("must fail");
        assert!(error.contains("corrupt"), "unexpected error: {error}");
    }

    #[test]
    fn missing_key_with_existing_data_is_reported_without_overwriting() {
        let dir = tempfile::tempdir().expect("temp dir");
        let store = file_store(dir.path());
        store.set("cluster-a", "hunter2").expect("set");
        fs::remove_file(dir.path().join(KEY_FILE)).expect("remove key");
        let before = fs::read(dir.path().join(DATA_FILE)).expect("read data");

        let error = store.get("cluster-a").expect_err("must fail");
        assert!(error.contains("missing"), "unexpected error: {error}");

        // A write must also fail rather than create a new key and orphan the data.
        let error = store.set("cluster-b", "other").expect_err("must fail");
        assert!(error.contains("missing"), "unexpected error: {error}");
        assert!(!dir.path().join(KEY_FILE).exists());
        assert_eq!(
            fs::read(dir.path().join(DATA_FILE)).expect("read data"),
            before
        );
    }

    #[test]
    fn corrupt_data_file_is_reported() {
        let dir = tempfile::tempdir().expect("temp dir");
        let store = file_store(dir.path());
        store.set("cluster-a", "hunter2").expect("set");
        fs::write(dir.path().join(DATA_FILE), b"garbage").expect("corrupt data");

        let error = store.get("cluster-a").expect_err("must fail");
        assert!(
            error.contains("magic mismatch") || error.contains("could not be decrypted"),
            "unexpected error: {error}"
        );
    }

    #[test]
    fn decryption_failure_with_wrong_key_is_reported() {
        let dir = tempfile::tempdir().expect("temp dir");
        let store = file_store(dir.path());
        store.set("cluster-a", "hunter2").expect("set");
        // Replace the key with another valid 32-byte key.
        fs::write(dir.path().join(KEY_FILE), [0x42u8; 32]).expect("replace key");
        let before = fs::read(dir.path().join(DATA_FILE)).expect("read data");

        let error = store.get("cluster-a").expect_err("must fail");
        assert!(
            error.contains("could not be decrypted"),
            "unexpected error: {error}"
        );
        // A failed read must not rewrite or discard the existing data file.
        assert_eq!(
            fs::read(dir.path().join(DATA_FILE)).expect("read data"),
            before
        );
    }
}
