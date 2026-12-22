//! Where the account proxy gets each pool member's credential (spec 7.7).
//!
//! Credentials stay in memory, inside [`SecretString`]s that zeroize on drop.
//! A source only reads: it never writes a login store, never refreshes a
//! token and never changes login state.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

use rookery_core::domain::provider::HarnessKind;
use rookery_core::ids::ProfileName;
use rookery_core::timestamp::Timestamp;

use super::{ProxyError, SecretString};

/// A credential must stay valid at least this long past `now` to be used.
pub const EXPIRY_MARGIN: Duration = Duration::from_secs(60);

/// Largest login store file a source reads.
const MAX_STORE_BYTES: u64 = 64 * 1024;

/// How the upstream expects the credential.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CredentialHeader {
    /// `Authorization: Bearer <secret>` (OAuth access tokens, OpenAI keys).
    Bearer,
    /// `x-api-key: <secret>` (Anthropic API keys).
    ApiKey,
}

/// One member's credential, held in memory only.
pub struct LoadedCredential {
    secret: SecretString,
    /// When the credential stops working; `None` for a credential with no
    /// expiry (an API key).
    pub expires_at: Option<Timestamp>,
    /// Header that carries it upstream.
    pub header: CredentialHeader,
}

impl LoadedCredential {
    /// Wrap a credential.
    pub fn new(
        secret: SecretString,
        expires_at: Option<Timestamp>,
        header: CredentialHeader,
    ) -> Self {
        Self {
            secret,
            expires_at,
            header,
        }
    }

    /// The secret, for the one upstream header that carries it.
    pub fn secret(&self) -> &SecretString {
        &self.secret
    }

    /// Usable now: no expiry, or `expires_at > now + 60 s`.
    pub fn is_valid_at(&self, now: Timestamp) -> bool {
        self.expires_at.is_none_or(|t| t > now.add(EXPIRY_MARGIN))
    }
}

impl std::fmt::Debug for LoadedCredential {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LoadedCredential")
            .field("secret", &self.secret)
            .field("expires_at", &self.expires_at)
            .field("header", &self.header)
            .finish()
    }
}

/// Loads a pool member's credential.
pub trait CredentialSource: Send + Sync {
    /// The member's current credential. Errors never carry credential text.
    fn load(&self, profile: &ProfileName) -> Result<LoadedCredential, ProxyError>;
}

/// Reads each member's credential from its own harness login store, read-only
/// (spec 7.7). Live gate unverified: the paths and formats below come from
/// public documentation and are recorded in `docs/contracts/account-proxy.md`;
/// they were not checked against a real login store.
///
/// - Claude Code: `<dir>/.credentials.json` (documented for Linux, under
///   `CLAUDE_CONFIG_DIR`), field `claudeAiOauth.accessToken` with
///   `claudeAiOauth.expiresAt` in Unix milliseconds. A store without a
///   readable expiry is refused: an OAuth token of unknown lifetime might
///   need a refresh, which the proxy never does. macOS keychain logins are
///   not readable here and are refused.
/// - Codex: `<dir>/auth.json` (documented `cli_auth_credentials_store =
///   "file"`, under `CODEX_HOME`): an `OPENAI_API_KEY` string is used as a
///   bearer key with no expiry. ChatGPT tokens carry no documented expiry
///   field, so they are refused (tier 2 applies). Keyring stores are refused.
#[derive(Debug, Clone, Default)]
pub struct LoginStoreSource {
    stores: BTreeMap<ProfileName, (HarnessKind, PathBuf)>,
}

impl LoginStoreSource {
    /// `stores` maps each member to its harness and configuration directory.
    pub fn new(stores: BTreeMap<ProfileName, (HarnessKind, PathBuf)>) -> Self {
        Self { stores }
    }

    fn read_json(path: PathBuf, profile: &ProfileName) -> Result<serde_json::Value, ProxyError> {
        use std::io::Read;
        let unavailable = || ProxyError::CredentialUnavailable(profile.clone());
        let file = std::fs::File::open(&path).map_err(|_| unavailable())?;
        let mut buf = Vec::new();
        file.take(MAX_STORE_BYTES + 1)
            .read_to_end(&mut buf)
            .map_err(|_| unavailable())?;
        let parsed = if buf.len() as u64 > MAX_STORE_BYTES {
            Err(unavailable())
        } else {
            serde_json::from_slice(&buf).map_err(|_| unavailable())
        };
        zeroize::Zeroize::zeroize(&mut buf);
        parsed
    }
}

impl CredentialSource for LoginStoreSource {
    fn load(&self, profile: &ProfileName) -> Result<LoadedCredential, ProxyError> {
        let unavailable = || ProxyError::CredentialUnavailable(profile.clone());
        let (harness, dir) = self.stores.get(profile).ok_or_else(unavailable)?;
        match harness {
            HarnessKind::ClaudeCode => {
                let v = Self::read_json(dir.join(".credentials.json"), profile)?;
                let oauth = &v["claudeAiOauth"];
                let token = oauth["accessToken"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .ok_or_else(unavailable)?;
                let expires = oauth["expiresAt"]
                    .as_i64()
                    .and_then(Timestamp::from_unix_millis)
                    .ok_or_else(unavailable)?;
                Ok(LoadedCredential::new(
                    SecretString::new(token.to_owned()),
                    Some(expires),
                    CredentialHeader::Bearer,
                ))
            }
            HarnessKind::Codex => {
                let v = Self::read_json(dir.join("auth.json"), profile)?;
                let key = v["OPENAI_API_KEY"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .ok_or_else(unavailable)?;
                Ok(LoadedCredential::new(
                    SecretString::new(key.to_owned()),
                    None,
                    CredentialHeader::Bearer,
                ))
            }
            _ => Err(unavailable()),
        }
    }
}

/// Test double: credentials from memory, plus a panic switch for the
/// panic-path tests. Test seams only.
#[cfg(any(test, feature = "test-seams"))]
#[derive(Debug, Default)]
pub struct FakeCredentialSource {
    entries: std::sync::Mutex<BTreeMap<ProfileName, (String, Option<Timestamp>)>>,
    panic: std::sync::atomic::AtomicBool,
    loads: std::sync::atomic::AtomicU64,
}

#[cfg(any(test, feature = "test-seams"))]
impl FakeCredentialSource {
    /// An empty source.
    pub fn new() -> Self {
        Self::default()
    }

    /// Set a member's bearer credential and expiry.
    pub fn set(&self, profile: &ProfileName, secret: &str, expires_at: Option<Timestamp>) {
        self.entries
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(profile.clone(), (secret.to_owned(), expires_at));
    }

    /// Make every later `load` panic.
    pub fn panic_on_load(&self, on: bool) {
        self.panic.store(on, std::sync::atomic::Ordering::SeqCst);
    }

    /// Number of `load` calls so far.
    pub fn loads(&self) -> u64 {
        self.loads.load(std::sync::atomic::Ordering::SeqCst)
    }
}

#[cfg(any(test, feature = "test-seams"))]
impl CredentialSource for FakeCredentialSource {
    fn load(&self, profile: &ProfileName) -> Result<LoadedCredential, ProxyError> {
        self.loads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if self.panic.load(std::sync::atomic::Ordering::SeqCst) {
            panic!("fake credential source panicked");
        }
        let entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        let (secret, expires_at) = entries
            .get(profile)
            .ok_or_else(|| ProxyError::CredentialUnavailable(profile.clone()))?;
        Ok(LoadedCredential::new(
            SecretString::new(secret.clone()),
            *expires_at,
            CredentialHeader::Bearer,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn p(s: &str) -> ProfileName {
        ProfileName::new(s).unwrap()
    }

    #[test]
    fn expiry_needs_a_sixty_second_margin() {
        let now = Timestamp::from_unix_millis(1_000_000_000_000).unwrap();
        let cred = |secs| {
            LoadedCredential::new(
                SecretString::new("x".into()),
                Some(now.add(Duration::from_secs(secs))),
                CredentialHeader::Bearer,
            )
        };
        assert!(!cred(60).is_valid_at(now));
        assert!(cred(61).is_valid_at(now));
        let key = LoadedCredential::new(
            SecretString::new("x".into()),
            None,
            CredentialHeader::ApiKey,
        );
        assert!(key.is_valid_at(now));
    }

    #[test]
    fn login_store_reads_documented_shapes_and_refuses_the_rest() {
        let dir = tempfile::tempdir().unwrap();
        let claude = dir.path().join("claude");
        let codex = dir.path().join("codex");
        let codex_oauth = dir.path().join("codex-oauth");
        for d in [&claude, &codex, &codex_oauth] {
            std::fs::create_dir_all(d).unwrap();
        }
        std::fs::write(
            claude.join(".credentials.json"),
            r#"{"claudeAiOauth":{"accessToken":"fake-claude-token","refreshToken":"fake-refresh","expiresAt":4102444800000}}"#,
        )
        .unwrap();
        std::fs::write(
            codex.join("auth.json"),
            r#"{"OPENAI_API_KEY":"fake-codex-key"}"#,
        )
        .unwrap();
        std::fs::write(
            codex_oauth.join("auth.json"),
            r#"{"OPENAI_API_KEY":null,"tokens":{"access_token":"fake-access"}}"#,
        )
        .unwrap();
        let before = std::fs::read(claude.join(".credentials.json")).unwrap();
        let src = LoginStoreSource::new(BTreeMap::from([
            (p("a"), (HarnessKind::ClaudeCode, claude.clone())),
            (p("b"), (HarnessKind::Codex, codex)),
            (p("c"), (HarnessKind::Codex, codex_oauth)),
            (p("d"), (HarnessKind::Antigravity, dir.path().into())),
        ]));
        let a = src.load(&p("a")).unwrap();
        assert_eq!(a.secret().expose(), "fake-claude-token");
        assert_eq!(a.header, CredentialHeader::Bearer);
        assert!(a.expires_at.is_some());
        assert_eq!(
            src.load(&p("b")).unwrap().secret().expose(),
            "fake-codex-key"
        );
        assert!(src.load(&p("c")).is_err());
        assert!(src.load(&p("d")).is_err());
        assert!(src.load(&p("missing")).is_err());
        // Read-only: the store is unchanged.
        assert_eq!(
            std::fs::read(claude.join(".credentials.json")).unwrap(),
            before
        );
        let e = src.load(&p("c")).unwrap_err().to_string();
        assert!(!e.contains("fake-access"));
    }
}
