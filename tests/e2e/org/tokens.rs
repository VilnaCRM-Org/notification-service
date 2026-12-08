//! The tokens of the principals, minted per scenario by the credentials script (story 3.2a, ADR 0033 D8).
//!
//! `scripts/e2e-org-credentials.sh token <principal>` signs one RS256 token that lives ten minutes. The gateway closes
//! a stream at the expiry of its token, so a scenario starts with tokens that are at most two minutes old
//! ([`MAX_AGE_AT_START`]) and a scenario that runs longer mints them again. The harness never captures the standard
//! error of the script away: under `CI` the script writes `::add-mask::<token>` there, and that line must reach the
//! runner of the job to mask the token in its log ([`StderrSink`]).

use std::fmt;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use serde_json::Value;
use tokio::process::Command;

/// The lifetime that the script gives a token; the gateway refuses more than 900 s.
pub(crate) const LIFETIME: Duration = Duration::from_secs(600);
/// The oldest token (by its `iat`) that a scenario may start with.
pub(crate) const MAX_AGE_AT_START: Duration = Duration::from_secs(120);
/// What must remain of the lifetime when the last deadline of a scenario has run out.
pub(crate) const MARGIN: Duration = Duration::from_secs(120);
/// The longest time that the script may take for one token.
const SCRIPT_LIMIT: Duration = Duration::from_secs(30);

/// A subject of the suite.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Principal {
    /// User A, a `ROLE_USER` with the subscriber role.
    UserA,
    /// User B, the other user with the subscriber role.
    UserB,
    /// User C, the user whose session scenario 6 revokes: no other scenario uses it.
    UserC,
    /// The administrator `org-admin`, a service principal that seeds the gateway.
    Administrator,
    /// The operator `org-operator`, a service principal with the operator role.
    Operator,
    /// A service principal that holds no role.
    Nobody,
}

impl Principal {
    /// Every principal, in the order in which the tokens are minted.
    pub(crate) const ALL: [Self; 6] = [
        Self::UserA,
        Self::UserB,
        Self::UserC,
        Self::Administrator,
        Self::Operator,
        Self::Nobody,
    ];

    /// The name that the script knows the principal by.
    pub(crate) const fn script_name(self) -> &'static str {
        match self {
            Self::UserA => "user-a",
            Self::UserB => "user-b",
            Self::UserC => "user-c",
            Self::Administrator => "org-admin",
            Self::Operator => "org-operator",
            Self::Nobody => "org-nobody",
        }
    }
}

/// One signed token and the second it was issued at.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct Token {
    value: String,
    issued_at: u64,
}

impl fmt::Debug for Token {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Token")
            .field("value", &"[redacted]")
            .field("issued_at", &self.issued_at)
            .finish()
    }
}

impl Token {
    /// The token as a bearer credential.
    pub(crate) fn as_str(&self) -> &str {
        &self.value
    }

    /// The `iat` claim, in seconds since the epoch.
    pub(crate) const fn issued_at(&self) -> u64 {
        self.issued_at
    }

    /// Reads the claims of `value`, a compact JWS; the signature is not checked (the gateway does that).
    pub(crate) fn parse(value: &str) -> Result<Self, String> {
        let payload = value
            .split('.')
            .nth(1)
            .ok_or("the token has no payload part")?;
        let bytes = base64url_decode(payload)?;
        let claims: Value = serde_json::from_slice(&bytes)
            .map_err(|error| format!("the payload is not JSON: {error}"))?;
        let issued_at = claims
            .get("iat")
            .and_then(Value::as_u64)
            .ok_or("the payload has no numeric `iat`")?;
        Ok(Self {
            value: value.to_owned(),
            issued_at,
        })
    }

    /// Whether the token is at most [`MAX_AGE_AT_START`] old at `now` (seconds since the epoch); a token issued in
    /// the future is not.
    pub(crate) const fn is_fresh(&self, now: u64) -> bool {
        match now.checked_sub(self.issued_at) {
            Some(age) => age < MAX_AGE_AT_START.as_secs(),
            None => false,
        }
    }
}

/// The characters of the base64url alphabet, by value.
const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

/// Decodes unpadded base64url text.
pub(crate) fn base64url_decode(text: &str) -> Result<Vec<u8>, String> {
    let mut bytes = Vec::with_capacity(text.len());
    let mut accumulator: u32 = 0;
    let mut bits: u32 = 0;
    for character in text.bytes() {
        let value = ALPHABET
            .iter()
            .position(|letter| *letter == character)
            .ok_or_else(|| format!("`{}` is not base64url", character.escape_ascii()))?;
        accumulator = ((accumulator << 6) | u32::try_from(value).unwrap_or_default()) & 0x00ff_ffff;
        bits = bits.saturating_add(6);
        if bits >= 8 {
            bits = bits.saturating_sub(8);
            bytes.push(u8::try_from((accumulator >> bits) & 0xff).unwrap_or_default());
        }
    }
    Ok(bytes)
}

/// The time of the harness, in seconds since the epoch.
pub(crate) trait Clock: Sync {
    /// The second that it is now.
    fn unix_seconds(&self) -> u64;
}

/// The wall clock.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct WallClock;

impl Clock for WallClock {
    #[expect(
        clippy::disallowed_methods,
        reason = "the claims of a token are wall-clock seconds, so the harness reads the wall clock here"
    )]
    fn unix_seconds(&self) -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |elapsed| elapsed.as_secs())
    }
}

/// Where the standard error of the script goes: the runner's own standard error by default.
pub(crate) trait StderrSink: Send {
    /// Passes on what the script wrote to its standard error.
    fn forward(&mut self, bytes: &[u8]);
}

/// The standard error of the runner.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct RunnerStderr;

impl StderrSink for RunnerStderr {
    fn forward(&mut self, bytes: &[u8]) {
        use std::io::Write as _;
        let mut stderr = std::io::stderr().lock();
        // A closed standard error leaves nothing to report to.
        drop(stderr.write_all(bytes));
    }
}

/// Why a token could not be minted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TokenError {
    /// The principal, by the name of the script.
    pub(crate) principal: &'static str,
    /// What went wrong; it never holds a token.
    pub(crate) reason: String,
}

impl TokenError {
    /// The component that the report blames: the script is the harness's own.
    pub(crate) const COMPONENT: &'static str = "harness";
}

impl fmt::Display for TokenError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "{}: the token of {} could not be minted: {}",
            Self::COMPONENT,
            self.principal,
            self.reason
        )
    }
}

impl std::error::Error for TokenError {}

/// The script and the run directory that the tokens come from.
#[derive(Debug, Clone)]
pub(crate) struct Credentials {
    script: PathBuf,
    run_dir: PathBuf,
}

impl Credentials {
    /// The tokens of `script` for the run directory `run_dir`.
    pub(crate) fn new(script: &Path, run_dir: &Path) -> Self {
        Self {
            script: script.to_path_buf(),
            run_dir: run_dir.to_path_buf(),
        }
    }

    /// Mints one token. The standard error of the script is passed to `stderr`, whatever the outcome.
    pub(crate) async fn mint(
        &self,
        principal: Principal,
        stderr: &mut dyn StderrSink,
    ) -> Result<Token, TokenError> {
        let fail = |reason: String| TokenError {
            principal: principal.script_name(),
            reason,
        };
        let mut command = Command::new("bash");
        command
            .arg(&self.script)
            .arg("token")
            .arg(principal.script_name())
            .env("ORG_E2E_RUN_DIR", &self.run_dir)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        let output = tokio::time::timeout(SCRIPT_LIMIT, command.output())
            .await
            .map_err(|_elapsed| fail(format!("no end within {SCRIPT_LIMIT:?}")))?
            .map_err(|error| fail(format!("the script did not start: {error}")))?;
        stderr.forward(&output.stderr);
        if !output.status.success() {
            return Err(fail(format!("the script exited with {}", output.status)));
        }
        let text = String::from_utf8(output.stdout)
            .map_err(|_error| fail("the script printed no text".to_owned()))?;
        Token::parse(text.trim()).map_err(fail)
    }
}

/// The tokens of every principal.
#[derive(Debug, Clone)]
pub(crate) struct Tokens {
    tokens: Vec<(Principal, Token)>,
}

impl Tokens {
    /// Mints a token for every principal, and fails on the first that cannot be minted or that is not fresh at the
    /// time of `clock`.
    pub(crate) async fn mint_all(
        credentials: &Credentials,
        clock: &dyn Clock,
        stderr: &mut dyn StderrSink,
    ) -> Result<Self, TokenError> {
        let mut tokens = Vec::with_capacity(Principal::ALL.len());
        for principal in Principal::ALL {
            let token = credentials.mint(principal, stderr).await?;
            if !token.is_fresh(clock.unix_seconds()) {
                return Err(TokenError {
                    principal: principal.script_name(),
                    reason: format!(
                        "the token was issued at {}, which is not within the last {} s",
                        token.issued_at(),
                        MAX_AGE_AT_START.as_secs()
                    ),
                });
            }
            tokens.push((principal, token));
        }
        Ok(Self { tokens })
    }

    /// The token of `principal`.
    pub(crate) fn get(&self, principal: Principal) -> &Token {
        self.tokens
            .iter()
            .find(|(held, _token)| *held == principal)
            .map(|(_held, token)| token)
            .expect("mint_all holds a token for every principal")
    }
}

/// Whether the deadlines of one scenario and the longest wait that it can repeat leave [`MARGIN`] of the lifetime of
/// a token that was fresh at the start (D8).
pub(crate) fn budget_fits(deadlines: Duration, repeatable_wait: Duration) -> bool {
    deadlines.saturating_add(repeatable_wait) < LIFETIME.saturating_sub(MARGIN)
}
