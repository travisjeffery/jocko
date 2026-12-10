use crate::principal::Principal;
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use hmac::{Hmac, Mac};
use pbkdf2::pbkdf2_hmac;
use rand::RngCore;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256, Sha512};
use std::collections::BTreeMap;
use subtle::ConstantTimeEq;
use thiserror::Error;

type HmacSha256 = Hmac<Sha256>;
type HmacSha512 = Hmac<Sha512>;

#[derive(Debug, Error)]
pub enum SaslError {
    #[error("unsupported SASL mechanism: {0}")]
    UnsupportedMechanism(String),
    #[error("authentication failed: {0}")]
    AuthenticationFailed(String),
    #[error("illegal SASL state: {0}")]
    IllegalState(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum SaslMechanism {
    #[serde(alias = "PLAIN")]
    Plain,
    #[serde(alias = "SCRAM-SHA-256", alias = "SCRAM_SHA_256")]
    ScramSha256,
    #[serde(alias = "SCRAM-SHA-512", alias = "SCRAM_SHA_512")]
    ScramSha512,
}

impl SaslMechanism {
    pub fn parse(s: &str) -> Result<Self, SaslError> {
        match s.trim().to_ascii_uppercase().as_str() {
            "PLAIN" => Ok(Self::Plain),
            "SCRAM-SHA-256" => Ok(Self::ScramSha256),
            "SCRAM-SHA-512" => Ok(Self::ScramSha512),
            other => Err(SaslError::UnsupportedMechanism(other.to_string())),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Plain => "PLAIN",
            Self::ScramSha256 => "SCRAM-SHA-256",
            Self::ScramSha512 => "SCRAM-SHA-512",
        }
    }

    /// Kafka wire enum code for `DescribeUserScramCredentials` / `AlterUserScramCredentials`.
    pub fn scram_code(self) -> Option<i8> {
        match self {
            Self::ScramSha256 => Some(1),
            Self::ScramSha512 => Some(2),
            Self::Plain => None,
        }
    }

    pub fn from_scram_code(code: i8) -> Option<Self> {
        match code {
            1 => Some(Self::ScramSha256),
            2 => Some(Self::ScramSha512),
            _ => None,
        }
    }
}

/// RFC 5802 / RFC 7677 SCRAM salted credential material.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScramCredential {
    pub mechanism: SaslMechanism,
    pub iterations: u32,
    pub salt: Vec<u8>,
    pub stored_key: Vec<u8>,
    pub server_key: Vec<u8>,
}

/// Derive RFC 5802 SCRAM `StoredKey` and `ServerKey` from an already PBKDF2-salted password
/// (used by Kafka's `AlterUserScramCredentials` API, KIP-554).
pub fn derive_scram_from_salted_password(
    mechanism: SaslMechanism,
    salted_password: &[u8],
    salt: Vec<u8>,
    iterations: u32,
) -> ScramCredential {
    let client_key = scram_hmac(mechanism, salted_password, b"Client Key");
    let stored_key = scram_hash(mechanism, &client_key);
    let server_key = scram_hmac(mechanism, salted_password, b"Server Key");
    ScramCredential {
        mechanism,
        iterations,
        salt,
        stored_key,
        server_key,
    }
}

/// Derive RFC 5802 SCRAM `StoredKey` and `ServerKey` from a plaintext password and salt.
pub fn derive_scram_credential(
    mechanism: SaslMechanism,
    password: &[u8],
    salt: Vec<u8>,
    iterations: u32,
) -> ScramCredential {
    let iterations = iterations.max(4096);
    match mechanism {
        SaslMechanism::ScramSha512 => {
            let mut salted = [0u8; 64];
            pbkdf2_hmac::<Sha512>(password, &salt, iterations, &mut salted);
            let client_key = hmac_sha512(&salted, b"Client Key");
            let stored_key = Sha512::digest(&client_key).to_vec();
            let server_key = hmac_sha512(&salted, b"Server Key");
            ScramCredential {
                mechanism,
                iterations,
                salt,
                stored_key,
                server_key,
            }
        }
        _ => {
            let mut salted = [0u8; 32];
            pbkdf2_hmac::<Sha256>(password, &salt, iterations, &mut salted);
            let client_key = hmac_sha256(&salted, b"Client Key");
            let stored_key = Sha256::digest(&client_key).to_vec();
            let server_key = hmac_sha256(&salted, b"Server Key");
            ScramCredential {
                mechanism: SaslMechanism::ScramSha256,
                iterations,
                salt,
                stored_key,
                server_key,
            }
        }
    }
}

/// Verify a plaintext password against a stored SCRAM credential in constant time.
pub fn verify_password_against_scram(password: &[u8], cred: &ScramCredential) -> bool {
    let derived =
        derive_scram_credential(cred.mechanism, password, cred.salt.clone(), cred.iterations);
    bool::from(derived.stored_key.ct_eq(&cred.stored_key))
}

pub fn random_salt(len: usize) -> Vec<u8> {
    let mut salt = vec![0u8; len];
    rand::rng().fill_bytes(&mut salt);
    salt
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut mac = <HmacSha256 as Mac>::new_from_slice(key).expect("HMAC accepts any key length");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}

fn hmac_sha512(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut mac = <HmacSha512 as Mac>::new_from_slice(key).expect("HMAC accepts any key length");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}

fn scram_hmac(mechanism: SaslMechanism, key: &[u8], data: &[u8]) -> Vec<u8> {
    match mechanism {
        SaslMechanism::ScramSha512 => hmac_sha512(key, data),
        _ => hmac_sha256(key, data),
    }
}

fn scram_hash(mechanism: SaslMechanism, data: &[u8]) -> Vec<u8> {
    match mechanism {
        SaslMechanism::ScramSha512 => Sha512::digest(data).to_vec(),
        _ => Sha256::digest(data).to_vec(),
    }
}

/// Snapshot of credentials available to SASL authentication.
#[derive(Debug, Clone, Default)]
pub struct CredentialLookup {
    /// Static `username -> password` map from config (also usable for PLAIN or auto-derived SCRAM).
    pub static_users: BTreeMap<String, String>,
    /// Dynamic SCRAM credentials from Raft metadata: `(username, mechanism) -> ScramCredential`.
    pub scram_users: BTreeMap<(String, SaslMechanism), ScramCredential>,
}

impl CredentialLookup {
    pub fn find_scram(&self, username: &str, mechanism: SaslMechanism) -> Option<ScramCredential> {
        if let Some(c) = self.scram_users.get(&(username.to_string(), mechanism)) {
            return Some(c.clone());
        }
        // Derive deterministically from static user config if configured.
        self.static_users.get(username).map(|pw| {
            let salt = Sha256::digest(format!("jocko-static-salt:{username}").as_bytes()).to_vec();
            derive_scram_credential(mechanism, pw.as_bytes(), salt, 4096)
        })
    }

    pub fn verify_plain(&self, username: &str, password: &str) -> bool {
        if let Some(expected) = self.static_users.get(username) {
            return bool::from(expected.as_bytes().ct_eq(password.as_bytes()));
        }
        for mech in [SaslMechanism::ScramSha256, SaslMechanism::ScramSha512] {
            if let Some(cred) = self.scram_users.get(&(username.to_string(), mech))
                && verify_password_against_scram(password.as_bytes(), cred)
            {
                return true;
            }
        }
        false
    }
}

/// Step result of processing a SASL authentication message.
#[derive(Debug, Clone)]
pub enum SaslStepOutput {
    /// More challenge/response messages needed; send `challenge` to client.
    Continue(Vec<u8>),
    /// Authentication succeeded; optionally send `final_response` to client.
    Complete {
        principal: Principal,
        final_response: Vec<u8>,
    },
}

/// Stateful per-connection SASL server handshake session (PLAIN, SCRAM-SHA-256, SCRAM-SHA-512).
#[derive(Debug)]
pub struct SaslServerSession {
    mechanism: SaslMechanism,
    state: SessionState,
}

#[derive(Debug)]
enum SessionState {
    Init,
    ScramAwaitingFinal {
        username: String,
        credential: ScramCredential,
        client_first_bare: String,
        server_first: String,
        combined_nonce: String,
    },
    Done,
}

impl SaslServerSession {
    pub fn new(mechanism: SaslMechanism) -> Self {
        Self {
            mechanism,
            state: SessionState::Init,
        }
    }

    pub fn mechanism(&self) -> SaslMechanism {
        self.mechanism
    }

    pub fn step(
        &mut self,
        client_bytes: &[u8],
        creds: &CredentialLookup,
    ) -> Result<SaslStepOutput, SaslError> {
        match self.mechanism {
            SaslMechanism::Plain => self.step_plain(client_bytes, creds),
            SaslMechanism::ScramSha256 | SaslMechanism::ScramSha512 => {
                self.step_scram(client_bytes, creds)
            }
        }
    }

    fn step_plain(
        &mut self,
        client_bytes: &[u8],
        creds: &CredentialLookup,
    ) -> Result<SaslStepOutput, SaslError> {
        if !matches!(self.state, SessionState::Init) {
            return Err(SaslError::IllegalState("PLAIN already completed".into()));
        }
        // RFC 4616: [authzid] NUL authcid NUL passwd
        let parts: Vec<&[u8]> = client_bytes.split(|&b| b == 0).collect();
        if parts.len() != 3 {
            return Err(SaslError::AuthenticationFailed(
                "malformed SASL/PLAIN token".into(),
            ));
        }
        let authcid = std::str::from_utf8(parts[1])
            .map_err(|_| SaslError::AuthenticationFailed("invalid UTF-8 username".into()))?;
        let passwd = std::str::from_utf8(parts[2])
            .map_err(|_| SaslError::AuthenticationFailed("invalid UTF-8 password".into()))?;
        if authcid.is_empty() || !creds.verify_plain(authcid, passwd) {
            return Err(SaslError::AuthenticationFailed(
                "invalid username or password".into(),
            ));
        }
        self.state = SessionState::Done;
        Ok(SaslStepOutput::Complete {
            principal: Principal::user(authcid),
            final_response: Vec::new(),
        })
    }

    fn step_scram(
        &mut self,
        client_bytes: &[u8],
        creds: &CredentialLookup,
    ) -> Result<SaslStepOutput, SaslError> {
        let msg = std::str::from_utf8(client_bytes)
            .map_err(|_| SaslError::AuthenticationFailed("non-UTF8 SCRAM message".into()))?;

        match &self.state {
            SessionState::Init => {
                // client-first-message = gs2-header client-first-message-bare
                // gs2-header is "<flag>,<authzid>," (first two commas).
                let mut commas = msg.match_indices(',');
                let _first = commas.next().ok_or_else(|| {
                    SaslError::AuthenticationFailed("malformed gs2-header".into())
                })?;
                let (second_idx, _) = commas.next().ok_or_else(|| {
                    SaslError::AuthenticationFailed("malformed gs2-header".into())
                })?;
                let client_first_bare = &msg[second_idx + 1..];

                let mut username = None;
                let mut client_nonce = None;
                for attr in client_first_bare.split(',') {
                    if let Some(u) = attr.strip_prefix("n=") {
                        username = Some(unescape_scram_username(u));
                    } else if let Some(r) = attr.strip_prefix("r=") {
                        client_nonce = Some(r.to_string());
                    }
                }
                let username = username.ok_or_else(|| {
                    SaslError::AuthenticationFailed("missing SCRAM username".into())
                })?;
                let client_nonce = client_nonce.ok_or_else(|| {
                    SaslError::AuthenticationFailed("missing SCRAM client nonce".into())
                })?;

                let credential = creds
                    .find_scram(&username, self.mechanism)
                    .ok_or_else(|| SaslError::AuthenticationFailed("unknown SCRAM user".into()))?;

                let mut nonce_raw = [0u8; 18];
                rand::rng().fill_bytes(&mut nonce_raw);
                let server_nonce = BASE64.encode(nonce_raw);
                let combined_nonce = format!("{client_nonce}{server_nonce}");
                let salt_b64 = BASE64.encode(&credential.salt);
                let server_first = format!(
                    "r={combined_nonce},s={salt_b64},i={}",
                    credential.iterations
                );

                self.state = SessionState::ScramAwaitingFinal {
                    username,
                    credential,
                    client_first_bare: client_first_bare.to_string(),
                    server_first: server_first.clone(),
                    combined_nonce,
                };
                Ok(SaslStepOutput::Continue(server_first.into_bytes()))
            }
            SessionState::ScramAwaitingFinal {
                username,
                credential,
                client_first_bare,
                server_first,
                combined_nonce,
            } => {
                // client-final-message = client-final-message-without-proof "," proof
                let (without_proof, proof_part) = msg
                    .rsplit_once(",p=")
                    .ok_or_else(|| SaslError::AuthenticationFailed("missing SCRAM proof".into()))?;

                let mut msg_nonce = None;
                for attr in without_proof.split(',') {
                    if let Some(r) = attr.strip_prefix("r=") {
                        msg_nonce = Some(r);
                    }
                }
                if msg_nonce != Some(combined_nonce.as_str()) {
                    return Err(SaslError::AuthenticationFailed(
                        "SCRAM nonce mismatch".into(),
                    ));
                }

                let client_proof = BASE64
                    .decode(proof_part)
                    .map_err(|_| SaslError::AuthenticationFailed("invalid proof base64".into()))?;
                let auth_message = format!("{client_first_bare},{server_first},{without_proof}");

                let client_signature = scram_hmac(
                    self.mechanism,
                    &credential.stored_key,
                    auth_message.as_bytes(),
                );
                if client_proof.len() != client_signature.len() {
                    return Err(SaslError::AuthenticationFailed(
                        "SCRAM proof length mismatch".into(),
                    ));
                }

                // Recover ClientKey = ClientProof XOR ClientSignature
                let client_key: Vec<u8> = client_proof
                    .iter()
                    .zip(client_signature.iter())
                    .map(|(a, b)| a ^ b)
                    .collect();
                let computed_stored_key = scram_hash(self.mechanism, &client_key);

                if !bool::from(computed_stored_key.ct_eq(&credential.stored_key)) {
                    return Err(SaslError::AuthenticationFailed(
                        "invalid SCRAM credentials".into(),
                    ));
                }

                let server_signature = scram_hmac(
                    self.mechanism,
                    &credential.server_key,
                    auth_message.as_bytes(),
                );
                let server_final = format!("v={}", BASE64.encode(server_signature));
                let principal = Principal::user(username.clone());
                self.state = SessionState::Done;
                Ok(SaslStepOutput::Complete {
                    principal,
                    final_response: server_final.into_bytes(),
                })
            }
            SessionState::Done => Err(SaslError::IllegalState(
                "SCRAM session already completed".into(),
            )),
        }
    }
}

fn unescape_scram_username(raw: &str) -> String {
    raw.replace("=2C", ",").replace("=3D", "=")
}

fn escape_scram_username(raw: &str) -> String {
    raw.replace('=', "=3D").replace(',', "=2C")
}

/// Stateful client-side SASL handshake session (PLAIN, SCRAM-SHA-256, SCRAM-SHA-512)
/// used for inter-broker replication and control RPCs on SASL-enabled listeners.
pub struct SaslClientSession {
    mechanism: SaslMechanism,
    username: String,
    password: String,
    state: ClientSessionState,
}

#[derive(Debug)]
enum ClientSessionState {
    Init,
    ScramAwaitingServerFirst {
        client_nonce: String,
        client_first_bare: String,
    },
    ScramAwaitingServerFinal {
        expected_server_sig: Vec<u8>,
    },
    Done,
}

impl SaslClientSession {
    pub fn new(mechanism: SaslMechanism, username: String, password: String) -> Self {
        Self {
            mechanism,
            username,
            password,
            state: ClientSessionState::Init,
        }
    }

    pub fn mechanism(&self) -> SaslMechanism {
        self.mechanism
    }

    /// Generate the initial client SASL message to send in the first `SaslAuthenticate` request.
    pub fn initial_response(&mut self) -> Result<Vec<u8>, SaslError> {
        if !matches!(self.state, ClientSessionState::Init) {
            return Err(SaslError::IllegalState(
                "SASL client already initialized".into(),
            ));
        }
        match self.mechanism {
            SaslMechanism::Plain => {
                self.state = ClientSessionState::Done;
                let mut buf = Vec::with_capacity(2 + self.username.len() + self.password.len());
                buf.push(0);
                buf.extend_from_slice(self.username.as_bytes());
                buf.push(0);
                buf.extend_from_slice(self.password.as_bytes());
                Ok(buf)
            }
            SaslMechanism::ScramSha256 | SaslMechanism::ScramSha512 => {
                let mut raw = [0u8; 18];
                rand::rng().fill_bytes(&mut raw);
                let client_nonce = BASE64.encode(raw);
                let client_first_bare = format!(
                    "n={},r={client_nonce}",
                    escape_scram_username(&self.username)
                );
                let client_first = format!("n,,{client_first_bare}");
                self.state = ClientSessionState::ScramAwaitingServerFirst {
                    client_nonce,
                    client_first_bare,
                };
                Ok(client_first.into_bytes())
            }
        }
    }

    /// Process a server challenge from `SaslAuthenticateResponse`.
    /// Returns `Ok(Some(bytes))` if another `SaslAuthenticate` round-trip is required,
    /// or `Ok(None)` when authentication is complete.
    pub fn step(&mut self, server_bytes: &[u8]) -> Result<Option<Vec<u8>>, SaslError> {
        match &self.state {
            ClientSessionState::Done => Ok(None),
            ClientSessionState::Init => Err(SaslError::IllegalState(
                "initial_response not called yet".into(),
            )),
            ClientSessionState::ScramAwaitingServerFirst {
                client_nonce,
                client_first_bare,
            } => {
                let server_first = std::str::from_utf8(server_bytes).map_err(|_| {
                    SaslError::AuthenticationFailed("non-UTF8 SCRAM server-first".into())
                })?;
                let mut combined_nonce = None;
                let mut salt_b64 = None;
                let mut iterations = None;
                for attr in server_first.split(',') {
                    if let Some(r) = attr.strip_prefix("r=") {
                        combined_nonce = Some(r);
                    } else if let Some(s) = attr.strip_prefix("s=") {
                        salt_b64 = Some(s);
                    } else if let Some(i) = attr.strip_prefix("i=") {
                        iterations = i.parse::<u32>().ok();
                    }
                }
                let combined_nonce = combined_nonce.ok_or_else(|| {
                    SaslError::AuthenticationFailed("missing SCRAM server nonce".into())
                })?;
                if !combined_nonce.starts_with(client_nonce.as_str())
                    || combined_nonce.len() == client_nonce.len()
                {
                    return Err(SaslError::AuthenticationFailed(
                        "SCRAM server nonce does not extend client nonce".into(),
                    ));
                }
                let salt = BASE64
                    .decode(salt_b64.ok_or_else(|| {
                        SaslError::AuthenticationFailed("missing SCRAM salt".into())
                    })?)
                    .map_err(|_| SaslError::AuthenticationFailed("invalid SCRAM salt".into()))?;
                // Bound peer-selected work and require the Kafka SCRAM minimum.
                let iterations = iterations
                    .filter(|i| (4096..=65_536).contains(i))
                    .ok_or_else(|| {
                        SaslError::AuthenticationFailed(
                            "SCRAM iterations outside supported range".into(),
                        )
                    })?;

                let salted_pw: Vec<u8> = match self.mechanism {
                    SaslMechanism::ScramSha512 => {
                        let mut out = vec![0u8; 64];
                        pbkdf2_hmac::<Sha512>(
                            self.password.as_bytes(),
                            &salt,
                            iterations,
                            &mut out,
                        );
                        out
                    }
                    _ => {
                        let mut out = vec![0u8; 32];
                        pbkdf2_hmac::<Sha256>(
                            self.password.as_bytes(),
                            &salt,
                            iterations,
                            &mut out,
                        );
                        out
                    }
                };
                let client_key = scram_hmac(self.mechanism, &salted_pw, b"Client Key");
                let stored_key = scram_hash(self.mechanism, &client_key);
                let server_key = scram_hmac(self.mechanism, &salted_pw, b"Server Key");

                let without_proof = format!("c=biws,r={combined_nonce}");
                let auth_msg = format!("{client_first_bare},{server_first},{without_proof}");
                let client_sig = scram_hmac(self.mechanism, &stored_key, auth_msg.as_bytes());
                let proof: Vec<u8> = client_key
                    .iter()
                    .zip(client_sig.iter())
                    .map(|(a, b)| a ^ b)
                    .collect();
                let expected_server_sig =
                    scram_hmac(self.mechanism, &server_key, auth_msg.as_bytes());

                let client_final = format!("{without_proof},p={}", BASE64.encode(proof));
                self.state = ClientSessionState::ScramAwaitingServerFinal {
                    expected_server_sig,
                };
                Ok(Some(client_final.into_bytes()))
            }
            ClientSessionState::ScramAwaitingServerFinal {
                expected_server_sig,
            } => {
                let server_final = std::str::from_utf8(server_bytes).map_err(|_| {
                    SaslError::AuthenticationFailed("non-UTF8 SCRAM server-final".into())
                })?;
                let sig_b64 = server_final.strip_prefix("v=").ok_or_else(|| {
                    SaslError::AuthenticationFailed("missing SCRAM server signature".into())
                })?;
                let sig = BASE64.decode(sig_b64).map_err(|_| {
                    SaslError::AuthenticationFailed("invalid SCRAM server signature".into())
                })?;
                if !bool::from(sig.ct_eq(expected_server_sig)) {
                    return Err(SaslError::AuthenticationFailed(
                        "SCRAM server signature mismatch".into(),
                    ));
                }
                self.state = ClientSessionState::Done;
                Ok(None)
            }
        }
    }
}
