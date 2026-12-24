use std::fmt;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use aes_gcm::aead::{Aead, KeyInit, Payload};
use aes_gcm::{Aes256Gcm, Nonce};
use base64::{engine::general_purpose::STANDARD, Engine};
use hmac::{Hmac, Mac};
use serde::Serialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::{Error, Result};

/// What the holder of an access token can see and control.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Scope {
    /// Only the runs they start. For people who are signed in to your app.
    OwnRuns,
    /// Every run of the workflow. Only for your own servers and dashboards.
    AllRuns,
}

/// Signs a one-time access token, for an app or a page that connects by itself. **Keep the
/// secret on your server**: anybody can read what's inside an app.
///
/// `lifetime` is one second to one hour.
pub fn create_access_token(public_token: &str, secret: &str, lifetime: Duration, scope: Scope) -> Result<String> {
    sign(public_token, secret, lifetime, if scope == Scope::OwnRuns { "own" } else { "" })
}

/// What one visitor's browser or app needs to start one run. See [`visitor_access`].
#[derive(Clone, PartialEq, Serialize)]
pub struct VisitorAccess {
    /// Where to connect.
    pub url: String,
    /// The access token. It works once.
    pub token: String,
    /// The inputs to start the run with. The visitor can't read or change them.
    pub inputs: Value,
}

impl fmt::Debug for VisitorAccess {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VisitorAccess").field("url", &self.url).finish_non_exhaustive()
        // Never the token.
    }
}

/// Lets somebody you don't know start one run, with inputs you choose here. They can't read or
/// change the inputs, and never see prompts or the outputs of steps.
///
/// Send it as JSON to your page or app, and connect there with another Eolas SDK. `lifetime` is
/// one second to one hour.
pub fn visitor_access(url: &str, secret: &str, inputs: impl Serialize, lifetime: Duration) -> Result<VisitorAccess> {
    let url = crate::client::parse_url(url)?;
    let public_token = crate::client::public_token(&url);
    let mut nonce = [0u8; 12];
    getrandom::fill(&mut nonce).map_err(|e| Error::InvalidArgument(format!("this computer has no random numbers: {e}")))?;
    let key = hmac(secret, b"eolas:run-inputs");
    let text = object(inputs)?.to_string();
    let data = Aes256Gcm::new_from_slice(&key)
        .expect("a SHA-256 is 32 bytes")
        .encrypt(Nonce::from_slice(&nonce), Payload { msg: text.as_bytes(), aad: public_token.as_bytes() })
        .map_err(|_| Error::InvalidArgument("the inputs are too long".into()))?;
    let sealed = STANDARD.encode([&nonce[..], &data].concat());
    let token = sign(&public_token, secret, lifetime, &format!("once-{}", hex(&Sha256::digest(&sealed))))?;
    Ok(VisitorAccess { url: url.into(), token, inputs: json!({ "sealed": sealed }) })
}

fn sign(public_token: &str, secret: &str, lifetime: Duration, scope: &str) -> Result<String> {
    if public_token.is_empty() || secret.is_empty() {
        return Err(Error::InvalidArgument("the public token and the secret are required".into()));
    }
    if !(1..=3600).contains(&lifetime.as_secs()) {
        return Err(Error::InvalidArgument("the lifetime must be from one second to one hour".into()));
    }
    Ok(sign_until(public_token, secret, unix_time() + lifetime.as_secs(), scope))
}

fn sign_until(public_token: &str, secret: &str, expiry: u64, scope: &str) -> String {
    if scope.is_empty() {
        format!("{expiry}.{}", hex(&hmac(secret, format!("{public_token}:{expiry}").as_bytes())))
    } else {
        format!("{expiry}.{scope}.{}", hex(&hmac(secret, format!("{public_token}:{expiry}:{scope}").as_bytes())))
    }
}

pub(crate) fn unix_time() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs())
}

pub(crate) fn hmac(secret: &str, message: &[u8]) -> Vec<u8> {
    let mut mac = <Hmac<Sha256> as Mac>::new_from_slice(secret.as_bytes()).expect("any length is a key");
    mac.update(message);
    mac.finalize().into_bytes().to_vec()
}

pub(crate) fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// Inputs and answers are JSON objects; nothing at all is an empty one.
pub(crate) fn object(value: impl Serialize) -> Result<Value> {
    match serde_json::to_value(value) {
        Ok(value @ Value::Object(_)) => Ok(value),
        Ok(Value::Null) => Ok(json!({})),
        Ok(_) => Err(Error::InvalidArgument("inputs and answers must be an object, with a name for each value".into())),
        Err(error) => Err(Error::InvalidArgument(format!("this can't be written as JSON: {error}"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signs_as_eolas_expects() {
        assert_eq!(
            sign_until("public", "secret", 1700000060, "own"),
            "1700000060.own.f8896b2b012f1c9f45f3cf824894e00e04abf57444ae75972516a715afea9d39"
        );
        assert_eq!(
            sign_until("public", "secret", 1700000060, ""),
            "1700000060.5779f34164168cbb4f9c024dfce416f1619d6de4e6db9b9d6c25c9a272094822"
        );
    }

    #[test]
    fn refuses_what_eolas_would_refuse() {
        for (key, secret, seconds) in [("", "s", 60), ("p", "", 60), ("p", "s", 0), ("p", "s", 3601)] {
            assert!(create_access_token(key, secret, Duration::from_secs(seconds), Scope::OwnRuns).is_err());
        }
    }

    #[test]
    fn visitors_cannot_read_the_inputs() {
        let url = "https://api.eolas.cloud/api/wf-external/public";
        let access = visitor_access(url, "secret", json!({"instructions": "PRIVATE"}), Duration::from_secs(300)).unwrap();
        let sealed = access.inputs["sealed"].as_str().unwrap();
        assert!(!STANDARD.decode(sealed).unwrap().windows(7).any(|w| w == b"PRIVATE"));
        assert!(!format!("{access:?}").contains("once-"));
        assert_eq!(access.url, "wss://api.eolas.cloud/api/wf-external/public");
        assert!(access.token.contains(&format!(".once-{}.", hex(&Sha256::digest(sealed)))));
    }
}
