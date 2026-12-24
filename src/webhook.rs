use std::time::Duration;

use serde::Serialize;
use serde_json::Value;

use crate::token::{hex, hmac, object, unix_time};
use crate::{Error, Result};

/// What Eolas answers when a webhook started a run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WebhookReceipt {
    /// `accepted`.
    pub status: String,
    /// The run that started.
    pub run_id: i64,
    /// Its workflow.
    pub workflow_id: i64,
}

/// Starts a run with one HTTP request, without waiting for its result.
///
/// The webhook's URL is a password, and so is `signing_secret` (for "signed requests", Eolas
/// format): keep both on your server.
pub async fn trigger_webhook(url: &str, inputs: impl Serialize, signing_secret: Option<&str>) -> Result<WebhookReceipt> {
    if !url.starts_with("https://") && !url.starts_with("http://") {
        return Err(Error::InvalidArgument("the webhook URL must start with https://".into()));
    }
    let body = object(inputs)?.to_string();
    let signature = signing_secret.map(|secret| sign_webhook_body(secret, body.as_bytes()));
    let url = url.to_owned();
    let send = move || {
        let agent: ureq::Agent = ureq::Agent::config_builder()
            .timeout_global(Some(Duration::from_secs(15)))
            .http_status_as_error(false)
            .max_redirects(0)
            .max_redirects_will_error(false)
            .build()
            .into();
        let mut request = agent.post(&url).header("Content-Type", "application/json");
        if let Some(signature) = signature {
            request = request.header("X-Eolas-Signature", signature);
        }
        let mut response = request.send(&body)?;
        Ok((response.status().as_u16(), response.body_mut().read_to_string().unwrap_or_default()))
    };
    let (status, answer) = tokio::task::spawn_blocking(send)
        .await
        .map_err(|e| Error::Unreachable(e.to_string()))?
        .map_err(|e: ureq::Error| if matches!(e, ureq::Error::Timeout(_)) { Error::TimedOut } else { Error::Unreachable(e.to_string()) })?;
    let answer: Value = serde_json::from_str(&answer).unwrap_or_default();
    if !(200..300).contains(&status) {
        let message = answer["error"].as_str().unwrap_or("the webhook failed").to_owned();
        return Err(Error::Refused { status, message });
    }
    Ok(WebhookReceipt {
        status: answer["status"].as_str().unwrap_or_default().to_owned(),
        run_id: answer["run_id"].as_i64().unwrap_or_default(),
        workflow_id: answer["workflow_id"].as_i64().unwrap_or_default(),
    })
}

/// The `X-Eolas-Signature` header for a body you send yourself. Sign exactly what you send.
pub fn sign_webhook_body(signing_secret: &str, body: &[u8]) -> String {
    signature_at(signing_secret, body, unix_time())
}

fn signature_at(signing_secret: &str, body: &[u8], time: u64) -> String {
    let message = [format!("{time}.").as_bytes(), body].concat();
    format!("t={time},v1={}", hex(&hmac(signing_secret, &message)))
}

#[cfg(test)]
mod tests {
    #[test]
    fn signs_as_eolas_expects() {
        assert_eq!(
            super::signature_at("signing", br#"{"a":1}"#, 1700000000),
            "t=1700000000,v1=752f195484498c0468462afba223fc9456c61f2ef425afc89225b22d928493cd"
        );
    }
}
