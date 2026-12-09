//! Opens alert groups in Grafana IRM through a "Formatted Webhook" integration.
//!
//! IRM groups by `alert_uid` (the fleet dedup key): resends of one alert join its group, while
//! tx/slot-scoped rules open a group per occurrence. We never send `state: ok`; resolve in IRM.
//! `severity`, `program`, `rule` and `metadata` are kept raw for IRM routing templates.

use crate::sinks::{AlertSink, AlertSinkError, Delivery};
use async_trait::async_trait;
use domain::alert::Alert;
use domain::sinks::SinkId;
use futures::stream::{FuturesUnordered, StreamExt};
use reqwest::header::{HeaderValue, AUTHORIZATION};
use reqwest::{redirect, Client};
use serde::Serialize;
use std::collections::BTreeMap;
use std::time::Duration;
use tracing::warn;
use url::Url;

pub struct GrafanaIrmSink {
    id: SinkId,
    client: Client,
    /// The integration URL is itself the credential; never log it.
    integration_url: Url,
    /// The URL's integration id, redacted from response bodies before they are logged.
    url_token: String,
    auth: Option<HeaderValue>,
}

#[derive(Serialize)]
struct FormattedWebhookPayload<'a> {
    alert_uid: String,
    title: String,
    message: String,
    state: &'static str,
    severity: String,
    program: &'a str,
    rule: String,
    metadata: &'a BTreeMap<String, String>,
}

impl<'a> FormattedWebhookPayload<'a> {
    fn from_alert(a: &'a Alert) -> Self {
        let mut message = a.message.trim().to_string();
        for (k, v) in &a.metadata {
            message.push_str(&format!("\n{k}: {v}"));
        }
        let program = a.rule.program.as_str();
        Self {
            alert_uid: a.fleet_gate_key.to_string(),
            title: format!("[{}] {program}: {}", a.severity, a.rule),
            message,
            state: "alerting",
            severity: a.severity.into(),
            program,
            rule: a.rule.to_string(),
            metadata: &a.metadata,
        }
    }
}

impl GrafanaIrmSink {
    pub fn build(
        id: SinkId,
        integration_url: &str,
        auth_token: Option<&str>,
        timeout_seconds: u64,
    ) -> Result<Self, AlertSinkError> {
        let err = AlertSinkError::GrafanaIrmSinkError;
        // `ParseError` does not echo its input, so the URL stays out of errors.
        let integration_url = Url::parse(integration_url)
            .map_err(|e| err(format!("invalid integration_url: {e}")))?;
        if integration_url.scheme() != "https" {
            return Err(err("integration_url must be an https URL".into()));
        }
        let url_token = integration_url
            .path_segments()
            .and_then(|mut s| s.rfind(|seg| !seg.is_empty()))
            .unwrap_or_default()
            .to_string();
        let auth = match auth_token.map(str::trim) {
            None => None,
            Some("") => return Err(err("auth_token is empty".into())),
            Some(t) => {
                let mut v = HeaderValue::from_str(&format!("Bearer {t}"))
                    .map_err(|_| err("auth_token is not a valid header value".into()))?;
                v.set_sensitive(true);
                Some(v)
            }
        };
        let client = Client::builder()
            .timeout(Duration::from_secs(timeout_seconds))
            // A redirect would replay the credential URL elsewhere and could turn the POST
            // into a GET that "succeeds" without opening an alert group.
            .redirect(redirect::Policy::none())
            .build()
            .map_err(|e| err(format!("failed to build HTTP client: {e:#}")))?;
        Ok(Self {
            id,
            client,
            integration_url,
            url_token,
            auth,
        })
    }

    fn redact(&self, text: &str) -> String {
        if self.url_token.is_empty() {
            text.to_string()
        } else {
            text.replace(&self.url_token, "<redacted>")
        }
    }
}

#[async_trait]
impl AlertSink for GrafanaIrmSink {
    fn id(&self) -> &SinkId {
        &self.id
    }

    // No in-sink retry: the service retries failed alerts on later flushes, within its deadline.
    async fn send(&self, alert: &Alert) -> Result<(), AlertSinkError> {
        let err = AlertSinkError::GrafanaIrmSinkError;
        let mut req = self
            .client
            .post(self.integration_url.clone())
            .json(&FormattedWebhookPayload::from_alert(alert));
        if let Some(auth) = &self.auth {
            req = req.header(AUTHORIZATION, auth.clone());
        }
        // The URL is stripped from reqwest errors since it is the credential.
        let resp = req.send().await.map_err(|e| {
            err(format!(
                "grafana irm request failed: {:#}",
                anyhow::Error::from(e.without_url())
            ))
        })?;
        let status = resp.status();
        if status.is_success() {
            return Ok(());
        }
        // Redact before truncating, so a cut can't split the token.
        let body = self.redact(resp.text().await.unwrap_or_default().trim());
        let body: String = body.chars().take(300).collect();
        Err(err(format!("grafana irm http {status}: {body}")))
    }

    async fn send_batch(&self, alerts: &[Alert]) -> Result<(), AlertSinkError> {
        // Attempt every alert, then report the first error.
        futures::future::join_all(alerts.iter().map(|a| self.send(a)))
            .await
            .into_iter()
            .collect()
    }

    // One alert per request, so each succeeds or fails on its own.
    async fn send_each(&self, alerts: &[Alert], out: &mut [Delivery]) {
        let mut sends: FuturesUnordered<_> = alerts
            .iter()
            .enumerate()
            .map(|(i, a)| async move { (i, self.send(a).await) })
            .collect();
        while let Some((i, result)) = sends.next().await {
            out[i] = match result {
                Ok(()) => Delivery::Delivered,
                Err(e) => {
                    warn!(sink = %self.id, rule = %alerts[i].rule, error = %e, "Grafana IRM alert not delivered");
                    Delivery::Failed
                }
            };
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use domain::alert::Severity;
    use domain::programs::Program;
    use domain::rules::RuleId;

    #[test]
    fn maps_an_alert_to_the_formatted_webhook_payload() {
        let a = Alert::for_rule(RuleId::new(Program::new("token_program"), "balance_drop"))
            .severity(Severity::Critical)
            .message("balance dropped by 40%")
            .metas([("wallet", "3ems")])
            .build();
        let json = serde_json::to_value(FormattedWebhookPayload::from_alert(&a)).unwrap();

        assert_eq!(json["alert_uid"], a.fleet_gate_key.to_string());
        assert_eq!(json["state"], "alerting");
        assert_eq!(json["severity"], "critical");
        assert_eq!(json["title"], "[Critical] token_program: balance_drop");
        assert_eq!(json["program"], "token_program");
        assert_eq!(json["message"], "balance dropped by 40%\nwallet: 3ems");
        assert_eq!(json["metadata"]["wallet"], "3ems");
    }
}
