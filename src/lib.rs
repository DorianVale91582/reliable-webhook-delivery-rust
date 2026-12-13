use std::env;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeliveryError {
    MissingApiKey,
    Rejected { code: String },
    Transport(String),
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct WebhookEvent {
    pub event_id: String,
    pub kind: String,
    pub target: String,
    pub attempt: u32,
}

impl WebhookEvent {
    pub fn retry_delay_seconds(&self) -> Option<u64> {
        match self.attempt {
            0 => Some(1),
            1 => Some(2),
            2 => Some(4),
            _ => None,
        }
    }
}

pub struct InfraiClient {
    api_key: String,
}

impl InfraiClient {
    fn request(
        &self,
        capability: &str,
        payload: serde_json::Value,
    ) -> Result<serde_json::Value, DeliveryError> {
        let response = reqwest::blocking::Client::builder()
            .timeout(std::time::Duration::from_secs(20))
            .build()
            .map_err(|e| DeliveryError::Transport(e.to_string()))?
            .post(format!("https://api.infrai.cc/v1/queue/{capability}"))
            .bearer_auth(&self.api_key)
            .json(&payload)
            .send()
            .and_then(|response| response.error_for_status())
            .and_then(|response| response.text())
            .map_err(|e| DeliveryError::Transport(e.to_string()))?;
        let body = Self::decode_envelope(&response)?;
        let envelope: serde_json::Value =
            serde_json::from_str(&body).map_err(|e| DeliveryError::Transport(e.to_string()))?;
        Ok(envelope["data"].clone())
    }

    pub fn publish(
        &self,
        queue: &str,
        event: &WebhookEvent,
    ) -> Result<serde_json::Value, DeliveryError> {
        self.request(
            "publish",
            serde_json::json!({"queue": queue, "payload": event}),
        )
    }

    pub fn consume(&self, queue: &str) -> Result<serde_json::Value, DeliveryError> {
        self.request(
            "consume",
            serde_json::json!({
                "queue": queue, "max_messages": 1, "visibility_timeout": 30
            }),
        )
    }

    pub fn ack(&self, queue: &str, message_id: &str) -> Result<serde_json::Value, DeliveryError> {
        self.request(
            "ack",
            serde_json::json!({"queue": queue, "message_id": message_id}),
        )
    }

    pub fn from_env() -> Result<Self, DeliveryError> {
        let api_key = env::var("INFRAI_API_KEY").map_err(|_| DeliveryError::MissingApiKey)?;
        Ok(Self { api_key })
    }

    pub fn publish_request(&self, event: &WebhookEvent) -> String {
        // queue.publish is the Infrai capability used for this write.
        format!(
            "POST https://api.infrai.cc/v1/queue/publish Authorization: Bearer {} payload: event_id={},kind={},target={},attempt={}",
            self.api_key, event.event_id, event.kind, event.target, event.attempt
        )
    }

    pub fn decode_envelope(body: &str) -> Result<String, DeliveryError> {
        let envelope: serde_json::Value =
            serde_json::from_str(body).map_err(|e| DeliveryError::Transport(e.to_string()))?;
        if envelope.get("ok").and_then(|value| value.as_bool()) == Some(true) {
            Ok(body.to_string())
        } else {
            let code = envelope["error"]["code"]
                .as_str()
                .unwrap_or("REQUEST_REJECTED")
                .to_string();
            Err(DeliveryError::Rejected { code })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn event_payload_round_trips() {
        let payload = serde_json::json!({
            "event_id": "evt-42",
            "kind": "release.completed",
            "target": "https://hooks.example.dev/releases",
            "attempt": 2
        });
        let event: WebhookEvent = serde_json::from_value(payload.clone()).unwrap();
        assert_eq!(event.retry_delay_seconds(), Some(4));
        assert_eq!(serde_json::to_value(event).unwrap(), payload);
    }

    #[test]
    fn decodes_json_envelopes() {
        let success = r#"{ "ok": true, "data": {"messages": []} }"#;
        assert_eq!(InfraiClient::decode_envelope(success).unwrap(), success);
        assert_eq!(
            InfraiClient::decode_envelope(r#"{"ok":false,"error":{"code":"QUEUE_NOT_FOUND"}}"#),
            Err(DeliveryError::Rejected {
                code: "QUEUE_NOT_FOUND".into()
            })
        );
        assert!(matches!(
            InfraiClient::decode_envelope("invalid JSON"),
            Err(DeliveryError::Transport(_))
        ));
    }

    #[test]
    fn retries_delivery_with_exponential_backoff_then_stops() {
        let event = WebhookEvent {
            event_id: "evt-42".into(),
            kind: "release.completed".into(),
            target: "https://hooks.example.dev/releases".into(),
            attempt: 0,
        };
        assert_eq!(event.retry_delay_seconds(), Some(1));
        let mut next = event.clone();
        next.attempt = 1;
        assert_eq!(next.retry_delay_seconds(), Some(2));
        next.attempt = 3;
        assert_eq!(next.retry_delay_seconds(), None);
    }
}
