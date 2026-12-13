use reliable_webhook_delivery::{InfraiClient, WebhookEvent};
use std::{env, error::Error, time::Duration};

fn run() -> Result<(), Box<dyn Error>> {
    let queue = env::var("INFRAI_QUEUE")?;
    let target = env::var("WEBHOOK_TARGET")?;
    let client = InfraiClient::from_env().map_err(|e| format!("{e:?}"))?;
    let event = WebhookEvent {
        event_id: format!(
            "build-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_nanos()
        ),
        kind: "release.completed".into(),
        target,
        attempt: 0,
    };
    let published = client
        .publish(&queue, &event)
        .map_err(|e| format!("publish: {e:?}"))?;
    println!("Published: {published}");
    let consumed = client
        .consume(&queue)
        .map_err(|e| format!("consume: {e:?}"))?;
    let messages = consumed
        .get("messages")
        .and_then(|v| v.as_array())
        .or_else(|| consumed.as_array())
        .ok_or("Missing messages array")?;
    let http = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(20))
        .build()?;
    for message in messages {
        let id = message
            .get("message_id")
            .and_then(|v| v.as_str())
            .ok_or("Missing message_id")?;
        let payload = message.get("payload").ok_or("Missing payload")?;
        let event: WebhookEvent = if let Some(text) = payload.as_str() {
            serde_json::from_str(text)?
        } else {
            serde_json::from_value(payload.clone())?
        };
        let response = http.post(&event.target).json(&event).send()?;
        if !response.status().is_success() {
            return Err(format!("Webhook rejected delivery: {}", response.status()).into());
        }
        client.ack(&queue, id).map_err(|e| format!("ack: {e:?}"))?;
        println!("Acknowledged: {id}");
    }
    Ok(())
}

fn main() {
    if let Err(error) = run() {
        eprintln!("{error}");
        std::process::exit(1);
    }
}
