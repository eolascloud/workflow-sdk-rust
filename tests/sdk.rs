//! Tests with a stand-in for Eolas.
use std::time::Duration;

use eolas_workflow_sdk::{decode_mulaw16k, encode_mulaw16k, json, trigger_webhook, Client, Error, Event};
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;

/// `answer` gets each message, and what it sends goes back.
async fn eolas(mut answer: impl FnMut(Value, &mpsc::UnboundedSender<Value>) + Send + 'static) -> Client {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/api/wf-external/public", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
        let (send, mut outgoing) = mpsc::unbounded_channel();
        let field = json!({ "key": "question", "required": true });
        send.send(json!({ "type": "connected", "workflow_title": "Shop", "input_schema": [field] })).unwrap();
        loop {
            tokio::select! {
                Some(mut message) = outgoing.recv() => {
                    message["workflow_id"] = json!(5);
                    socket.send(Message::text(message.to_string())).await.unwrap();
                }
                message = socket.next() => match message {
                    Some(Ok(Message::Text(text))) => answer(serde_json::from_str(&text).unwrap(), &send),
                    Some(Ok(_)) => {}
                    _ => return,
                },
            }
        }
    });
    Client::builder(url).secret("secret").timeout(Duration::from_millis(400)).build().unwrap()
}

#[tokio::test]
async fn follows_a_run_asks_and_answers() {
    let client = eolas(|message, eolas| {
        let send = |message| eolas.send(message).unwrap();
        match message["type"].as_str().unwrap() {
            "run" => {
                assert_eq!(message["input_data"], json!({ "question": "Open today?" }));
                send(json!({ "type": "run_started", "run_id": 9 }));
                send(json!({ "type": "node_text_chunk", "run_id": 9, "node_key": "reply", "delta": "Yes" }));
                send(json!({ "type": "node_text_chunk", "run_id": 8, "node_key": "reply", "delta": "another run" }));
                send(json!({ "type": "node_paused", "run_id": 9, "node_key": "ok", "message": "Send it?" }));
            }
            "resume" => {
                assert_eq!(message["input_data"], json!({ "decision": "yes" }));
                send(json!({ "type": "node_completed", "run_id": 9, "node_key": "reply", "output_preview": "Yes…" }));
                send(json!({ "type": "brand_new", "run_id": 9 }));
                send(json!({ "type": "workflow_completed", "run_id": 9, "outputs": { "reply": "Yes, until six." } }));
            }
            other => panic!("{other}"),
        }
    })
    .await;
    assert!(client.connect().await.unwrap().inputs[0].required);
    let mut run = client.run(json!({ "question": "Open today?" })).await.unwrap();
    let (mut text, mut others) = (String::new(), Vec::new());
    while let Some(event) = run.next().await {
        match event {
            Event::Text { delta, .. } => text += &delta,
            Event::InputRequested(ask) => run.resume(&ask.node_key, json!({ "decision": "yes" })).unwrap(),
            Event::Other { kind, .. } => others.push(kind),
            _ => {}
        }
    }
    assert_eq!((text.as_str(), others), ("Yes", vec!["brand_new".to_owned()]));
    assert_eq!(run.result().await.unwrap().final_output, "Yes, until six.");
}

#[tokio::test]
async fn a_run_that_starts_too_late_is_cancelled_and_not_taken_for_the_next_one() {
    let (cancelled, mut cancellations) = mpsc::unbounded_channel();
    let mut id = 0;
    let client = eolas(move |message, eolas| match message["type"].as_str().unwrap() {
        "run" => {
            id += 1;
            let (id, eolas) = (id, eolas.clone());
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(if id == 1 { 550 } else { 0 })).await;
                eolas.send(json!({ "type": "run_started", "run_id": id })).unwrap();
                if id == 2 {
                    eolas.send(json!({ "type": "workflow_completed", "run_id": id })).unwrap();
                }
            });
        }
        _ => cancelled.send(message["run_id"].clone()).unwrap(),
    })
    .await;
    assert_eq!(client.run(()).await.unwrap_err(), Error::TimedOut);
    assert_eq!(cancellations.recv().await.unwrap(), 1);
    assert_eq!(client.run_and_wait((), Duration::from_secs(1)).await.unwrap().run_id, 2);
}

#[tokio::test]
async fn checks_what_you_pass() {
    let url = "wss://api.eolas.cloud/api/wf-external/x";
    let wrong = |result: Result<Client, Error>| matches!(result, Err(Error::InvalidArgument(_)));
    assert!(wrong(Client::new("https://eolas.cloud", "s")) && wrong(Client::new(url, "")) && wrong(Client::builder(url).build()));
    assert!(wrong(Client::builder(url).secret("s").origin("https://a.test\r\nX-Evil: 1").build()));
    assert!(matches!(Client::new(url, "s").unwrap().run([1, 2]).await, Err(Error::InvalidArgument(_))));
    for url in ["file:///etc/PASSWORD", "ftp://x/PASSWORD", "https:///", "https://ho st/PASSWORD", "PASSWORD", "https://x:99999/PASSWORD"] {
        let error = trigger_webhook(url, (), None).await.unwrap_err();
        assert!(matches!(error, Error::InvalidArgument(_)), "{url}");
        assert!(!format!("{error} {error:?}").contains("PASSWORD"), "{error}");
    }
}

#[tokio::test]
async fn odd_messages_do_no_harm() {
    let client = eolas(|message, eolas| {
        if message["type"] == "run" {
            eolas.send(json!({ "type": "run_started", "run_id": 9 })).unwrap();
            for odd in [json!(null), json!(-1), json!(1.5), json!(1u64 << 32), json!("x"), json!([]), json!({ "a": 1 })] {
                eolas
                    .send(json!({ "type": "node_event", "run_id": 9, "node_key": odd, "node_type": "tts", "stream": "audio",
                    "sample_rate": odd, "seq": odd, "audio_format": odd, "payload_b64": odd }))
                    .unwrap();
            }
            eolas.send(json!({ "type": "workflow_completed", "run_id": 9, "outputs": { "a": "fine" } })).unwrap();
        }
    })
    .await;
    let mut run = client.run(()).await.unwrap();
    let mut heard = 0;
    while let Some(event) = run.next().await {
        if let Event::SpeechAudio { sample_rate, .. } = event {
            assert_eq!(sample_rate, 22050);
            heard += 1;
        }
    }
    assert_eq!((heard, run.handle().result().await.unwrap().outputs["a"].as_str()), (7, "fine"));
}

#[test]
fn compact_call_audio() {
    let mulaw = encode_mulaw16k(&[0, 1000, -1000, 32767, -32768, 5]);
    assert_eq!(mulaw, [255, 255, 128, 15]);
    assert_eq!(decode_mulaw16k(&mulaw), [0, 0, 0, 32124, -468, -16764]);
    assert!(encode_mulaw16k(&[1, 2]).is_empty());
}

#[test]
fn can_be_used_from_any_task() {
    fn check<T: Send + Sync>() {}
    fn future(_: impl Send) {}
    check::<Client>();
    check::<eolas_workflow_sdk::Run>();
    check::<eolas_workflow_sdk::VoiceSession>();
    let client = Client::new("wss://api.eolas.cloud/api/wf-external/x", "s").unwrap();
    future(client.run(json!({})));
    future(client.run_and_wait(json!({}), Duration::from_secs(1)));
}
