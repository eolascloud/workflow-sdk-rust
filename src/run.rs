use std::collections::BTreeMap;
use std::ops::Deref;
use std::sync::Arc;

use base64::{engine::general_purpose::STANDARD, Engine};
use serde::Serialize;
use serde_json::{json, Value};
use tokio::sync::{mpsc, watch};

use crate::client::Link;
use crate::event::{Event, InputRequest, NodeState, NodeStatus};
use crate::token::object;
use crate::voice::{Call, VoiceSession};
use crate::{Error, Result};

/// Where a run is, or how it ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunStatus {
    /// It reached the end.
    Completed,
    /// A step failed.
    Failed,
    /// Somebody stopped it.
    Cancelled,
}

/// How a run ended.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct RunResult {
    /// The run's number, as in the Eolas app.
    pub run_id: i64,
    /// How it ended.
    pub status: RunStatus,
    /// Each step's output, by its key.
    pub outputs: BTreeMap<String, String>,
    /// The output of the last step that produced one.
    pub final_output: String,
    /// Why it failed, when Eolas said so.
    pub error: Option<String>,
}

impl RunResult {
    /// Whether the run reached the end.
    pub fn ok(&self) -> bool {
        self.status == RunStatus::Completed
    }
}

/// One run of a workflow: its events, and everything a [`RunHandle`] can do.
#[derive(Debug)]
pub struct Run {
    pub(crate) handle: RunHandle,
    pub(crate) events: mpsc::UnboundedReceiver<Event>,
}

impl Run {
    /// The next event, from the start of the run: they are kept until you ask. `None` when the
    /// run ended or the connection was lost: [`result`](RunHandle::result) says which.
    pub async fn next(&mut self) -> Option<Event> {
        self.events.recv().await
    }

    /// Controls the run from somewhere else, such as another task.
    pub fn handle(&self) -> RunHandle {
        self.handle.clone()
    }
}

impl Deref for Run {
    type Target = RunHandle;

    fn deref(&self) -> &RunHandle {
        &self.handle
    }
}

/// Controls a run. Clones control the same run.
#[derive(Debug, Clone)]
pub struct RunHandle {
    pub(crate) id: i64,
    pub(crate) link: Link,
    pub(crate) done: watch::Receiver<Option<Result<RunResult>>>,
}

impl RunHandle {
    /// The run's number, as in the Eolas app.
    pub fn id(&self) -> i64 {
        self.id
    }

    /// Waits for the run to end. Fails with [`Error::ConnectionLost`] when the connection ended
    /// first. For a limit, use [`tokio::time::timeout`].
    pub async fn result(&self) -> Result<RunResult> {
        let mut done = self.done.clone();
        let result = done.wait_for(Option::is_some).await;
        result.ok().and_then(|r| r.clone()).unwrap_or(Err(Error::ConnectionLost))
    }

    /// Answers a step that waits for a person, or says that speech was played.
    pub fn resume(&self, node_key: &str, answers: impl Serialize) -> Result<()> {
        self.send("resume", json!({ "node_key": node_key, "input_data": object(answers)? }))
    }

    /// Answers a step that asks for files: a name and the contents of each.
    pub fn send_files(&self, node_key: &str, files: &[(&str, &[u8])]) -> Result<()> {
        let files: Vec<Value> = files.iter().map(|(name, data)| json!({ "name": name, "data": STANDARD.encode(data) })).collect();
        self.resume(node_key, json!({ "files": files }))
    }

    /// Gives a Speech to Text step its recording: a WebM, Ogg, WAV, MP3, MP4 or FLAC file, with
    /// its type, such as `audio/wav`.
    pub fn send_recording(&self, node_key: &str, audio: &[u8], mime_type: &str) -> Result<()> {
        self.send("stt_audio", json!({ "node_key": node_key, "audio_b64": STANDARD.encode(audio), "mime_type": mime_type }))
    }

    /// Stops the run.
    pub fn cancel(&self) -> Result<()> {
        self.send("cancel", json!({}))
    }

    pub(crate) fn send(&self, kind: &str, mut fields: Value) -> Result<()> {
        if !self.link.follows(self.id) {
            // After its end nothing matters any more; without a connection it does.
            return if matches!(*self.done.borrow(), Some(Ok(_))) { Ok(()) } else { Err(Error::ConnectionLost) };
        }
        fields["type"] = json!(kind);
        fields["run_id"] = json!(self.id);
        self.link.send(&fields)
    }
}

/// What the connection knows of a run it follows.
pub(crate) struct Followed {
    id: i64,
    events: mpsc::UnboundedSender<Event>,
    done: watch::Sender<Option<Result<RunResult>>>,
    nodes: Vec<NodeState>, // In the order they finished.
    outputs: BTreeMap<String, String>,
    voice: Option<Arc<Call>>,
}

impl Followed {
    pub(crate) fn new(id: i64, link: Link) -> (Self, Run) {
        let (events, receiver) = mpsc::unbounded_channel();
        let (done, finished) = watch::channel(None);
        let run = Run { handle: RunHandle { id, link, done: finished }, events: receiver };
        (Followed { id, events, done, nodes: Vec::new(), outputs: BTreeMap::new(), voice: None }, run)
    }

    fn emit(&self, event: Event) {
        let _ = self.events.send(event); // Nobody has to listen.
    }

    fn set_node(&mut self, key: String, status: NodeStatus, output: String, error: Option<String>) {
        self.nodes.retain(|node| node.key != key);
        let node = NodeState { key, status, output, error };
        self.nodes.push(node.clone());
        self.emit(Event::Node(node));
    }

    pub(crate) fn refused(&self, message: String) {
        if let Some(voice) = &self.voice {
            voice.refused(&message);
        }
        self.emit(Event::Refused { message });
    }

    pub(crate) fn lost(self) {
        if let Some(event) = self.voice.as_ref().and_then(|voice| voice.finish()) {
            self.emit(event);
        }
        self.done.send_replace(Some(Err(Error::ConnectionLost)));
    }

    /// Returns whether the run ended. `link` is `None` when nobody holds the connection any more.
    pub(crate) fn handle(&mut self, message: Value, link: Option<&Link>, binary: bool) -> bool {
        let kind = text_of(&message["type"]);
        let key = text_of(&message["node_key"]);
        if let Some(voice) = self.voice.clone().filter(|_| message["node_key"].is_string()) {
            if voice.node_key() == key {
                if let Some(event) = voice.handle(&kind, &message, link.map(|link| &link.sender)) {
                    if matches!(event, Some(Event::Voice(crate::VoiceEvent::Ended { .. }))) {
                        self.voice = None;
                    }
                    event.into_iter().for_each(|event| self.emit(event));
                    return false;
                }
            }
        }
        match kind.as_str() {
            "node_started" => self.set_node(key, NodeStatus::Running, String::new(), None),
            "node_completed" => {
                let output = text_of(&message["output_preview"]);
                self.outputs.insert(key.clone(), output.clone());
                self.set_node(key, NodeStatus::Completed, output, None);
            }
            "node_failed" => self.set_node(key, NodeStatus::Failed, String::new(), Some(text_of(&message["error"]))),
            "node_skipped" => self.set_node(key, NodeStatus::Skipped, String::new(), None),
            "node_paused" => {
                self.set_node(key.clone(), NodeStatus::Paused, String::new(), None);
                let reason = if message["pause_type"].is_string() { &message["pause_type"] } else { &message["node_type"] };
                self.emit(Event::InputRequested(InputRequest {
                    node_key: key,
                    message: text_of(&message["message"]),
                    fields: message["form_fields"].as_array().cloned().unwrap_or_default(),
                    wants_files: reason == "files_upload",
                    required_files: message["required_files"].as_array().map(|f| f.iter().map(text_of).collect()).unwrap_or_default(),
                }));
            }
            "node_stt" => self.emit(Event::RecordingRequested { node_key: key }),
            "stt_result" => self.emit(Event::RecordingTranscribed { node_key: key, text: text_of(&message["text"]) }),
            "node_tts" => self.emit(Event::SpeechStarted {
                node_key: key,
                text: text_of(&message["text"]),
                auto_play: message["auto_play"] != false,
                require_confirmation: message["require_confirmation"] == true,
            }),
            "node_event" if message["stream"] == "audio" && message["node_type"] == "tts" => self.emit(Event::SpeechAudio {
                node_key: key,
                data: bytes_of(&message["payload_b64"]),
                sample_rate: message["sample_rate"].as_u64().unwrap_or(22050) as u32,
                format: message["audio_format"].as_str().unwrap_or("raw").to_owned(),
                sequence: message["seq"].as_u64().unwrap_or_default(),
            }),
            "node_text_chunk" => self.emit(Event::Text { node_key: key, delta: text_of(&message["delta"]) }),
            "node_file_preview" => self.emit(Event::FileShown {
                node_key: key,
                filename: text_of(&message["filename"]),
                mime_type: text_of(&message["mime_type"]),
                data: bytes_of(&message["file_data"]),
            }),
            "node_realtime_speech" => {
                let call = Arc::new(Call::new(self.id, key.clone(), binary));
                self.voice = Some(call.clone());
                if let Some(link) = link {
                    let run = RunHandle { id: self.id, link: link.clone(), done: self.done.subscribe() };
                    self.emit(Event::VoiceStarted(VoiceSession { node_key: key, config: message["config"].clone(), run, call }));
                }
            }
            "workflow_paused" => self.emit(Event::Paused),
            "workflow_resumed" => self.emit(Event::Resumed),
            "workflow_completed" | "workflow_cancelled" => {
                self.finish(&kind, &message);
                return true;
            }
            _ => {
                if let Value::Object(raw) = message {
                    self.emit(Event::Other { kind, raw });
                }
            }
        }
        false
    }

    fn finish(&mut self, kind: &str, message: &Value) {
        if let Some(event) = self.voice.take().and_then(|voice| voice.finish()) {
            self.emit(event);
        }
        let status = match message["status"].as_str() {
            _ if kind == "workflow_cancelled" => RunStatus::Cancelled,
            Some("cancelled") => RunStatus::Cancelled,
            Some("failed") => RunStatus::Failed,
            _ => RunStatus::Completed,
        };
        for (key, output) in message["outputs"].as_object().into_iter().flatten() {
            self.outputs.insert(key.clone(), text_of(output)); // Complete, where the steps' events may be shortened.
        }
        let mut error = Some(text_of(&message["error"])).filter(|e| !e.is_empty());
        if status == RunStatus::Failed && error.is_none() {
            // Eolas said it when the step failed.
            error = self.nodes.iter().find_map(|node| node.error.clone().filter(|e| !e.is_empty()));
        }
        let completed = self.nodes.iter().rev().filter(|node| node.status == NodeStatus::Completed);
        let final_output = completed.filter_map(|node| self.outputs.get(&node.key)).find(|output| !output.is_empty());
        let result = RunResult {
            run_id: self.id,
            status,
            final_output: final_output.cloned().unwrap_or_default(),
            outputs: std::mem::take(&mut self.outputs),
            error,
        };
        self.emit(Event::Finished(result.clone()));
        self.done.send_replace(Some(Ok(result)));
    }
}

/// An output as text: Eolas sends text, but never trust that a value is.
pub(crate) fn text_of(value: &Value) -> String {
    match value {
        Value::Null => String::new(),
        Value::String(text) => text.clone(),
        other => other.to_string(),
    }
}

/// Bytes from base64, or none when it isn't.
pub(crate) fn bytes_of(value: &Value) -> Vec<u8> {
    value.as_str().and_then(|text| STANDARD.decode(text).ok()).unwrap_or_default()
}
