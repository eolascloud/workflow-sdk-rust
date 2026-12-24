use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use base64::{engine::general_purpose::STANDARD, Engine};
use serde_json::{json, Value};
use tokio::sync::{mpsc, watch};
use tokio_tungstenite::tungstenite::Message;

use crate::audio;
use crate::event::{Event, TranscriptTurn, VoiceEvent};
use crate::run::{bytes_of, text_of, RunHandle};
use crate::{Error, Result};

/// A live conversation with a Realtime Speech step.
///
/// What is said and the sound to play arrive as [`Event::Voice`]. All sound is mono, 16-bit, at
/// 24 kHz. Clones control the same call, so one can live in your microphone's task.
#[derive(Debug, Clone)]
pub struct VoiceSession {
    /// The Realtime Speech step.
    pub node_key: String,
    /// The step's settings that Eolas shares, such as its voice.
    pub config: Value,
    pub(crate) run: RunHandle,
    pub(crate) call: Arc<Call>,
}

impl VoiceSession {
    /// Begins the call, and waits until Eolas is ready to listen. Sound you send before that is kept.
    pub async fn start(&self) -> Result<()> {
        self.start_with(json!({})).await
    }

    /// Like [`start`](Self::start), with a third of the data, for slow connections. What you send
    /// and receive stays the same.
    pub async fn start_compact(&self) -> Result<()> {
        self.start_with(json!({ "audio_format": "mulaw16k" })).await
    }

    async fn start_with(&self, fields: Value) -> Result<()> {
        if !std::mem::replace(&mut self.call.lock().started, true) {
            self.send("realtime_audio_start", fields)?;
        }
        let mut ready = self.call.ready.subscribe();
        let answer = tokio::time::timeout(Duration::from_secs(15), ready.wait_for(Option::is_some)).await;
        match answer {
            Ok(Ok(result)) => result.clone().unwrap_or(Err(Error::ConnectionLost)),
            Ok(Err(_)) => Err(Error::ConnectionLost),
            Err(_) => Err(Error::TimedOut),
        }
    }

    /// Sends sound from the microphone: mono samples at 24 kHz.
    pub fn send_audio(&self, samples: &[i16]) -> Result<()> {
        self.call.send_audio(samples, &self.run.link.sender);
        if self.ended() {
            return Ok(());
        }
        if self.run.link.sender.is_closed() {
            Err(Error::ConnectionLost)
        } else {
            Ok(())
        }
    }

    /// Ends the person's turn, so the assistant answers. Not needed when the step detects it.
    pub fn commit(&self) -> Result<()> {
        self.send("realtime_audio_commit", json!({}))
    }

    /// Forgets the sound sent since the last turn.
    pub fn clear(&self) -> Result<()> {
        self.send("realtime_audio_clear", json!({}))
    }

    /// Says something in writing.
    pub fn send_text(&self, text: &str) -> Result<()> {
        self.send("realtime_text", json!({ "text": text }))
    }

    /// Stops the assistant's answer. `played` is how much of it the person heard.
    pub fn interrupt(&self, played: Option<Duration>) -> Result<()> {
        self.send("realtime_interrupt", played.map_or(json!({}), |p| json!({ "played_ms": p.as_millis() as u64 })))
    }

    /// Hangs up. The run goes on with the transcript.
    pub fn end(&self) -> Result<()> {
        self.send("realtime_end", json!({}))
    }

    /// Whether the call is over.
    pub fn ended(&self) -> bool {
        self.call.lock().ended
    }

    /// Everything said so far.
    pub fn transcript(&self) -> Vec<TranscriptTurn> {
        self.call.lock().transcript.clone()
    }

    fn send(&self, kind: &str, mut fields: Value) -> Result<()> {
        if self.ended() {
            return Ok(());
        }
        fields["node_key"] = json!(self.node_key);
        self.run.send(kind, fields)
    }
}

/// The state of a call, shared by its session and the connection.
#[derive(Debug)]
pub(crate) struct Call {
    run_id: i64,
    node_key: String,
    binary: bool, // Some addresses only pass text on.
    ready: watch::Sender<Option<Result<()>>>,
    state: Mutex<CallState>,
}

#[derive(Debug, Default)]
struct CallState {
    started: bool,
    ready: bool,
    ended: bool,
    compact: bool,
    waiting: Vec<i16>, // Recorded before Eolas was ready, or left over by the compact format.
    transcript: Vec<TranscriptTurn>,
}

impl Call {
    pub(crate) fn new(run_id: i64, node_key: String, binary: bool) -> Self {
        Call { run_id, node_key, binary, ready: watch::Sender::new(None), state: Mutex::default() }
    }

    pub(crate) fn node_key(&self) -> &str {
        &self.node_key
    }

    fn lock(&self) -> MutexGuard<'_, CallState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn send_audio(&self, samples: &[i16], sender: &mpsc::UnboundedSender<Message>) {
        let mut state = self.lock(); // Kept while sending, so the sound stays in order.
        if state.ended {
            return;
        }
        state.waiting.extend_from_slice(samples);
        if !state.ready {
            return;
        }
        let usable = if state.compact { state.waiting.len() / 3 * 3 } else { state.waiting.len() };
        if usable == 0 {
            return;
        }
        let ready: Vec<i16> = state.waiting.drain(..usable).collect();
        let bytes = if state.compact { audio::encode_mulaw16k(&ready) } else { audio::to_bytes(&ready) };
        let message = if self.binary {
            Message::binary(bytes)
        } else {
            let message = json!({ "type": "realtime_audio_chunk", "run_id": self.run_id, "node_key": self.node_key, "audio_b64": STANDARD.encode(bytes) });
            Message::text(message.to_string())
        };
        let _ = sender.send(message); // Whoever sends it finds out from the connection.
    }

    pub(crate) fn refused(&self, message: &str) {
        if message.contains("realtime session") {
            self.answer(Err(Error::RunRefused(message.to_owned())));
        }
    }

    fn answer(&self, result: Result<()>) {
        self.ready.send_if_modified(|ready| {
            let first = ready.is_none();
            if first {
                *ready = Some(result);
            }
            first
        });
    }

    pub(crate) fn finish(&self) -> Option<Event> {
        let mut state = self.lock();
        if std::mem::replace(&mut state.ended, true) {
            return None;
        }
        self.answer(Err(Error::ConnectionLost));
        Some(Event::Voice(VoiceEvent::Ended { transcript: state.transcript.clone() }))
    }

    /// The event for a message, or `None` when it isn't about the call.
    pub(crate) fn handle(&self, kind: &str, message: &Value, sender: Option<&mpsc::UnboundedSender<Message>>) -> Option<Option<Event>> {
        let event = match kind {
            "realtime_ready" => {
                {
                    let mut state = self.lock();
                    state.compact = message["audio_format"] == "mulaw16k";
                    state.ready = true;
                }
                if let Some(sender) = sender {
                    self.send_audio(&[], sender);
                }
                self.answer(Ok(()));
                return Some(None);
            }
            "node_data" if message["stream"] == "audio" && message["node_type"] == "realtime_speech" => {
                let data = bytes_of(&message["payload_b64"]);
                if data.is_empty() {
                    return Some(None);
                }
                if message["audio_format"] == "mulaw" {
                    VoiceEvent::Audio { samples: audio::decode_mulaw16k(&data), sample_rate: 24000 }
                } else {
                    let sample_rate = message["sample_rate"].as_u64().unwrap_or(24000) as u32;
                    VoiceEvent::Audio { samples: audio::from_bytes(&data), sample_rate }
                }
            }
            "node_transcript" => {
                let said = &message["payload"];
                let mut state = self.lock();
                let turn = TranscriptTurn {
                    index: said["index"].as_i64().unwrap_or(state.transcript.len() as i64),
                    from_user: said["speaker"] == "user",
                    text: text_of(&said["transcript"]),
                    delta: text_of(&said["delta"]),
                };
                match state.transcript.iter_mut().find(|other| other.index == turn.index) {
                    Some(place) => *place = turn.clone(),
                    None => state.transcript.push(turn.clone()),
                }
                VoiceEvent::Transcript(turn)
            }
            "node_realtime_input_speech_start" => VoiceEvent::UserSpeaking,
            "node_realtime_output_speech_start" => VoiceEvent::ReplyStarted,
            "node_realtime_output_speech_end" => VoiceEvent::ReplyEnded { interrupted: message["interrupted"] == true },
            "node_realtime_tool" | "node_realtime_stop" => {
                VoiceEvent::ToolUsed { name: text_of(&message["function"]), result: text_of(&message["result"]) }
            }
            "node_realtime_timeout" => VoiceEvent::TimedOut,
            "node_realtime_session_end" => return Some(self.finish()),
            _ => return None,
        };
        Some(Some(Event::Voice(event)))
    }
}
