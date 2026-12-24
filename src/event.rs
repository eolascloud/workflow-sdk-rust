use serde_json::{Map, Value};

use crate::{RunResult, VoiceSession};

/// Something that happened in a run.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum Event {
    /// A step started, finished, failed, was skipped or paused.
    Node(NodeState),
    /// An AI agent wrote some more text.
    Text {
        /// The step that writes.
        node_key: String,
        /// The new piece of text.
        delta: String,
    },
    /// The run waits for a person. Answer with [`resume`](crate::RunHandle::resume), or
    /// [`send_files`](crate::RunHandle::send_files) when it wants files.
    InputRequested(InputRequest),
    /// A Speech to Text step waits for a recording. Answer with
    /// [`send_recording`](crate::RunHandle::send_recording).
    RecordingRequested {
        /// The step that waits.
        node_key: String,
    },
    /// Eolas wrote down a recording you sent.
    RecordingTranscribed {
        /// The Speech to Text step.
        node_key: String,
        /// What was said.
        text: String,
    },
    /// A Text to Speech step speaks. Its sound follows as [`Event::SpeechAudio`].
    SpeechStarted {
        /// The Text to Speech step.
        node_key: String,
        /// What it says.
        text: String,
        /// Whether to play it without asking.
        auto_play: bool,
        /// Whether the run waits until you [`resume`](crate::RunHandle::resume) the step, two minutes at most.
        require_confirmation: bool,
    },
    /// A piece of a Text to Speech step's sound.
    SpeechAudio {
        /// The Text to Speech step.
        node_key: String,
        /// The sound.
        data: Vec<u8>,
        /// Samples per second.
        sample_rate: u32,
        /// `raw` is mono 16-bit little-endian PCM.
        format: String,
        /// Its place among the pieces.
        sequence: u64,
    },
    /// A File Preview step shows a file.
    FileShown {
        /// The File Preview step.
        node_key: String,
        /// The name the workflow gave it. Don't use it as a path.
        filename: String,
        /// For instance `image/png`.
        mime_type: String,
        /// The file.
        data: Vec<u8>,
    },
    /// A Realtime Speech step is ready for a live call. Begin with [`VoiceSession::start`].
    VoiceStarted(VoiceSession),
    /// Something happened in the live call.
    Voice(VoiceEvent),
    /// The run was paused from the Eolas app.
    Paused,
    /// The run goes on after a pause.
    Resumed,
    /// Eolas refused something you sent. The run goes on.
    Refused {
        /// Why.
        message: String,
    },
    /// The run ended. It is always the last event.
    Finished(RunResult),
    /// A message this version of the crate has no event for.
    Other {
        /// The message's type.
        kind: String,
        /// The message as Eolas sent it.
        raw: Map<String, Value>,
    },
}

/// What happens in a live call.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum VoiceEvent {
    /// Sound to play.
    Audio {
        /// Mono samples.
        samples: Vec<i16>,
        /// Samples per second, usually 24000.
        sample_rate: u32,
    },
    /// Something was said. A turn that grows comes again, with the same index.
    Transcript(TranscriptTurn),
    /// The person started to talk: stop playing the assistant's sound.
    UserSpeaking,
    /// The assistant started to answer.
    ReplyStarted,
    /// The assistant's answer is complete.
    ReplyEnded {
        /// Whether the person cut it short.
        interrupted: bool,
    },
    /// The assistant used one of the workflow's functions.
    ToolUsed {
        /// The function.
        name: String,
        /// What it returned.
        result: String,
    },
    /// Nobody spoke, or the call's time was up.
    TimedOut,
    /// The call ended. The run goes on with the transcript as the step's output.
    Ended {
        /// Everything that was said.
        transcript: Vec<TranscriptTurn>,
    },
}

/// Something that was said in a live call.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct TranscriptTurn {
    /// Its place in the conversation.
    pub index: i64,
    /// Whether the person said it, and not the assistant.
    pub from_user: bool,
    /// Everything said in this turn so far.
    pub text: String,
    /// What was added just now.
    pub delta: String,
}

/// A step that waits for a person.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct InputRequest {
    /// The step that waits.
    pub node_key: String,
    /// What to ask.
    pub message: String,
    /// The fields of the form. Each has at least a `key`: use it in your answer.
    pub fields: Vec<Value>,
    /// Whether it wants files, and not a form.
    pub wants_files: bool,
    /// The names of the files it asks for.
    pub required_files: Vec<String>,
}

/// Where a step is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NodeStatus {
    /// It is working.
    Running,
    /// It is done.
    Completed,
    /// It failed. The workflow may still handle that and go on.
    Failed,
    /// The run took another path.
    Skipped,
    /// It waits for an answer.
    Paused,
}

/// What is known of one step of a run.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct NodeState {
    /// The step's key, as shown in the workflow editor.
    pub key: String,
    /// Where the step is.
    pub status: NodeStatus,
    /// The first 300 characters of its output. The run's result has all of it.
    pub output: String,
    /// Why it failed.
    pub error: Option<String>,
}
