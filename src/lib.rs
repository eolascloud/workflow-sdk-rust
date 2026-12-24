//! Run [Eolas](https://eolas.cloud) workflows from Rust.
//!
//! ```no_run
//! use eolas_workflow_sdk::{json, Client, Event};
//!
//! # async fn example() -> eolas_workflow_sdk::Result<()> {
//! let client = Client::new("wss://api.eolas.cloud/api/wf-external/<public token>", "<secret>")?;
//!
//! let mut run = client.run(json!({ "question": "What is new?" })).await?;
//! while let Some(event) = run.next().await {
//!     if let Event::Text { delta, .. } = event {
//!         print!("{delta}");
//!     }
//! }
//! println!("{}", run.result().await?.final_output);
//! # Ok(())
//! # }
//! ```
//!
//! It needs a [Tokio](https://tokio.rs) runtime. Start with [`Client`].

#![forbid(unsafe_code)]
#![warn(missing_docs)]

mod audio;
mod client;
mod error;
mod event;
mod run;
mod token;
mod voice;
mod webhook;

pub use audio::{decode_mulaw16k, encode_mulaw16k};
pub use client::{Client, ClientBuilder, InputField, WorkflowInfo};
pub use error::{Error, Result};
pub use event::{Event, InputRequest, NodeState, NodeStatus, TranscriptTurn, VoiceEvent};
pub use run::{Run, RunHandle, RunResult, RunStatus};
pub use serde_json::json;
pub use token::{create_access_token, visitor_access, Scope, VisitorAccess};
pub use voice::VoiceSession;
pub use webhook::{sign_webhook_body, trigger_webhook, WebhookReceipt};

/// Compiles the README's code.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct Readme;
