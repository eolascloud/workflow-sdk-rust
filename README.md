# Eolas Workflow SDK for Rust

Run [Eolas](https://eolas.cloud) workflows from Rust: a web server, a command-line tool, a desktop app or a bot.

- Start runs and get their results
- Follow each step, and stream an agent's text as it's written
- Answer Human Input steps, and send files and voice messages
- Hold live voice calls, or give visitors safe access to their own
- Trigger webhooks, signed or not

**Contents:** [Install](#install) · [Quick start](#quick-start) · [Follow a run](#follow-a-run) · [Answer a step](#answer-a-step) · [Voice calls](#voice-calls) · [Apps and visitors](#apps-and-visitors) · [Webhooks](#webhooks) · [Errors](#errors) · [Good to know](#good-to-know)

## Install

```bash
cargo add eolas-workflow-sdk
cargo add tokio --features macros,rt-multi-thread
```

You need Rust 1.88 or newer. The SDK is asynchronous and runs on [Tokio](https://tokio.rs).

## Quick start

**1. Turn on the connection.** In the Eolas app, add a **Workflow SDK** node to your workflow. It needs no edges. Open it and press **Generate Keys**. You get:

- a **URL**: `wss://api.eolas.cloud/api/wf-external/<public token>`
- a **secret**, shown once. It can start runs on your account, so keep it out of your code and out of programs you give away

No Eolas account yet? [Create your first workflow](https://eolas.cloud/docs/getting-started).

**2. Run it:**

```rust,no_run
use std::{env, time::Duration};

use eolas_workflow_sdk::{json, Client};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = Client::new(env::var("EOLAS_WORKFLOW_URL")?, env::var("EOLAS_WORKFLOW_SECRET")?)?;

    let result = client.run_and_wait(json!({ "city": "Dublin" }), Duration::from_secs(300)).await?;
    if result.ok() {
        println!("{}", result.final_output);
    } else {
        println!("It failed: {}", result.error.unwrap_or_default());
    }
    Ok(())
}
```

`{ "city": "Dublin" }` becomes `{{input.city}}` in the workflow. Inputs can be a `json!`, a map or your own struct with `#[derive(Serialize)]`. Use `()` for none.

`result.outputs["reply"]` is the output of the step with the key `reply`. Prefer it to `final_output` in real code: it stays right when somebody adds a step at the end.

To try a workflow from this repository, set both environment variables and run:

```bash
cargo run --example run -- city=Dublin
```

## Follow a run

```rust,no_run
# use eolas_workflow_sdk::*;
# async fn example(client: Client) -> Result<()> {
let mut run = client.run(json!({ "topic": "solar panels" })).await?;

while let Some(event) = run.next().await {
    match event {
        Event::Text { delta, .. } => print!("{delta}"),
        Event::Node(node) => eprintln!("{}: {:?}", node.key, node.status),
        _ => {}
    }
}
let result = run.result().await?;
# Ok(())
# }
```

Events are kept until you ask for them, so you never miss the first ones. `run.cancel()` stops the run. To control it from another task, give that task `run.handle()`.

| `Event` | What it has |
|---|---|
| `Node` | A step's `key`, `status`, and `output` or `error` once there is one. `output` holds the first 300 characters; the result has all of it |
| `Text` | `node_key`, `delta`: the next piece of an agent's text |
| `InputRequested` | `node_key`, `message`, `fields`, `wants_files`, `required_files`: [answer it](#answer-a-step) |
| `RecordingRequested` | `node_key`: [send a recording](#answer-a-step) |
| `RecordingTranscribed` | `node_key`, `text`: what was said in it |
| `SpeechStarted` | `node_key`, `text`, `auto_play`, `require_confirmation`: a Text to Speech step speaks |
| `SpeechAudio` | `node_key`, `data`, `sample_rate`, `format`, `sequence`: a piece of that speech. The format `raw` is 16-bit mono PCM |
| `FileShown` | `node_key`, `filename`, `mime_type`, `data`: a file from a File Preview step |
| `VoiceStarted`, `Voice` | See [Voice calls](#voice-calls) |
| `Paused`, `Resumed` | Somebody paused the run in the Eolas app |
| `Refused` | `message`: Eolas refused something you sent. The run goes on |
| `Finished` | The same as `run.result()`. Always the last one |
| `Other` | `kind`, `raw`: a message this version doesn't know |

## Answer a step

Some steps wait for a person. Answer them while you follow the run:

```rust,no_run
# use eolas_workflow_sdk::*;
# fn example(run: &Run, event: Event, pdf: &[u8], wav: &[u8]) -> Result<()> {
match event {
    Event::InputRequested(ask) if ask.wants_files => run.send_files(&ask.node_key, &[("invoice.pdf", pdf)])?,
    // The names come from ask.fields.
    Event::InputRequested(ask) => run.resume(&ask.node_key, json!({ "decision": "yes" }))?,
    Event::RecordingRequested { node_key } => run.send_recording(&node_key, wav, "audio/wav")?,
    // When you have played it. The run waits two minutes at most.
    Event::SpeechStarted { node_key, require_confirmation: true, .. } => run.resume(&node_key, ())?,
    _ => {}
}
# Ok(())
# }
```

Recordings can be WebM, Ogg, WAV, MP3, MP4 or FLAC files.

## Voice calls

When a run reaches a **Realtime Speech** step, you get a `VoiceSession`. Sound is mono `i16` samples at 24 kHz in both directions. `microphone` and `speaker` stand for the audio library you use, such as [cpal](https://crates.io/crates/cpal):

```rust,no_run
# use eolas_workflow_sdk::*;
# struct Speaker;
# impl Speaker { fn play(&self, _: Vec<i16>) {} fn stop(&self) {} }
# async fn example(mut run: Run, speaker: Speaker, microphone: tokio::sync::mpsc::Receiver<Vec<i16>>) -> Result<()> {
# let mut microphone = Some(microphone);
while let Some(event) = run.next().await {
    match event {
        Event::VoiceStarted(call) => {
            call.start().await?;
            let mut microphone = microphone.take().expect("one call");
            tokio::spawn(async move {
                while let Some(samples) = microphone.recv().await {
                    if call.ended() || call.send_audio(&samples).is_err() {
                        break;
                    }
                }
            });
        }
        Event::Voice(VoiceEvent::Audio { samples, .. }) => speaker.play(samples),
        Event::Voice(VoiceEvent::UserSpeaking) => speaker.stop(), // They interrupt the assistant.
        Event::Voice(VoiceEvent::Transcript(turn)) => println!("{}", turn.text),
        _ => {}
    }
}
# Ok(())
# }
```

| Method | What it does |
|---|---|
| `start()` | Begins the call. `start_compact()` uses a third of the data, for slow connections |
| `send_audio(samples)` | Sends sound from the microphone |
| `send_text(text)` | Says something in writing |
| `interrupt(played)` | Stops the assistant's answer |
| `commit()`, `clear()` | Ends the person's turn, or forgets what they said, if your step doesn't detect turns itself |
| `end()` | Hangs up. The run goes on with the transcript |

## Apps and visitors

Anybody can read what's inside a program or a page you give away, so **the secret stays on your server**. The server gives out access instead.

**People who are signed in** get a token for one connection. They see and control only the runs they start, but choose the inputs, and can see every step's output:

```rust,no_run
# use {eolas_workflow_sdk::*, std::time::Duration};
# fn example(public_token: &str, secret: &str) -> Result<()> {
let token = create_access_token(public_token, secret, Duration::from_secs(60), Scope::OwnRuns)?;
# Ok(())
# }
```

**Visitors you don't know** get access to one run, with inputs you choose. They can't read or change them, or start another run:

```rust,no_run
# use {eolas_workflow_sdk::*, std::time::Duration};
# fn example(client: &Client) -> Result<()> {
let access = client.visitor_access(json!({ "instructions": "You answer the phone at a tea shop." }), Duration::from_secs(300))?;
// Send it to the page or the app as JSON: { url, token, inputs }
# Ok(())
# }
```

Connect with them from a page with the [JavaScript SDK](https://github.com/eolascloud/workflow-sdk-js), from an app with the [Flutter SDK](https://github.com/eolascloud/workflow-sdk-flutter), or from another Rust program:

```rust,no_run
# use eolas_workflow_sdk::*;
# async fn token_from_my_server() -> std::result::Result<String, std::io::Error> { Ok(String::new()) }
# fn example(url: &str) -> Result<()> {
let client = Client::builder(url).token_provider(|| token_from_my_server()).build()?;
# Ok(())
# }
```

Every run uses your credits, so limit how often one person can ask your server for access.

## Webhooks

A webhook starts a run with one HTTP request and doesn't wait for the result. In the app, open the workflow, choose **Edit** and press **Generate Webhook URL**. The URL is a password: keep it on your server.

```rust,no_run
# use eolas_workflow_sdk::*;
# async fn example(webhook_url: &str, signing_secret: &str) -> Result<()> {
let receipt = trigger_webhook(webhook_url, json!({ "orderId": 1042 }), Some(signing_secret)).await?;
println!("{}", receipt.run_id);
# Ok(())
# }
```

Pass `None` unless **signed requests** is on (Eolas format). See [Webhooks](https://eolas.cloud/docs/webhooks).

## Errors

A run that **fails inside the workflow** is not an `Error`. Check `result.ok()` and `result.error`.

| `Error` | Meaning |
|---|---|
| `RunRefused` | Eolas didn't start the run, for instance because your credits are used up |
| `Refused` | Eolas refused the connection or the webhook, with an HTTP `status`: see below |
| `Unreachable` | Eolas couldn't be reached |
| `ConnectionLost` | The connection ended. The run goes on in Eolas |
| `TimedOut` | It took longer than you allowed. `run_and_wait` then cancels the run |
| `InvalidArgument` | Something you passed can't work, such as a wrong URL |

| `status` | Meaning |
|---|---|
| 401 | The secret, or the webhook's signature, is wrong, or the token expired. Also check your clock |
| 402 | Webhook: your credits are used up |
| 403 | The token was already used, or the Workflow SDK node doesn't allow this origin or IP address |
| 404 | Eolas doesn't know this URL. Generate the keys, or the webhook URL, again |
| 429 | Too many requests: wait a little and try again |

These messages are written for you. Don't show them to visitors.

## Good to know

- **One client is enough.** Clone it freely: clones share one connection, and many runs can use it at the same time. It closes when the last clone and the last run are dropped, or with `close()`.
- **Lost connections.** `run.next()` then returns `None` and `run.result()` fails with `ConnectionLost`. The next `client.run()` connects again by itself. A run can't be followed again from a new connection, so have the workflow save its result if you can't afford to lose it.
- **If you list allowed origins** in the Workflow SDK node, pass yours with `Client::builder(url).origin("https://www.example.com")`.
- **Treat outputs as untrusted.** An agent's text can contain whatever somebody asked it to write. Escape it before you put it in a page. The same goes for the name of a file the workflow shows, so don't use it as a path.
- **Limits:** about 60 new connections a minute from one IP address, and 4 MB for one message to Eolas, which is a recording or a set of files of about 3 MB. How many runs work at the same time depends on [your plan](https://eolas.cloud/docs/plans).

## Help

- [Live connections](https://eolas.cloud/docs/live-connections): the full guide, with the protocol
- [Inputs and forms](https://eolas.cloud/docs/inputs), [variables](https://eolas.cloud/docs/variables), [webhooks](https://eolas.cloud/docs/webhooks), [security](https://eolas.cloud/docs/security)
- [Support](https://eolas.cloud/support)

To work on the SDK itself: `cargo test`.

## License

[MIT](LICENSE)
