//! Runs any workflow from the command line, and asks you what it asks.
//!
//!     export EOLAS_WORKFLOW_URL='wss://api.eolas.cloud/api/wf-external/…'
//!     export EOLAS_WORKFLOW_SECRET='…'
//!     cargo run --example run -- city=Dublin

use std::io::Write;

use eolas_workflow_sdk::{Client, Event, NodeStatus};
use serde_json::{Map, Value};
use tokio::io::{stdin, AsyncBufReadExt, BufReader};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = Client::new(std::env::var("EOLAS_WORKFLOW_URL")?, std::env::var("EOLAS_WORKFLOW_SECRET")?)?;
    let inputs: Map<String, Value> =
        std::env::args().skip(1).filter_map(|arg| arg.split_once('=').map(|(key, value)| (key.into(), value.into()))).collect();
    let info = client.connect().await?;
    println!("{} (inputs: {})", info.title, info.inputs.iter().map(|i| i.key.as_str()).collect::<Vec<_>>().join(", "));

    let mut answers = BufReader::new(stdin()).lines();
    let mut run = client.run(inputs).await?;
    while let Some(event) = run.next().await {
        match event {
            Event::Text { delta, .. } => {
                print!("{delta}");
                std::io::stdout().flush()?;
            }
            Event::Node(node) if node.status != NodeStatus::Running => println!("[{:?}] {}", node.status, node.key),
            Event::InputRequested(ask) if !ask.wants_files => {
                println!("{}", ask.message);
                let mut form = Map::new();
                for field in &ask.fields {
                    let key = field["key"].as_str().unwrap_or_default();
                    print!("{}: ", field["label"].as_str().unwrap_or(key));
                    std::io::stdout().flush()?;
                    form.insert(key.into(), answers.next_line().await?.unwrap_or_default().into());
                }
                run.resume(&ask.node_key, form)?;
            }
            Event::Refused { message } => eprintln!("Eolas: {message}"),
            _ => {}
        }
    }
    let result = run.result().await?;
    if let Some(error) = result.error {
        return Err(error.into());
    }
    println!("\n{}", result.final_output);
    Ok(())
}
