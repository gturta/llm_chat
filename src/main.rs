use std::io::{self, Read, IsTerminal};
use tracing_subscriber::{fmt, EnvFilter};
use futures::StreamExt;

use crate::azure::{MessageRole, AzureCompletions};

mod error;
mod azure;

#[tokio::main]
async fn main() {
    //setup tracing
    let subscriber = fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .finish();
    tracing::subscriber::set_global_default(subscriber).expect("Tracing subscriber setup failed");

    let mut completions = AzureCompletions::new();

    //oneshot piped mode
    if !io::stdin().is_terminal() {
        let mut input = String::new();
        io::stdin().read_to_string(&mut input).unwrap();

        if !input.trim().is_empty() {
            completions.add_message(MessageRole::User, &input);
            let mut output = completions.send().await;
            while let Some(Ok(event)) = output.next().await {
                print!("{}",event);
            }
            println!("\n");
        }

        return;
    }
    //interactive mode
    loop {
        println!("Input query:");
        let mut input = String::new();
        std::io::stdin().read_line(&mut input).unwrap();
        if !input.trim().is_empty() {
            completions.add_message(MessageRole::User, &input);
            let mut llm_answer = String::new();
            {
                let mut output = completions.send().await;
                while let Some(Ok(line)) = output.next().await {
                    print!("{}",line);
                    llm_answer.push_str(&line.to_string());
                }
                println!("\n");
            }
            //add the response in history
            completions.add_message(MessageRole::Assistant, &llm_answer);
        }
    }
}

