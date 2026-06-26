pub mod stream_decoder;
use crate::error::AppError;
use serde::Serialize;
use futures::{Stream, TryStreamExt};
use tracing::debug;
use stream_decoder::{StreamDecoder, StreamEvent};
use tokio_util::{
    codec::FramedRead, 
    io::StreamReader
};

pub struct AzureCompletions {
    uri: String,
    api_key: String,
    model: String,
    messages: Vec<Message>,
    http_client: reqwest::Client,
}

#[derive(Serialize)]
pub enum MessageRole {
    // #[serde(rename="system")]
    // System,
    #[serde(rename="user")]
    User,
    #[serde(rename="assistant")]
    Assistant,
    // #[serde(rename="tool")]
    // Tool,
}

#[derive(Serialize)]
pub struct Message {
    role: MessageRole,
    content: String,
}
#[derive(Serialize)]
struct CompletionRequest<'a> {
    messages: &'a Vec<Message>,
    model: &'a str,
    max_completion_tokens: u32,
    reasoning_effort: String,
    stream: bool,
    #[serde(rename="stream_options")]
    chat_completion_steam_options: ChatCompletionStreamOptions,
}
#[derive(Serialize)]
struct ChatCompletionStreamOptions {
    include_usage: bool,
}

impl AzureCompletions{
    pub fn new() -> Self {
        AzureCompletions {
            uri: std::env::var("AZURE_URI").expect("AZURE_URI should be set in env"),
            api_key: std::env::var("AZURE_KEY").expect("AZURE_KEY should be set in env"),
            model: std::env::var("AZURE_MODEL").expect("AZURE_MODEL should be set in env"),
            messages: Vec::new(),
            http_client: reqwest::Client::new(),
        }
    }
    pub fn add_message(&mut self, role: MessageRole, message: &str) {
        self.messages.push( Message{role, content: message.to_string()} );
    }

    pub async fn send(&self) -> impl Stream<Item = Result<StreamEvent, AppError>> {
        let llm_request = CompletionRequest {
            messages: &self.messages,
            model: &self.model,
            max_completion_tokens: 4096,
            reasoning_effort: "medium".to_string(),
            stream: true,
            chat_completion_steam_options: ChatCompletionStreamOptions{ include_usage: true },
        };
        let request_json = serde_json::to_string(&llm_request).unwrap();
        debug!("REQUEST: --->\n{}\n<---\n", request_json);

        let res = self.http_client.post(self.uri.clone())
            .header("Content-Type", "application/json")
            .header("Authorization", format!("Bearer {}", self.api_key))
            .body(request_json)
            .send().await.unwrap();
        //transform the Stream from reqwest to a AsyncRead
        //for this we need to map the reqwest's error to a std::io::Error
        let input = StreamReader::new(res.bytes_stream().map_err(std::io::Error::other));
        let decoder = StreamDecoder{};
        //i want to have AppError, so map the std::io::Error to AppError
        FramedRead::new(input, decoder).map_err(AppError::from)
    }
}


