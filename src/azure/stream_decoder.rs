use crate::azure::AppError;
use bytes::BytesMut;
use serde::Deserialize;
use tokio_util::codec::Decoder;
use std::io;
use tracing::trace;

#[derive(Deserialize)]
pub enum StreamEvent {
    Data(EventData),
    #[serde(rename="error")]
    Error(EventError),
    Done,
}

impl std::fmt::Display for StreamEvent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StreamEvent::Data(event_data) => {
                for choice in &event_data.choices {
                    if let Some(content) = &choice.delta.content {
                        let _ = write!(f, "{}", content);
                    }
                }
                if let Some(usage) = &event_data.usage {
                    let _ = writeln!(f, "\n---\nTokens: {} (input: {}, output: {})", 
                        usage.total_tokens, usage.prompt_tokens, usage.completion_tokens);
                }
                Ok(())
            },
            StreamEvent::Error(event_error) => write!(f, "Azure Error: code: {}, message: {}",
                event_error.code, event_error.message),
            StreamEvent::Done => Ok(()),
        }
    }
}

#[derive(Deserialize, Debug)]
pub struct EventData {
    choices: Vec<EventChoice>,
    usage: Option<ChoiceUsage>,
}
#[derive(Deserialize, Debug)]
struct EventChoice {
    delta: EventChoiceDelta,
}
#[derive(Deserialize, Debug)]
struct EventChoiceDelta {
    content: Option<String>,
}
#[derive(Deserialize, Debug)]
struct ChoiceUsage {
    prompt_tokens: u32,
    completion_tokens: u32,
    total_tokens: u32,
}
#[derive(Deserialize)]
pub struct EventError {
    message: String,
    code: String,
}

pub struct StreamDecoder {
}

impl Decoder for StreamDecoder {
    type Item = StreamEvent;
    type Error = AppError;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        //SSE parsing: https://html.spec.whatwg.org/multipage/server-sent-events.html#event-stream-interpretation
        let frame_separator = b"\n\n";
        let data_prefix = b"data: ";
        trace!("DECODE: {:?}", src);

        //check for \n\n separator, if it does not exist then we don't have a full frame
        let Some(end_pos) = src.windows(2).position(|w| w == frame_separator) else {
            //could be an Azure Error or an incomplete frame
            if let Ok(error) = serde_json::from_slice::<StreamEvent>(src) {
                src.clear();
                return Ok(Some(error));
            }
            //incomplete frame
            return Ok(None);
        };
        //data blocks
        let mut event_buf = src.split_to(end_pos+2);
        event_buf.truncate(event_buf.len()-2); //remove the last \n
        //check for data block
        if let Some(data) = event_buf.strip_prefix(data_prefix) {
            match serde_json::from_slice::<EventData>(data) {
                Ok(event) => {
                    //src.advance(end_pos + frame_separator.len());
                    return Ok(Some(StreamEvent::Data(event)));
                },
                Err(err) => {
                    return Err(AppError::Io( io::Error::new(io::ErrorKind::InvalidData, err)));
                },
            }
        }


        Ok(None)
    }
}

#[cfg(test)]
mod tests {

    use super::*;
    use futures::{Stream, StreamExt};
    use bytes::BytesMut;

    fn get_input() -> impl Stream<Item = Result<BytesMut, reqwest::Error>> {
        futures::stream::iter(vec![
            Ok(BytesMut::from("data: {\"choices\":[],\"created\":0,\"id\":\"\",\"model\":\"\",\"object\":\"\",\"prompt_filter_results\":[{\"prompt_index\":0,\"content_filter_results\":{\"hate\":{\"filtered\":false,\"severity\":\"safe\"},\"jailbreak\":{\"filtered\":false,\"detected\":false},\"self_harm\":{\"filtered\":false,\"severity\":\"safe\"},\"sexual\":{\"filtered\":false,\"severity\":\"safe\"},\"violence\":{\"filtered\":false,\"severity\":\"safe\"}}}]}\n\ndata: {\"choices\":[{\"content_filter_results\":{},\"delta\":{\"content\":\"\",\"refusal\":null,\"role\":\"assistant\"},\"finish_reason\":null,\"index\":0,\"logprobs\":null}],\"created\":1782383935,\"id\":\"chatcmpl-DublvsNqyNJOHsbTXcgKUvO9knKVL\",\"model\":\"gpt-5.4-nano-2026-03-17\",\"obfuscation\":\"gzl\",\"object\":\"chat.completion.chunk\",\"service_tier\":\"default\",\"system_fingerprint\":null,\"usage\":null}\n\n")),
            Ok(BytesMut::from("data: {\"choices\":[{\"content_filter_results\":{\"hate\":{\"filtered\":false,\"severity\":\"safe\"},\"self_harm\":{\"filtered\":false,\"severity\":\"safe\"},\"sexual\":{\"filtered\":false,\"severity\":\"safe\"},\"violence\":{\"filtered\":false,\"severity\":\"safe\"}},\"delta\":{\"content\":\"am\"},\"finish_reason\":null,\"index\":0,\"logprobs\":null}],\"created\":1782383935,\"id\":\"chatcmpl-DublvsNqyNJOHsbTXcgKUvO9knKVL\",\"model\":\"gpt-5.4-nano-2026-03-17\",\"obfuscation\":\"jwB\",\"object\":\"chat.completion.chunk\",\"service_tier\":\"default\",\"system_fingerprint\":null,\"usage\":null}\n\ndata: {\"choices\":[{\"content_filter_results\":{\"hate\":{\"filtered\":false,\"severity\":\"safe\"},\"self_harm\":{\"filtered\":false,\"severity\":\"safe\"},\"sexual\":{\"filtered\":false,\"severity\":\"safe\"},\"violence\":{\"filtered\":false,\"severity\":\"safe\"}},\"delta\":{\"content\":\" int\"},\"finish_reason\":null,\"index\":0,\"logprobs\":null}],\"created\":1782383935,\"id\":\"chatcmpl-DublvsNqyNJOHsbTXcgKUvO9knKVL\",\"model\":\"gpt-5.4-nano-2026-03-17\",\"obfuscation\":\"N\",\"object\":\"chat.completion.chunk\",\"service_tier\":\"default\",\"system_fingerprint\":null,\"usage\":null}\n\ndata: {\"choices\":[{\"content_filter_results\":{\"hate\":{\"filtered\":false,\"severity\":\"safe\"},\"self_harm\":{\"filtered\":false,\"severity\":\"safe\"},\"sexual\":{\"filtered\":false,\"severity\":\"safe\"},\"violence\":{\"filtered\":false,\"severity\":\"safe\"}},\"delta\":{\"content\":\"eles\"},\"finish_reason\":null,\"index\":0,\"logprobs\":null}],\"created\":1782383935,\"id\":\"chatcmpl-DublvsNqyNJOHsbTXcgKUvO9knKVL\",\"model\":\"gpt-5.4-nano-2026-03-17\",\"obfuscation\":\"u\",\"object\":\"chat.completion.chunk\",\"service_tier\":\"default\",\"system_fingerprint\":null,\"usage\":null}\n\ndata: {\"choices\":[{\"content_filter_results\":{\"hate\":{\"filtered\":false,\"severity\":\"safe\"},\"self_harm\":{\"filtered\":false,\"severity\":\"safe\"},\"sexual\":{\"filtered\":false,\"severity\":\"safe\"},\"violence\":{\"filtered\":false,\"severity\":\"safe\"}},\"delta\":{\"content\":\",\"},\"finish_reason\":null,\"index\":0,\"logprobs\":null}],\"created\":1782383935,\"id\":\"chatcmpl-DublvsNqyNJOHsbTXcgKUvO9knKVL\",\"model\":\"gpt-5.4-nano-2026-03-17\",\"obfuscation\":\"GL6b\",\"object\":\"chat.completion.chunk\",\"service_tier\":\"default\",\"system_fingerprint\":null,\"usage\":null}\n\ndata: {\"choices\":[{\"content_filter_results\":{\"hate\":{\"filtered\":false,\"severity\":\"safe\"},\"self_harm\":{\"filtered\":false,\"severity\":\"safe\"},\"sexual\":{\"filtered\":false,\"severity\":\"safe\"},\"violence\":{\"filtered\":false,\"severity\":\"safe\"}},\"delta\":{\"content\":\" sa\"},\"finish_reason\":null,\"index\":0,\"logprobs\":null}],\"created\":1782383935,\"id\":\"chatcmpl-DublvsNqyNJOHsbTXcgKUvO9knKVL\",\"model\":\"gpt-5.4-nano-2026-03-17\",\"obfuscation\":\"5j\",\"object\":\"chat.completion.chunk\",\"service_tier\":\"default\",\"system_fingerprint\":null,\"usage\":null}\n\ndata: {\"choices\":[{\"content_filter_results\":{\"hate\":{\"filtered\":false,\"severity\":\"safe\"},\"self_harm\":{\"filtered\":false,\"severity\":\"safe\"},\"sexual\":{\"filtered\":false,\"severity\":\"safe\"},\"violence\":{\"filtered\":false,\"severity\":\"safe\"}},\"delta\":{\"content\":\" trait\"},\"finish_reason\":null,\"index\":0,\"logprobs\":null}],\"created\":1782383935,\"id\":\"chatcmpl-DublvsNqyNJOHsbTXcgKUvO9knKVL\",\"model\":\"gpt-5.4-nano-2026-03-17\",\"obfuscation\":\"SMcUphwswrQKV2z\",\"object\":\"chat.completion.chunk\",\"service_tier\":\"default\",\"system_fingerprint\":null,\"usage\":null}\n\ndata: {\"choices\":[{\"content_filter_results\":{\"hate\":{\"filtered\":false,\"severity\":\"safe\"},\"self_harm\":{\"filtered\":false,\"severity\":\"safe\"},\"sexual\":{\"filtered\":false,\"severity\":\"safe\"},\"violence\":{\"filtered\":false,\"severity\":\"safe\"}},\"delta\":{\"content\":\"i\"},\"finish_reason\":null,\"index\":0,\"logprobs\":null}],\"created\":1782383935,\"id\":\"chatcmpl-DublvsNqyNJOHsbTXcgKUvO9knKVL\",\"model\":\"gpt-5.4-nano-2026-03-17\",\"obfuscation\":\"PWwm\",\"object\":\"chat.completion.chunk\",\"service_tier\":\"default\",\"system_fingerprint\":null,\"usage\":null}\n\ndata: {\"choices\":[{\"content_filter_results\":{},\"delta\":{},\"finish_reason\":\"stop\",\"index\":0,\"logprobs\":null}],\"created\":1782383935,\"id\":\"chatcmpl-DublvsNqyNJOHsbTXcgKUvO9knKVL\",\"model\":\"gpt-5.4-nano-2026-03-17\",\"obfuscation\":\"Pl7gWfLtY1YCvsz\",\"object\":\"chat.completion.chunk\",\"service_tier\":\"default\",\"system_fingerprint\":null,\"usage\":null}\n\n")),
            Ok(BytesMut::from("data: {\"choices\":[],\"created\":1782383935,\"id\":\"chatcmpl-DublvsNqyNJOHsbTXcgKUvO9knKVL\",\"latency_checkpoint\":{\"engine_tbt_ms\":6,\"engine_ttft_ms\":31,\"engine_ttlt_ms\":97,\"pre_inference_ms\":86,\"service_tbt_ms\":10,\"service_ttft_ms\":464,\"service_ttlt_ms\":560,\"total_duration_ms\":480,\"user_visible_ttft_ms\":378},\"model\":\"gpt-5.4-nano-2026-03-17\",\"obfuscation\":\"PpmhBi3Wk5\",\"object\":\"chat.completion.chunk\",\"service_tier\":\"default\",\"system_fingerprint\":null,\"usage\":{\"completion_tokens\":11,\"completion_tokens_details\":{\"accepted_prediction_tokens\":0,\"audio_tokens\":0,\"reasoning_tokens\":0,\"rejected_prediction_tokens\":0},\"prompt_tokens\":36,\"prompt_tokens_details\":{\"audio_tokens\":0,\"cached_tokens\":0},\"total_tokens\":47}}\n\ndata: [DONE]\n\n"))
        ])
    }

    #[tokio::test]
    async fn test_frame_parsing2() {
        let mut input = get_input();
        let mut buffer = String::new();
        let mut decoder = StreamDecoder{};
        while let Some(item) = input.next().await {
            let mut input_buffer = item.unwrap();
            while let Ok(Some(event)) = decoder.decode(&mut input_buffer) {
                match event {
                    StreamEvent::Data(data) => {
                        for c in data.choices {
                            buffer.push_str(&c.delta.content.unwrap_or_default());
                        }
                    },
                    StreamEvent::Error(_) => panic!("Should not get error"),
                    StreamEvent::Done => break,
                }
            }
        }
        assert_eq!(buffer, "am inteles, sa traiti");
    }

    #[test]
    fn test_azure_error() {
        let mut input = BytesMut::from("{\"error\":{\"code\":\"404\",\"message\": \"Resource not found\"}}");
        let mut decoder = StreamDecoder{};
        let mut count = 0;
        while let Ok(Some(event))  = decoder.decode(&mut input){
            assert!(matches!(event, StreamEvent::Error(err)
                    if err.message == "Resource not found"
                    && err.code == "404"));
            count += 1;
            assert!(count == 1, "Buffer not consumed");
        }
    }

}
