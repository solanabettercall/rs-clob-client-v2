use async_stream::try_stream;
use futures::{SinkExt as _, Stream, StreamExt as _};
use tokio::time::{Instant, sleep_until};
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::{Message, Utf8Bytes};

use super::config::Config;
use super::error::WsError;
use crate::Result;

/// Opens one fail-fast WebSocket session and sends its initial message.
pub(crate) async fn connect(
    endpoint: &str,
    initial_message: String,
    config: &Config,
) -> Result<impl Stream<Item = Result<Utf8Bytes>> + use<>> {
    let (mut websocket, _) = connect_async(endpoint).await?;
    websocket
        .send(Message::Text(initial_message.into()))
        .await?;

    let heartbeat_interval = config.heartbeat_interval;
    let heartbeat_timeout = config.heartbeat_timeout;

    Ok(try_stream! {
        let first_ping_at = Instant::now() + heartbeat_interval;
        let ping = sleep_until(first_ping_at);
        let pong_deadline = sleep_until(first_ping_at + heartbeat_timeout);
        tokio::pin!(ping);
        tokio::pin!(pong_deadline);

        loop {
            let text: Result<Option<Utf8Bytes>> = tokio::select! {
                () = &mut pong_deadline => Err(WsError::Timeout.into()),
                () = &mut ping => {
                    match websocket.send(Message::Text("PING".into())).await {
                        Ok(()) => {
                            ping.as_mut().reset(Instant::now() + heartbeat_interval);
                            Ok(None)
                        }
                        Err(error) => Err(error.into()),
                    }
                }
                message = websocket.next() => {
                    match message {
                        Some(Ok(Message::Text(text))) if text == "PONG" => {
                            pong_deadline
                                .as_mut()
                                .reset(ping.as_ref().deadline() + heartbeat_timeout);
                            Ok(None)
                        }
                        Some(Ok(Message::Text(text))) => Ok(Some(text)),
                        Some(Ok(Message::Close(_))) => {
                            match websocket.flush().await {
                                Ok(()) => Err(WsError::ConnectionClosed.into()),
                                Err(error) => Err(error.into()),
                            }
                        }
                        None => {
                            Err(WsError::ConnectionClosed.into())
                        }
                        Some(Ok(_)) => Ok(None),
                        Some(Err(error)) => Err(error.into()),
                    }
                }
            };
            if let Some(text) = text? {
                yield text;
            }
        }
    })
}
