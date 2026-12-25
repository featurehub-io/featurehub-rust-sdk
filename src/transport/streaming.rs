//! Streaming from FeatureHub Edge (featurehub-protocol.yaml `featurehub_edge.streaming`).

use std::hash::{BuildHasher, RandomState};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use futures_util::StreamExt;
use reqwest::header::{HeaderValue, ACCEPT, CONTENT_TYPE};
use tokio::task::AbortHandle;
use tokio::time::{sleep, timeout, Instant};

use super::edge::{EdgeUrl, CONTEXT_HEADER};
use super::polling::describe;
use super::sse::{Event, Parser};
use super::{Transport, TransportTarget};
use crate::repository::{Applied, FeatureRepository, SourceContext};

/// After this many connections in a row that end early, say so.
const SHORT_CONNECTIONS_WARNING: u32 = 3;
/// The shortest network delay a server's `retry:` field can ask for.
const MIN_SERVER_RETRY: Duration = Duration::from_secs(1);

/// Streams from FeatureHub Edge.
pub(crate) struct StreamingTransport {
    streamer: Arc<Streamer>,
    task: Mutex<Task>,
}

#[derive(Default)]
struct Task {
    running: Option<AbortHandle>,
    closed: bool,
}

struct Streamer {
    target: TransportTarget,
    url: EdgeUrl,
    api_key: String,
}

impl StreamingTransport {
    pub(crate) fn new(target: &TransportTarget, host: &str, api_key: &str) -> Self {
        let streamer =
            Streamer { target: target.clone(), url: EdgeUrl::new(host), api_key: api_key.to_owned() };
        Self { streamer: Arc::new(streamer), task: Mutex::default() }
    }
}

#[async_trait]
impl Transport for StreamingTransport {
    async fn start(&self) {
        let mut task = self.task.lock().unwrap_or_else(PoisonError::into_inner);
        if !task.closed {
            let streamer = self.streamer.clone();
            task.running = Some(tokio::spawn(async move { streamer.run().await }).abort_handle());
        }
    }

    /// The stream follows the repository's context by itself, and never stops trying to fetch it.
    async fn context_changed(&self) {}

    fn close(&self) {
        let mut task = self.task.lock().unwrap_or_else(PoisonError::into_inner);
        task.closed = true;
        if let Some(running) = task.running.take() {
            running.abort();
        }
    }
}

impl Drop for StreamingTransport {
    fn drop(&mut self) {
        self.close();
    }
}

/// How a connection ended.
enum End {
    /// For good. The repository has been told.
    Stopped,
    /// With an HTTP status other than 200.
    Status(u16),
    /// Without becoming an event stream.
    NotOpened(String),
    /// After it was opened, with a bye or without one.
    Closed { bye: bool, reason: String },
}

/// What an event asks of the connection.
enum Next {
    Continue,
    Bye,
    Stop,
}

/// The last event id (`last_event_id`).
#[derive(Default)]
struct LastEventId {
    id: Option<String>,
    /// An event could not be read, or was not applied because a new context's full set had not arrived: no id is kept
    /// until every feature has arrived, as Edge would take it that everything before it had.
    needs_full_set: bool,
}

/// What a connection leaves for those after it.
#[derive(Default)]
struct Progress {
    last_event: LastEventId,
    /// The server's `retry:` field.
    server_retry: Option<Duration>,
    /// The current connection has delivered an event that shows it works.
    works: bool,
}

impl Streamer {
    async fn run(&self) {
        let policy = &self.target.reconnect_policy;
        let mut status = self.target.repository.watch();
        let mut progress = Progress::default();
        let mut epoch = None;
        let mut failures = 0u32;
        let mut short_connections = 0u32;
        let mut warned = false;

        loop {
            let context = self.target.repository.context();
            if epoch.replace(context.epoch) != Some(context.epoch) {
                // they belong to the last context: this one's connection finds out for itself
                let needs_full_set = self.target.repository.status().awaiting_context;
                progress.last_event = LastEventId { id: None, needs_full_set };
                failures = 0;
            }
            let new_context = |status: &crate::repository::Status| status.epoch != context.epoch;

            progress.works = false;
            let started = Instant::now();
            let end = tokio::select! {
                end = self.connect(&context, &mut progress) => end,
                _ = status.wait_for(new_context) => continue,
            };

            let network_delay = progress.server_retry.unwrap_or(policy.network_delay);
            let lasted = started.elapsed() >= self.target.limits.short_connection;
            if progress.works && lasted {
                failures = 0;
            }
            let (clean, base, reason) = match end {
                End::Stopped => return,
                End::Status(code) if (400..500).contains(&code) || !(policy.retry_status)(code) => {
                    if !self.target.repository.connection_failed_at(epoch) {
                        continue;
                    }
                    log::error!("FeatureHub rejected the stream with status {code}");
                    return;
                }
                End::Status(code) => (false, policy.status_delay, format!("status {code}")),
                End::NotOpened(reason) => (false, network_delay, reason),
                End::Closed { bye, reason } => {
                    if lasted {
                        short_connections = 0;
                        warned = false;
                    } else {
                        short_connections += 1;
                    }
                    (bye && lasted, network_delay, reason)
                }
            };
            if short_connections >= SHORT_CONNECTIONS_WARNING && !warned {
                warned = true;
                log::warn!(
                    "{short_connections} streaming connections in a row ended within {:?}: FeatureHub does not end \
                     them that soon, so something in front of it is. Event streams must not be cached",
                    self.target.limits.short_connection
                );
            }

            if clean {
                log::debug!("FeatureHub ended the stream, reconnecting");
            } else {
                failures = failures.saturating_add(1);
                if policy.max_attempts.is_some_and(|max| failures >= max) {
                    if !self.target.repository.connection_failed_at(epoch) {
                        continue;
                    }
                    log::error!("the stream failed {failures} times in a row, giving up: {reason}");
                    return;
                }
                log::warn!("the stream failed, reconnecting: {reason}");
            }
            let delay = policy.delay(base, failures.max(1), random());
            tokio::select! {
                () = sleep(delay) => {}
                _ = status.wait_for(new_context) => {}
            }
        }
    }

    async fn connect(&self, context: &SourceContext, progress: &mut Progress) -> End {
        let target = &self.target;
        let mut request = target
            .http_client
            .get(self.url.streaming(&self.api_key, context))
            .header(ACCEPT, "text/event-stream")
            .headers(target.headers.clone());
        if !context.header.is_empty() {
            request = request.header(CONTEXT_HEADER, &context.header);
        }
        let id = progress.last_event.id.as_ref().filter(|id| !id.is_empty());
        if let Some(id) = id.and_then(|id| HeaderValue::from_bytes(id.as_bytes()).ok()) {
            request = request.header("last-event-id", id);
        }

        let response = match target.connect_timeout {
            Some(limit) => match timeout(limit, request.send()).await {
                Ok(response) => response,
                Err(_) => return End::NotOpened(format!("no answer within {limit:?}")),
            },
            None => request.send().await,
        };
        let response = match response {
            Ok(response) => response,
            Err(error) => return End::NotOpened(describe(error)),
        };
        if response.status() != 200 {
            return End::Status(response.status().as_u16());
        }
        if let Some(content_type) = response.headers().get(CONTENT_TYPE) {
            let content_type = String::from_utf8_lossy(content_type.as_bytes()).to_ascii_lowercase();
            if content_type.split(';').next().map(str::trim) != Some("text/event-stream") {
                // without what it is: a proxy's own words can repeat the URL (`request_url.in_logs`)
                return End::NotOpened("the response is not an event stream: check its Content-Type".into());
            }
        }

        let mut parser = Parser::default();
        let mut stream = response.bytes_stream();
        loop {
            let chunk = match target.read_timeout {
                Some(limit) => match timeout(limit, stream.next()).await {
                    Ok(chunk) => chunk,
                    Err(_) => return End::Closed { bye: false, reason: format!("no data for {limit:?}") },
                },
                None => stream.next().await,
            };
            let bytes = match chunk {
                Some(Ok(bytes)) => bytes,
                Some(Err(error)) => return End::Closed { bye: false, reason: describe(error) },
                None => return End::Closed { bye: false, reason: "the stream ended".into() },
            };
            for event in parser.push(&bytes) {
                match handle(&target.repository, context, event, progress) {
                    Next::Continue => {}
                    Next::Bye => {
                        progress.server_retry = server_retry(&parser).or(progress.server_retry);
                        return End::Closed { bye: true, reason: "it ended early".into() };
                    }
                    Next::Stop => return End::Stopped,
                }
            }
            progress.server_retry = server_retry(&parser).or(progress.server_retry);
        }
    }
}

fn server_retry(parser: &Parser) -> Option<Duration> {
    parser.retry.map(|retry| Duration::from_millis(retry).max(MIN_SERVER_RETRY))
}

fn random() -> f64 {
    (RandomState::new().hash_one(0) >> 11) as f64 / (1u64 << 53) as f64
}

fn handle(
    repository: &FeatureRepository,
    context: &SourceContext,
    event: Event,
    progress: &mut Progress,
) -> Next {
    let last_event = &mut progress.last_event;
    match repository.apply_event_at(Some(context.epoch), &event.name, &event.data) {
        Applied::Stop => return Next::Stop,
        Applied::Unreadable => {
            // the next connection asks for every feature: an id would say this event had been received
            *last_event = LastEventId { id: None, needs_full_set: true };
            return Next::Continue;
        }
        Applied::FullSet => last_event.needs_full_set = false,
        Applied::Other => {}
    }
    if let (Some(id), false) = (event.id, last_event.needs_full_set) {
        last_event.id = Some(id);
    }
    let known = ["ack", "features", "feature", "delete_feature", "config", "bye"];
    progress.works |= known.contains(&event.name.as_str());
    if event.name == "bye" {
        Next::Bye
    } else {
        Next::Continue
    }
}

#[cfg(test)]
mod tests {
    use super::super::ReconnectPolicy;
    use super::*;

    #[test]
    fn waits_grow_to_the_maximum_and_never_vanish() {
        let policy = ReconnectPolicy { max_delay: Duration::from_secs(20), ..Default::default() };
        let seconds = |failures| policy.delay(policy.network_delay, failures, 0.0).as_secs();
        assert_eq!([1, 2, 3, 4, 5, u32::MAX].map(seconds), [3, 6, 12, 20, 20, 20]);
        assert_eq!(policy.delay(policy.network_delay, 2, 1.0), Duration::from_millis(4500));

        let tight = ReconnectPolicy { max_delay: Duration::from_nanos(1), jitter: 1.0, ..Default::default() };
        assert_eq!(tight.delay(Duration::from_nanos(1), 1, 0.999), Duration::from_millis(100));
        assert!((0..100).map(|_| random()).all(|n| (0.0..1.0).contains(&n)));
    }
}
