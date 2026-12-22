//! A server whose answers a test writes, and which remembers what it was asked.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::body::{Body, Bytes};
use axum::extract::Request;
use axum::http::Response;
use futures_util::StreamExt;
use serde_json::{json, Value};
use tokio::task::JoinHandle;

use crate::provider::FeatureHubProvider;
use crate::FeatureHubProviderBuilder;

pub(super) const CLIENT_KEY: &str = "default/ling/orm*kwong";
pub(super) const SERVER_KEY: &str = "default/ling/orm";

/// A request the server got.
#[derive(Clone, Debug)]
pub(super) struct Asked {
    /// Counts from 1.
    pub(super) number: usize,
    pub(super) method: String,
    pub(super) path: String,
    pub(super) query: String,
    pub(super) headers: HashMap<String, String>,
    pub(super) body: String,
    pub(super) at: Instant,
}

impl Asked {
    pub(super) fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).map(String::as_str)
    }
}

/// An answer, after a wait.
pub(super) struct Answer {
    status: u16,
    headers: Vec<(&'static str, String)>,
    body: Body,
    wait: Duration,
}

impl Answer {
    pub(super) fn status(status: u16) -> Self {
        Self { status, headers: Vec::new(), body: Body::empty(), wait: Duration::ZERO }
    }

    pub(super) fn text(body: impl Into<String>) -> Self {
        Self { body: Body::from(body.into()), ..Self::status(200) }
    }

    /// An environment, as Edge polling gives one.
    pub(super) fn features(features: Value) -> Self {
        Self::text(json!([{"id": "isaan", "features": features}]).to_string())
    }

    /// Events, each after its wait; then the stream ends, unless it is `held`.
    pub(super) fn events(events: Vec<(Duration, String)>, held: bool) -> Self {
        Self { body: Body::from_stream(stream_of(events, held)), ..Self::status(200) }
            .header("content-type", "text/event-stream")
    }

    pub(super) fn never() -> Self {
        Self::status(200).after(Duration::from_secs(3600))
    }

    pub(super) fn header(mut self, name: &'static str, value: &str) -> Self {
        self.headers.push((name, value.to_owned()));
        self
    }

    pub(super) fn with_status(mut self, status: u16) -> Self {
        self.status = status;
        self
    }

    pub(super) fn after(mut self, wait: Duration) -> Self {
        self.wait = wait;
        self
    }
}

fn stream_of(
    events: Vec<(Duration, String)>,
    held: bool,
) -> impl futures_util::Stream<Item = Result<Bytes, std::io::Error>> {
    let sent = futures_util::stream::iter(events).then(|(wait, event)| async move {
        tokio::time::sleep(wait).await;
        Ok(Bytes::from(event))
    });
    let end = futures_util::stream::once(async move {
        if held {
            std::future::pending::<()>().await;
        }
        Ok(Bytes::new())
    });
    sent.chain(end)
}

pub(super) struct Server {
    pub(super) url: String,
    asked: Arc<Mutex<Vec<Asked>>>,
    task: JoinHandle<()>,
}

impl Server {
    pub(super) async fn start(answer: impl Fn(&Asked) -> Answer + Send + Sync + 'static) -> Self {
        let _ = env_logger::builder().is_test(true).try_init();
        let asked: Arc<Mutex<Vec<Asked>>> = Arc::default();
        let (log, answer) = (asked.clone(), Arc::new(answer));
        let handle = move |request: Request| {
            let (log, answer) = (log.clone(), answer.clone());
            async move {
                let at = Instant::now();
                let (parts, body) = request.into_parts();
                let body = axum::body::to_bytes(body, usize::MAX).await.unwrap();
                let text = |value: &axum::http::HeaderValue| value.to_str().unwrap().to_owned();
                let asked = {
                    let mut log = log.lock().unwrap();
                    let asked = Asked {
                        number: log.len() + 1,
                        method: parts.method.to_string(),
                        path: parts.uri.path().to_owned(),
                        query: parts.uri.query().unwrap_or_default().to_owned(),
                        headers: parts.headers.iter().map(|(n, v)| (n.to_string(), text(v))).collect(),
                        body: String::from_utf8(body.to_vec()).unwrap(),
                        at,
                    };
                    log.push(asked.clone());
                    asked
                };
                let answer = answer(&asked);
                tokio::time::sleep(answer.wait).await;
                let mut response = Response::builder().status(answer.status);
                for (name, value) in answer.headers {
                    response = response.header(name, value);
                }
                response.body(answer.body).unwrap()
            }
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move {
            axum::serve(listener, axum::Router::new().fallback(handle)).await.unwrap();
        });
        Self { url, asked, task }
    }

    pub(super) fn asked(&self) -> Vec<Asked> {
        self.asked.lock().unwrap().clone()
    }

    pub(super) fn count(&self) -> usize {
        self.asked.lock().unwrap().len()
    }

    /// Waits for this many requests.
    pub(super) async fn wait_for(&self, count: usize) -> Vec<Asked> {
        eventually(&format!("{count} requests"), || self.count() >= count).await;
        self.asked()
    }

    /// The times between requests.
    pub(super) fn gaps(&self) -> Vec<Duration> {
        self.asked().windows(2).map(|pair| pair[1].at - pair[0].at).collect()
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub(super) fn millis(millis: u64) -> Duration {
    Duration::from_millis(millis)
}

pub(super) async fn eventually(what: &str, condition: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !condition() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(millis(5)).await;
    }
}

/// No environment variables, and the limits lowered: no minimum interval, and connections are short under 100ms.
pub(super) fn builder() -> FeatureHubProviderBuilder {
    let mut builder = FeatureHubProvider::builder().environment(&[]).wait_for_ready(Duration::from_secs(5));
    builder.limits.min_poll_interval = Duration::ZERO;
    builder.limits.short_connection = millis(100);
    builder
}

pub(super) fn edge(server: &Server, api_key: &str) -> FeatureHubProviderBuilder {
    builder().host(&server.url).api_key(api_key)
}

pub(super) fn string(key: &str, version: i64, value: &str) -> Value {
    json!({"id": format!("id-{key}"), "key": key, "version": version, "type": "STRING", "value": value})
}

/// An event of Edge's stream.
pub(super) fn event(name: &str, id: Option<&str>, data: &Value) -> String {
    let id = id.map(|id| format!("id: {id}\n")).unwrap_or_default();
    format!("event: {name}\n{id}data: {data}\n\n")
}
