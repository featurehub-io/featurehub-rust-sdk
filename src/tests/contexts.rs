//! Requests and features belong to one context (featurehub-protocol.yaml `providers.context_change.requests`).

use std::sync::Arc;
use std::time::Duration;

use open_feature::provider::FeatureProvider;
use open_feature::EvaluationContext;
use reqwest::header::{HeaderMap, HeaderValue};
use serde_json::{json, Value};

use super::server::*;
use crate::context::context_sha;
use crate::repository::Status;
use crate::transport::{Transport, TransportTarget};
use crate::*;

fn user(name: &str) -> EvaluationContext {
    EvaluationContext::default().with_targeting_key(name)
}

fn dish(value: &str) -> Value {
    json!([string("dish", 1, value)])
}

fn header_of(asked: &Asked) -> &str {
    asked.header("x-featurehub").unwrap_or_default()
}

/// "dish" for whoever asks, by either way of asking.
fn served(asked: &Asked, extra: Option<String>, status: u16) -> Answer {
    let features = dish(&format!("for {}", header_of(asked)));
    if asked.path == "/features" {
        return Answer::features(features).with_status(status);
    }
    let mut events = vec![(Duration::ZERO, event("features", Some("1"), &features))];
    events.extend(extra.map(|event| (Duration::ZERO, event)));
    Answer::events(events, true)
}

/// Polling once, so that only a context makes a request, or streaming.
fn fetching(server: &Server, mode: ConnectMode) -> FeatureHubProvider {
    let policy = ReconnectPolicy { max_attempts: Some(1), ..Default::default() };
    let builder = edge(server, SERVER_KEY).mode(mode).reconnect_policy(policy);
    let once = builder.poll_interval(Duration::ZERO);
    once.build().unwrap()
}

const MODES: [ConnectMode; 3] =
    [ConnectMode::ActivePolling, ConnectMode::PassivePolling, ConnectMode::Streaming];

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_requests_sha_is_of_its_own_context() {
    for mode in MODES {
        let server = Server::start(|asked| served(asked, None, 200)).await;
        let provider = fetching(&server, mode);
        provider.clone().initialize(&user("kwong")).await;
        for wait in (0..=30).chain([0; 20]) {
            let (ling, orm) = (user(&format!("ling{wait}")), user(&format!("orm{wait}")));
            let first = {
                let provider = provider.clone();
                tokio::spawn(async move { provider.set_context(&ling).await })
            };
            tokio::time::sleep(millis(wait)).await;
            provider.set_context(&orm).await.unwrap();
            let found = provider.resolve_string_value("dish", &orm).await.unwrap().value;
            assert_eq!(found, format!("for userkey=orm{wait}"), "{mode:?}");
            let _ = first.await;
        }
        let asked = server.asked();
        assert!(asked.len() > 60, "{mode:?}: {}", asked.len());
        for asked in asked {
            let sha = format!("contextSha={}", context_sha(header_of(&asked)));
            assert!(asked.query.split('&').any(|part| part == sha), "{mode:?}: {asked:?}");
        }
    }
}

/// What ends a source for good.
const ENDS: [&str; 3] = ["403", "236", "failure"];

fn ending(asked: &Asked, end: &str, mode: ConnectMode) -> Answer {
    match (end, mode) {
        ("403", _) => Answer::status(403),
        ("236", ConnectMode::Streaming) => {
            served(asked, Some(event("config", None, &json!({"edge.stale": true}))), 200)
        }
        ("failure", ConnectMode::Streaming) => served(asked, Some(event("failure", None, &json!({}))), 200),
        ("236", _) => served(asked, None, 236),
        _ => Answer::status(400),
    }
}

/// The answer to the last context's request arrives at about the time the context changes, on another thread.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_earlier_contexts_rejection_does_not_stop_the_next() {
    for mode in MODES {
        for end in ENDS {
            for round in 0..25 {
                let server = Server::start(move |asked| match header_of(asked) {
                    "userkey=ling" => ending(asked, end, mode).after(millis(10)),
                    _ => served(asked, None, 200),
                })
                .await;
                let provider = fetching(&server, mode);
                provider.clone().initialize(&user("kwong")).await;
                let repository = provider.repository().clone();
                let changing = {
                    let provider = provider.clone();
                    tokio::spawn(async move { provider.set_context(&user("ling")).await })
                };
                server.wait_for(2).await;
                tokio::time::sleep(Duration::from_micros(400 * round)).await;
                let ended_first = {
                    let status: Status = repository.status();
                    status.stopped()
                };
                let changed = provider.set_context(&user("orm")).await;
                let _ = changing.await;
                // it may have ended before the context changed, and then it has
                if ended_first || (repository.status().stopped() && server.count() == 2) {
                    continue;
                }
                let what = format!("{mode:?} {end} {round}");
                assert!(!repository.status().stopped(), "{what}");
                changed.unwrap();
                let found = provider.resolve_string_value("dish", &user("orm")).await.unwrap().value;
                assert_eq!(found, "for userkey=orm", "{what}");
            }
        }
    }
}

/// The same, without a race: each way that a source says it has ended, for a context that has just changed.
#[tokio::test]
async fn an_end_is_of_the_context_it_was_for() {
    let repository = Arc::new(FeatureRepository::new());
    repository.change_context("userkey=ling", Default::default());
    let ling = repository.receiver();
    repository.change_context("userkey=orm", Default::default());
    let orm = repository.receiver();
    let features = || vec![FeatureState::new("1", "dish", 1, FeatureType::String)];

    assert!(!ling.is_current() && orm.is_current());
    assert_eq!((ling.context_header(), orm.context_header()), (Some("userkey=ling"), Some("userkey=orm")));
    let events = Arc::new(std::sync::Mutex::new(0));
    let counted = events.clone();
    let _subscription = repository.subscribe(move |_| *counted.lock().unwrap() += 1);
    assert!(!ling.set_features(features()));
    assert!(!ling.set_feature(features().remove(0)));
    assert!(!ling.delete_feature(Some("1"), None));
    assert!(!ling.connection_failed());
    assert!(!ling.mark_environment_stale());
    for (name, data) in
        [("failure", "{}"), ("config", r#"{"edge.stale":true}"#), ("features", "[]"), ("bye", "")]
    {
        assert!(!ling.apply_event(name, data), "{name}");
    }
    assert_eq!(*events.lock().unwrap(), 0, "nothing happened");
    assert!(repository.view_for("userkey=orm").is_none());

    assert!(orm.set_features(features()) && orm.apply_event("bye", ""));
    assert!(repository.view_for("userkey=orm").is_some());
    assert!(!orm.apply_event("failure", "{}"), "it is to stop");
    assert!(repository.is_connection_failed() && orm.connection_failed());
}

/// Each request answered with the end of its source, after the context has changed.
#[tokio::test]
async fn a_late_answer_that_ends_the_source_is_dropped_by_every_client() {
    use crate::transport::polling::{EdgeFetch, Fetch, Fetched};
    use crate::transport::snapshot::SnapshotFetch;
    for status in [403, 236] {
        let server = Server::start(move |asked| match status {
            403 => Answer::status(403).after(millis(100)),
            _ => served(asked, None, status).after(millis(100)),
        })
        .await;
        let target = edge(&server, SERVER_KEY).into_config().unwrap().target;
        let edge: Box<dyn Fetch> = Box::new(EdgeFetch::new(&target, &server.url, SERVER_KEY));
        let own: Box<dyn Fetch> = Box::new(SnapshotFetch::new(&target, &server.url));
        for (fetch, applies) in [(edge, true), (own, status == 403)] {
            if !applies {
                continue; // your own server has no 236
            }
            let repository = Arc::new(FeatureRepository::new());
            repository.change_context("userkey=ling", Default::default());
            let context = repository.context();
            let count = server.count();
            let (fetched, ()) = tokio::join!(fetch.fetch(&repository, &context), async {
                server.wait_for(count + 1).await;
                repository.change_context("userkey=orm", Default::default());
            });
            assert!(matches!(fetched, Ok(Fetched::Superseded)), "{status}");
            assert!(!repository.status().stopped() && !repository.status().has_features, "{status}");
        }
    }
}

/// The context changes between a stale environment's last features and the SDK marking it stale.
#[tokio::test]
async fn a_stale_environment_is_of_the_context_it_was_for() {
    for mode in [ConnectMode::ActivePolling, ConnectMode::Streaming] {
        let server = Server::start(move |asked| match header_of(asked) {
            "userkey=ling" => ending(asked, "236", mode),
            _ => served(asked, None, 200),
        })
        .await;
        let provider = fetching(&server, mode);
        let repository = Arc::downgrade(provider.repository());
        let _subscription = provider.repository().subscribe(move |event| {
            let repository = repository.upgrade().unwrap();
            let lings = repository.context_header().as_deref() == Some("userkey=ling");
            if lings && matches!(event, RepositoryEvent::FeaturesReceived(..)) {
                repository.change_context("userkey=orm", Default::default());
            }
        });
        provider.clone().initialize(&user("ling")).await;
        provider.set_context(&user("orm")).await.unwrap();
        let found = provider.resolve_string_value("dish", &user("orm")).await.unwrap().value;
        assert_eq!(found, "for userkey=orm", "{mode:?}");
        assert!(!provider.repository().is_environment_stale(), "{mode:?}");
    }
}

/// The context changes between a stream's rejection and what the SDK does about it.
#[tokio::test]
async fn a_streams_rejection_is_of_the_context_it_was_for() {
    static REPOSITORY: std::sync::OnceLock<Arc<FeatureRepository>> = std::sync::OnceLock::new();
    let server = Server::start(|asked| match header_of(asked) {
        "userkey=ling" => Answer::status(501),
        _ => served(asked, None, 200),
    })
    .await;
    let retry_status = |_| {
        REPOSITORY.get().unwrap().change_context("userkey=orm", Default::default());
        false
    };
    let policy = ReconnectPolicy { retry_status, ..Default::default() };
    let provider = edge(&server, SERVER_KEY).reconnect_policy(policy).build().unwrap();
    let _ = REPOSITORY.set(provider.repository().clone());
    provider.clone().initialize(&user("ling")).await;
    assert_eq!(server.count(), 2);
    assert!(!provider.repository().is_connection_failed());
    let found = provider.resolve_string_value("dish", &user("orm")).await.unwrap().value;
    assert_eq!(found, "for userkey=orm");
}

#[tokio::test]
async fn a_new_contexts_stream_does_not_count_the_last_ones_failures() {
    let server = Server::start(|asked| match asked.number {
        2 | 4 => Answer::status(503),
        _ => served(asked, None, 200),
    })
    .await;
    let policy = ReconnectPolicy {
        max_attempts: Some(2),
        status_delay: millis(200),
        jitter: 0.0,
        ..Default::default()
    };
    let provider = edge(&server, SERVER_KEY).reconnect_policy(policy).build().unwrap();
    provider.clone().initialize(&user("kwong")).await;
    // ling's connection fails once and waits, and then orm is sent too: one failure each
    let ling = provider.clone();
    let ling = tokio::spawn(async move { ling.set_context(&user("ling")).await });
    server.wait_for(2).await;
    tokio::time::sleep(millis(50)).await;
    let _ = provider.set_context(&user("orm")).await;
    provider.set_context(&user("fiona")).await.unwrap();
    assert!(!provider.repository().is_connection_failed());
    let _ = ling.await;
}

/// Gives every request's features late, on a thread of its own.
struct Late(TransportTarget);

#[async_trait]
impl Transport for Late {
    async fn start(&self) {
        self.context_changed().await;
    }

    async fn context_changed(&self) {
        let receiver = self.0.repository.receiver();
        std::thread::spawn(move || {
            let who = receiver.context_header().unwrap_or_default().to_owned();
            let feature = || FeatureState::new("1", "dish", 1, FeatureType::String).with_value(who.clone());
            while receiver.set_features(vec![feature()]) && receiver.set_feature(feature()) {
                std::thread::yield_now(); // until the context has changed, so the last of them are late
            }
            assert!(!receiver.connection_failed() && !receiver.mark_environment_stale());
        });
    }

    fn close(&self) {}
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transports_late_features_are_never_the_next_contexts() {
    let mut provider = builder().transport(Late).send_context(true).build().unwrap();
    provider.initialize(&user("kwong")).await;
    for change in 0..1000 {
        let name = if change % 2 == 0 { "ling" } else { "orm" };
        let found = provider.resolve_string_value("dish", &user(name)).await.unwrap().value;
        assert_eq!(found, format!("userkey={name}"), "{change}");
    }
    assert!(!provider.repository().status().stopped());
    provider.repository().change_context("", Default::default()); // ends the last thread
}

/// reqwest cannot remove a client's default headers, but the SDK's own values are sent over them.
#[tokio::test]
async fn the_sdks_headers_replace_the_http_clients_defaults() {
    for mode in [ConnectMode::ActivePolling, ConnectMode::Streaming] {
        let server = Server::start(|asked| {
            if asked.path == "/features" {
                Answer::features(dish("tofu")).header("etag", "\"kwong\"")
            } else {
                Answer::events(vec![(Duration::ZERO, event("features", Some("7"), &dish("tofu")))], false)
            }
        })
        .await;
        let mut defaults = HeaderMap::new();
        for name in ["x-featurehub", "if-none-match", "last-event-id"] {
            defaults.insert(name, HeaderValue::from_static("pinned"));
        }
        let client = reqwest::Client::builder().default_headers(defaults).build().unwrap();
        let policy = ReconnectPolicy { network_delay: millis(100), ..Default::default() };
        let builder = edge(&server, SERVER_KEY).mode(mode).http_client(client).reconnect_policy(policy);
        let builder =
            if mode == ConnectMode::Streaming { builder } else { builder.poll_interval(millis(100)) };
        let provider = builder.build().unwrap();
        provider.clone().initialize(&user("ling")).await;
        let asked = server.wait_for(2).await;
        assert!(asked.iter().all(|asked| header_of(asked) == "userkey=ling"), "{mode:?}");
        let (name, own) = if mode == ConnectMode::Streaming {
            ("last-event-id", "7")
        } else {
            ("if-none-match", "\"kwong\"")
        };
        assert_eq!(asked[1].header(name), Some(own));
    }
}

/// The last context's value must not stay because its version is higher (conformance `new-context-older-version`).
#[test]
fn a_new_contexts_first_features_replace_those_held_whatever_the_versions() {
    let dish = |version, value: &str| {
        vec![FeatureState::new("1", "dish", version, FeatureType::String).with_value(value)]
    };
    for source in [Source::FeatureHub, Source::Store("juad")] {
        let repository = FeatureRepository::new();
        let read = || repository.view_for("userkey=orm").unwrap()["dish"].value.clone();
        repository.change_context("userkey=ling", Default::default());
        repository.set_features(dish(5, "for ling"), Source::FeatureHub);

        repository.change_context("userkey=orm", Default::default());
        repository.set_features(dish(4, "for orm"), source.clone());
        assert_eq!(read(), "for orm", "{source:?}");
        // only the first: after that an older version is late
        repository.set_features(dish(3, "late"), source.clone());
        assert_eq!(read(), "for orm", "{source:?}");
    }
}

#[tokio::test]
async fn an_older_version_for_another_user_is_that_users() {
    for mode in MODES {
        let server = Server::start(|asked| {
            let (version, who) = if header_of(asked) == "userkey=orm" { (4, "orm") } else { (5, "ling") };
            let features = json!([string("dish", version, who)]);
            if asked.path == "/features" {
                Answer::features(features)
            } else {
                Answer::events(vec![(Duration::ZERO, event("features", None, &features))], true)
            }
        })
        .await;
        let provider = fetching(&server, mode);
        provider.clone().initialize(&user("ling")).await;
        for who in ["ling", "orm", "ling"] {
            let found = provider.resolve_string_value("dish", &user(who)).await.unwrap().value;
            assert_eq!(found, who, "{mode:?}");
        }
    }
}
