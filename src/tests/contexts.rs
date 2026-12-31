//! Requests and features belong to one context (featurehub-protocol.yaml `providers.context_change.requests`).

use std::sync::Arc;
use std::time::Duration;

use futures_util::FutureExt;
use open_feature::provider::FeatureProvider;
use open_feature::EvaluationContext;
use reqwest::header::{HeaderMap, HeaderValue};
use serde_json::{json, Value};

use super::server::*;
use crate::context::context_sha;
use crate::repository::Status;
use crate::store::{FeatureStore, StoreTarget};
use crate::transport::{Transport, TransportTarget};
use crate::*;

/// The one user that a server-evaluated key is for, in this city.
fn in_city(city: &str) -> EvaluationContext {
    EvaluationContext::default().with_custom_field("city", city)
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
        provider.clone().initialize(&in_city("korat")).await;
        for wait in (0..=30).chain([0; 20]) {
            let (bangkok, isaan) = (in_city(&format!("bangkok{wait}")), in_city(&format!("isaan{wait}")));
            let first = {
                let provider = provider.clone();
                tokio::spawn(async move { provider.set_context(&bangkok).await })
            };
            tokio::time::sleep(millis(wait)).await;
            provider.set_context(&isaan).await.unwrap();
            let found = provider.resolve_string_value("dish", &isaan).await.unwrap().value;
            assert_eq!(found, format!("for city=isaan{wait}"), "{mode:?}");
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

/// The requests made, each checked to be for this context and no other.
fn all_for<'a>(asked: &'a [Asked], header: &str, what: &str) -> &'a [Asked] {
    let sha = format!("contextSha={}", context_sha(header));
    for asked in asked {
        assert_eq!(header_of(asked), header, "{what}");
        assert!(asked.query.split('&').any(|part| part == sha), "{what}: {asked:?}");
    }
    asked
}

/// Conformance `first-request-has-context`.
#[tokio::test]
async fn the_first_request_is_the_only_one_and_has_the_context() {
    for mode in MODES {
        for interval in [Duration::ZERO, Duration::from_secs(60)] {
            for (context, header) in [(in_city("isaan"), "city=isaan"), (Default::default(), "")] {
                let what = format!("{mode:?}, {interval:?}, {header:?}");
                let server = Server::start(|asked| served(asked, None, 200).after(millis(100))).await;
                let builder = edge(&server, SERVER_KEY).mode(mode).poll_interval(interval);
                let provider = builder.build().unwrap();
                provider.clone().initialize(&context).await;
                let found = provider.resolve_string_value("dish", &context).await.unwrap().value;
                assert_eq!(found, format!("for {header}"), "{what}");
                tokio::time::sleep(millis(50)).await;
                assert_eq!(all_for(&server.asked(), header, &what).len(), 1, "{what}");
            }
        }
    }
}

/// Conformance `first-request-has-context`: a flag that is resolved too early does not ask for nobody's features.
#[tokio::test]
async fn resolving_before_initialisation_makes_no_request() {
    for mode in MODES {
        let server = Server::start(|asked| served(asked, None, 200).after(millis(100))).await;
        let builder = edge(&server, SERVER_KEY).mode(mode).poll_interval(Duration::from_secs(60));
        let provider = builder.build().unwrap();
        let isaan = in_city("isaan");
        let early = provider.resolve_string_value("dish", &isaan).await.unwrap_err();
        assert_eq!(early.code, open_feature::EvaluationErrorCode::ProviderNotReady, "{mode:?}");
        assert_eq!(server.count(), 0, "{mode:?}");
        provider.clone().initialize(&isaan).await;
        let found = provider.resolve_string_value("dish", &isaan).await.unwrap().value;
        assert_eq!(found, "for city=isaan", "{mode:?}");
        assert_eq!(all_for(&server.asked(), "city=isaan", &format!("{mode:?}")).len(), 1, "{mode:?}");
    }
}

/// Conformance `first-request-has-context`: nor do flags that are read all the while, there or not.
#[tokio::test]
async fn reading_while_the_context_is_on_its_way_makes_no_other_request() {
    let plan = |plan: &str| {
        EvaluationContext::default().with_targeting_key("lingling").with_custom_field("plan", plan)
    };
    for mode in MODES {
        for interval in [Duration::ZERO, Duration::from_secs(60)] {
            let what = format!("{mode:?}, {interval:?}");
            let server = Server::start(|asked| served(asked, None, 200).after(millis(100))).await;
            let builder = edge(&server, SERVER_KEY).mode(mode).poll_interval(interval);
            let provider = builder.build().unwrap();
            let read_until = async |context: &EvaluationContext, done: &std::cell::Cell<bool>| {
                let mut reads = Vec::new();
                while !done.get() {
                    for key in ["dish", "not-there"] {
                        let (provider, context) = (provider.clone(), context.clone());
                        reads.push(tokio::spawn(async move {
                            let _ = provider.resolve_string_value(key, &context).await;
                        }));
                    }
                    tokio::time::sleep(millis(10)).await;
                }
                for read in reads {
                    read.await.unwrap();
                }
            };
            for (count, name) in [(1, "free"), (2, "paid")] {
                let (context, done) = (plan(name), std::cell::Cell::new(false));
                let _ = provider.resolve_string_value("not-there", &plan("free")).await;
                let change = async {
                    if count == 1 {
                        provider.clone().initialize(&context).await;
                    } else {
                        provider.set_context(&context).await.unwrap();
                    }
                    done.set(true);
                };
                tokio::join!(change, read_until(&context, &done));
                let found = provider.resolve_string_value("dish", &context).await.unwrap().value;
                assert_eq!(found, format!("for plan={name},userkey=lingling"), "{what}");
                tokio::time::sleep(millis(30)).await;
                let asked = server.asked();
                assert_eq!(asked.len(), count, "{what}");
                all_for(&asked[count - 1..], &format!("plan={name},userkey=lingling"), &what);
            }
        }
    }
}

/// Conformance `early-context-features`. Changing the context and marking the repository stale are one step, so a read
/// can only come after both, and before the change has asked for the features.
#[tokio::test]
async fn features_that_a_read_fetched_first_are_not_asked_for_again() {
    let server = Server::start(|asked| served(asked, None, 200)).await;
    let builder = edge(&server, SERVER_KEY).mode(ConnectMode::PassivePolling).poll_interval(millis(50));
    let provider = builder.build().unwrap();
    let plan = |plan: &str| {
        EvaluationContext::default().with_targeting_key("lingling").with_custom_field("plan", plan)
    };
    provider.clone().initialize(&plan("free")).await;
    tokio::time::sleep(millis(80)).await;
    let count = server.count();

    // the steps of a change to paid, with a read between them
    let (repository, transport) = (provider.repository(), provider.transport().unwrap());
    let wire = crate::context::FeatureContext::from_open_feature(&plan("paid")).unwrap().wire();
    assert!(repository.change_context(&crate::context::header_of(&wire), wire));
    assert_eq!(repository.readiness(), Readiness::Stale);
    let read = provider.resolve_string_value("dish", &plan("paid")).await.unwrap().value;
    assert_eq!(read, "for plan=paid,userkey=lingling");
    transport.context_changed().await;

    assert_eq!(repository.readiness(), Readiness::Ready);
    provider.set_context(&plan("paid")).await.unwrap(); // the wait for it ends
    let asked = server.asked();
    assert_eq!(asked.len(), count + 1);
    all_for(&asked[count..], "plan=paid,userkey=lingling", "paid");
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
                    "city=bangkok" => ending(asked, end, mode).after(millis(10)),
                    _ => served(asked, None, 200),
                })
                .await;
                let provider = fetching(&server, mode);
                provider.clone().initialize(&in_city("korat")).await;
                let repository = provider.repository().clone();
                let changing = {
                    let provider = provider.clone();
                    tokio::spawn(async move { provider.set_context(&in_city("bangkok")).await })
                };
                server.wait_for(2).await;
                tokio::time::sleep(Duration::from_micros(400 * round)).await;
                let ended_first = {
                    let status: Status = repository.status();
                    status.stopped()
                };
                let changed = provider.set_context(&in_city("isaan")).await;
                let _ = changing.await;
                // it may have ended before the context changed, and then it has
                if ended_first || (repository.status().stopped() && server.count() == 2) {
                    continue;
                }
                let what = format!("{mode:?} {end} {round}");
                assert!(!repository.status().stopped(), "{what}");
                changed.unwrap();
                let found = provider.resolve_string_value("dish", &in_city("isaan")).await.unwrap().value;
                assert_eq!(found, "for city=isaan", "{what}");
            }
        }
    }
}

/// The same, without a race: each way that a source says it has ended, for a context that has just changed.
#[tokio::test]
async fn an_end_is_of_the_context_it_was_for() {
    let repository = FeatureRepository::new();
    repository.change_context("city=bangkok", Default::default());
    let bangkok = repository.receiver();
    repository.change_context("city=isaan", Default::default());
    let isaan = repository.receiver();
    let features = || vec![FeatureState::new("1", "dish", 1, FeatureType::String)];

    assert!(!bangkok.is_current() && isaan.is_current());
    assert_eq!(
        (bangkok.context_header(), isaan.context_header()),
        (Some("city=bangkok"), Some("city=isaan"))
    );
    let events = Arc::new(std::sync::Mutex::new(0));
    let counted = events.clone();
    let _subscription = repository.subscribe_own(move |_| *counted.lock().unwrap() += 1);
    assert!(!bangkok.set_features(features()));
    assert!(!bangkok.set_feature(features().remove(0)));
    assert!(!bangkok.delete_feature(Some("1"), None));
    assert!(!bangkok.connection_failed());
    assert!(!bangkok.mark_environment_stale());
    for (name, data) in
        [("failure", "{}"), ("config", r#"{"edge.stale":true}"#), ("features", "[]"), ("bye", "")]
    {
        assert!(!bangkok.apply_event(name, data), "{name}");
    }
    assert_eq!(*events.lock().unwrap(), 0, "nothing happened");
    assert!(repository.view_for("city=isaan").is_none());

    assert!(isaan.set_features(features()) && isaan.apply_event("bye", ""));
    assert!(repository.view_for("city=isaan").is_some());
    assert!(!isaan.apply_event("failure", "{}"), "it is to stop");
    assert!(repository.is_connection_failed() && isaan.connection_failed());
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
            let repository = FeatureRepository::new();
            repository.change_context("city=bangkok", Default::default());
            let context = repository.context();
            let count = server.count();
            let (fetched, ()) = tokio::join!(fetch.fetch(&repository, &context), async {
                server.wait_for(count + 1).await;
                repository.change_context("city=isaan", Default::default());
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
            "city=bangkok" => ending(asked, "236", mode),
            _ => served(asked, None, 200),
        })
        .await;
        let provider = fetching(&server, mode);
        let repository = Arc::downgrade(provider.repository());
        // at that very moment, as another thread could
        let _subscription = provider.repository().subscribe_own(move |event| {
            let repository = repository.upgrade().unwrap();
            let bangkoks = repository.context_header().as_deref() == Some("city=bangkok");
            if bangkoks && matches!(event, RepositoryEvent::FeaturesReceived(..)) {
                repository.change_context("city=isaan", Default::default());
            }
        });
        provider.clone().initialize(&in_city("bangkok")).await;
        provider.set_context(&in_city("isaan")).await.unwrap();
        let found = provider.resolve_string_value("dish", &in_city("isaan")).await.unwrap().value;
        assert_eq!(found, "for city=isaan", "{mode:?}");
        assert!(!provider.repository().is_environment_stale(), "{mode:?}");
    }
}

/// The context changes while a full set is being applied: that set is the last
/// context's, and must not be taken for the new one's.
#[tokio::test]
async fn a_full_set_is_of_the_context_it_was_for_when_a_listener_changes_it() {
    for mode in MODES {
        for on_readiness in [true, false] {
            let server = Server::start(|asked| match header_of(asked) {
                "city=isaan" => served(asked, None, 200).after(millis(300)),
                _ => served(asked, None, 200),
            })
            .await;
            let provider = fetching(&server, mode);
            let seen: Arc<std::sync::Mutex<Option<Status>>> = Arc::default();
            let (changing, first) = (provider.clone(), seen.clone());
            // at that very moment, as another thread could
            let subscription = provider.repository().subscribe_own(move |event| {
                let wanted = match event {
                    RepositoryEvent::Readiness(readiness) => on_readiness && *readiness == Readiness::Ready,
                    RepositoryEvent::FeaturesReceived(..) => !on_readiness,
                    _ => false,
                };
                let mut first = first.lock().unwrap();
                if wanted && first.is_none() {
                    // it asks, and nothing here can wait for the answer
                    let _ = changing.set_context(&in_city("isaan")).now_or_never();
                    *first = Some(changing.repository().status());
                }
            });
            let what = format!("{mode:?} {on_readiness}");
            provider.clone().initialize(&in_city("bangkok")).await;
            let status = seen.lock().unwrap().expect("the listener was told");
            assert!(status.awaiting_context && !status.fetched, "{what}");
            assert_eq!(status.readiness, Readiness::Stale, "{what}");
            let found = provider.resolve_string_value("dish", &in_city("isaan")).await.unwrap().value;
            assert_eq!(found, "for city=isaan", "{what}");
            assert_eq!(server.count(), 2, "{what}");
            drop(subscription); // it holds the provider
        }
    }
}

/// The context changes between a stream's rejection and what the SDK does about it.
#[tokio::test]
async fn a_streams_rejection_is_of_the_context_it_was_for() {
    static REPOSITORY: std::sync::OnceLock<Arc<FeatureRepository>> = std::sync::OnceLock::new();
    let server = Server::start(|asked| match header_of(asked) {
        "city=bangkok" => Answer::status(501),
        _ => served(asked, None, 200),
    })
    .await;
    let retry_status = |_| {
        REPOSITORY.get().unwrap().change_context("city=isaan", Default::default());
        false
    };
    let policy = ReconnectPolicy { retry_status, ..Default::default() };
    let provider = edge(&server, SERVER_KEY).reconnect_policy(policy).build().unwrap();
    let _ = REPOSITORY.set(provider.repository().clone());
    provider.clone().initialize(&in_city("bangkok")).await;
    assert_eq!(server.count(), 2);
    assert!(!provider.repository().is_connection_failed());
    let found = provider.resolve_string_value("dish", &in_city("isaan")).await.unwrap().value;
    assert_eq!(found, "for city=isaan");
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
    provider.clone().initialize(&in_city("korat")).await;
    // bangkok's connection fails once and waits, and then isaan is sent too: one failure each
    let bangkok = provider.clone();
    let bangkok = tokio::spawn(async move { bangkok.set_context(&in_city("bangkok")).await });
    server.wait_for(2).await;
    tokio::time::sleep(millis(50)).await;
    let _ = provider.set_context(&in_city("isaan")).await;
    provider.set_context(&in_city("ubon")).await.unwrap();
    assert!(!provider.repository().is_connection_failed());
    let _ = bangkok.await;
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
    provider.initialize(&in_city("korat")).await;
    for change in 0..1000 {
        let name = if change % 2 == 0 { "bangkok" } else { "isaan" };
        let found = provider.resolve_string_value("dish", &in_city(name)).await.unwrap().value;
        assert_eq!(found, format!("city={name}"), "{change}");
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
                Answer::features(dish("tofu")).header("etag", "\"korat\"")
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
        provider.clone().initialize(&in_city("bangkok")).await;
        let asked = server.wait_for(2).await;
        assert!(asked.iter().all(|asked| header_of(asked) == "city=bangkok"), "{mode:?}");
        let (name, own) = if mode == ConnectMode::Streaming {
            ("last-event-id", "7")
        } else {
            ("if-none-match", "\"korat\"")
        };
        assert_eq!(asked[1].header(name), Some(own));
    }
}

/// One user's plan goes from free to paid and back (`transport.context_of_features.changed_back`): what was asked for
/// the first time it was free is not used, though the context looks the same.
#[tokio::test]
async fn a_late_answer_from_before_a_context_was_changed_back_is_not_used() {
    let plan = |plan: &str| {
        EvaluationContext::default().with_targeting_key("lingling").with_custom_field("plan", plan)
    };
    for mode in MODES {
        let server = Server::start(|asked| {
            let (version, value, wait) = match asked.number {
                1 => (9, "asked for first", 150),
                2 => (5, "paid", 3000),
                _ => (1, "asked for last", 300),
            };
            let features = json!([string("dish", version, value)]);
            let answer = if asked.path == "/features" {
                Answer::features(features)
            } else {
                Answer::events(vec![(Duration::ZERO, event("features", None, &features))], true)
            };
            answer.after(millis(wait))
        })
        .await;
        let provider = fetching(&server, mode);
        let connecting = tokio::spawn({
            let (mut provider, free) = (provider.clone(), plan("free"));
            async move { provider.initialize(&free).await }
        });
        server.wait_for(1).await;
        let paid = tokio::spawn({
            let (provider, paid) = (provider.clone(), plan("paid"));
            async move { provider.set_context(&paid).await }
        });
        server.wait_for(2).await;
        paid.abort(); // it would wait for its features, and the next change for it
        let _ = paid.await;
        provider.set_context(&plan("free")).await.unwrap();
        let found = provider.resolve_string_value("dish", &plan("free")).await.unwrap().value;
        assert_eq!(found, "asked for last", "{mode:?}");
        connecting.await.unwrap();
        let asked = server.asked();
        assert_eq!(asked.len(), 3, "{mode:?}");
        assert_eq!(header_of(&asked[0]), header_of(&asked[2]), "{mode:?}");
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
        let read = || repository.view_for("city=isaan").unwrap()["dish"].value.clone();
        repository.change_context("city=bangkok", Default::default());
        repository.set_features(dish(5, "for bangkok"), Source::FeatureHub);

        repository.change_context("city=isaan", Default::default());
        repository.set_features(dish(4, "for isaan"), source.clone());
        assert_eq!(read(), "for isaan", "{source:?}");
        // only the first: after that an older version is late
        repository.set_features(dish(3, "late"), source.clone());
        assert_eq!(read(), "for isaan", "{source:?}");
    }
}

#[tokio::test]
async fn an_older_version_for_a_new_context_is_used() {
    for mode in MODES {
        let server = Server::start(|asked| {
            let (version, who) = if header_of(asked) == "city=isaan" { (4, "isaan") } else { (5, "bangkok") };
            let features = json!([string("dish", version, who)]);
            if asked.path == "/features" {
                Answer::features(features)
            } else {
                Answer::events(vec![(Duration::ZERO, event("features", None, &features))], true)
            }
        })
        .await;
        let provider = fetching(&server, mode);
        provider.clone().initialize(&in_city("bangkok")).await;
        for who in ["bangkok", "isaan", "bangkok"] {
            let found = provider.resolve_string_value("dish", &in_city(who)).await.unwrap().value;
            assert_eq!(found, who, "{mode:?}");
        }
    }
}

/// Each change of context counts, so the first bangkok's request is not the second's (`changed_back`).
#[test]
fn a_context_that_is_changed_back_to_is_a_new_one() {
    let repository = FeatureRepository::new();
    let change = |name: &str| repository.change_context(&format!("city={name}"), Default::default());
    let dish = |value: &str| vec![FeatureState::new("1", "dish", 1, FeatureType::String).with_value(value)];
    change("bangkok");
    let first = repository.receiver();
    change("isaan");
    change("bangkok");
    let second = repository.receiver();
    assert_eq!(first.context_header(), second.context_header());

    assert!(!first.set_features(dish("late")) && !first.connection_failed());
    assert!(repository.view_for("city=bangkok").is_none());
    assert!(second.set_features(dish("tofu")));
    assert_eq!(repository.view_for("city=bangkok").unwrap()["dish"].value, "tofu");
}

/// Until a new context's full set arrives, the features held are the last one's, and are still served for it alone.
/// What arrives for the new one meanwhile must not be among them (conformance `new-context-single-update`).
#[test]
fn a_single_update_for_a_new_context_is_not_the_last_ones() {
    let feature = |id: &str, key: &str, value: &str| {
        FeatureState::new(id, key, 2, FeatureType::String).with_value(value)
    };
    let bangkoks = || {
        let mut bangkoks = vec![feature("1", "dish", "for bangkok"), feature("2", "drink", "for bangkok")];
        bangkoks.iter_mut().for_each(|feature| feature.version = 1);
        bangkoks
    };
    // no features at all are bangkok's too
    for held in [bangkoks(), Vec::new()] {
        for source in [Source::FeatureHub, Source::Store("juad")] {
            for stops in [true, false] {
                let repository = FeatureRepository::new();
                repository.change_context("city=bangkok", Default::default());
                repository.set_features(held.clone(), Source::FeatureHub);
                let before = repository.view_for("city=bangkok").unwrap();
                repository.change_context("city=isaan", Default::default());

                let told: Arc<std::sync::Mutex<Vec<bool>>> = Arc::default();
                let seen = told.clone();
                let _subscription = repository.subscribe(move |event| {
                    let is_change = matches!(event, RepositoryEvent::FeaturesChanged { .. });
                    seen.lock().unwrap().push(is_change);
                });
                repository.set_feature(feature("1", "dish", "for isaan"), source.clone());
                repository.delete_feature(Some("2"), None, source.clone());
                // stores that keep a copy are told, but nothing has changed
                assert_eq!(*told.lock().unwrap(), [false, false]);

                if stops {
                    repository.connection_failed();
                    assert_eq!(repository.view_for("city=bangkok").unwrap(), before, "{source:?}");
                    assert!(repository.view_for("city=isaan").is_none());
                } else {
                    repository.set_features(vec![feature("1", "dish", "for isaan")], Source::FeatureHub);
                    let mut newer = feature("1", "dish", "newer");
                    newer.version = 3;
                    repository.set_feature(newer, source.clone());
                    let isaans = repository.view_for("city=isaan").unwrap();
                    assert_eq!((isaans.len(), &isaans["dish"].value), (1, &json!("newer")), "{source:?}");
                }
            }
        }
    }

    // before any full set nothing is served, so a single feature is kept as it comes
    let repository = FeatureRepository::new();
    repository.change_context("city=isaan", Default::default());
    repository.set_feature(feature("1", "dish", "for isaan"), Source::FeatureHub);
    assert_eq!(repository.feature("dish").unwrap().value, "for isaan");
    assert!(repository.view_for("city=isaan").is_none());
}

/// Each kind of listener changes the user's plan while the last plan's full set is being applied (conformance
/// `context-changed-by-a-listener`).
#[test]
fn a_listeners_change_of_context_waits_for_its_own_full_set() {
    let feature = |key: &str, version, value: &str| {
        FeatureState::new(format!("id-{key}"), key, version, FeatureType::String).with_value(value)
    };
    for told_of in ["readiness", "new features", "a change"] {
        let repository = FeatureRepository::new();
        repository.change_context("plan=trial", Default::default());
        if told_of == "a change" {
            // the first full set is not one
            repository.set_features(vec![feature("dish", 5, "trial")], Source::FeatureHub);
        }
        repository.change_context("plan=free", Default::default());
        let changing = Arc::downgrade(&repository);
        let _subscription = repository.subscribe(move |event| {
            let told = match event {
                RepositoryEvent::Readiness(Readiness::Ready) => told_of == "readiness",
                RepositoryEvent::FeaturesReceived(..) => told_of == "new features",
                RepositoryEvent::FeaturesChanged { .. } => told_of == "a change",
                _ => false,
            };
            if told {
                changing.upgrade().unwrap().change_context("plan=paid", Default::default());
            }
        });
        let free = vec![feature("dish", 5, "free"), feature("drink", 5, "free")];
        assert!(repository.receiver().set_features(free));

        let is_waiting = || {
            let status = repository.status();
            assert_eq!(repository.context_header().as_deref(), Some("plan=paid"), "{told_of}");
            assert!(status.awaiting_context && !status.fetched, "{told_of}");
            assert_eq!(status.readiness, Readiness::Stale, "{told_of}");
            assert!(repository.view_for("plan=paid").is_none(), "{told_of}");
        };
        is_waiting();
        let paid = repository.receiver();
        assert!(paid.set_feature(feature("dish", 6, "single")));
        is_waiting();
        assert_eq!(repository.feature("dish").unwrap().value, "free", "{told_of}");

        assert!(paid.set_features(vec![feature("dish", 1, "paid")]));
        assert_eq!(repository.readiness(), Readiness::Ready, "{told_of}");
        let held = repository.view_for("plan=paid").unwrap();
        assert_eq!((held.len(), &held["dish"].value), (1, &json!("paid")), "{told_of}");
    }
}

/// An application's own store, which keeps each context's features apart and takes a while to read them.
struct SlowShelf;

#[async_trait]
impl FeatureStore for SlowShelf {
    async fn attach(&self, target: StoreTarget) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let receiver = target.repository.receiver().with_source(Source::Store("slow-shelf"));
        let value = format!("stored for {}", receiver.context_header().unwrap_or_default());
        tokio::time::sleep(millis(200)).await;
        receiver.set_features(vec![
            FeatureState::new("id-dish", "dish", 9, FeatureType::String).with_value(value)
        ]);
        Ok(())
    }
}

/// A store that says which context its features are for has them ignored if the context has changed.
#[tokio::test]
async fn a_stores_features_are_not_a_context_that_changed_while_it_was_attaching() {
    let plan = |plan: &str| {
        EvaluationContext::default().with_targeting_key("lingling").with_custom_field("plan", plan)
    };
    for mode in MODES {
        for changes in [false, true] {
            let server = Server::start(|asked| served(asked, None, 200).after(millis(1200))).await;
            let policy = ReconnectPolicy { max_attempts: Some(1), ..Default::default() };
            let builder = edge(&server, SERVER_KEY).mode(mode).reconnect_policy(policy).store(SlowShelf);
            let builder = builder.poll_interval(Duration::ZERO).wait_for_ready(millis(600));
            let provider = builder.build().unwrap();
            let mut starting = provider.clone();
            let (free, paid) = (plan("free"), plan("paid"));
            let change = async {
                tokio::time::sleep(millis(50)).await;
                if changes {
                    assert!(provider.set_context(&paid).await.is_err(), "{mode:?}: nothing has answered");
                }
            };
            tokio::join!(starting.initialize(&free), change);
            if !changes {
                assert_eq!(provider.repository().readiness(), Readiness::Ready, "{mode:?}");
                let found = provider.resolve_string_value("dish", &free).await.unwrap().value;
                assert_eq!(found, "stored for plan=free,userkey=lingling", "{mode:?}");
                continue;
            }
            assert_eq!(provider.repository().readiness(), Readiness::NotReady, "{mode:?}");
            // this waits for them too, and they may come in time: what it never gives is the store's
            if let Ok(found) = provider.resolve_string_value("dish", &paid).await {
                assert_eq!(found.value, "for plan=paid,userkey=lingling", "{mode:?}");
            }
            let repository = provider.repository().clone();
            eventually("the paid plan's features", || repository.readiness() == Readiness::Ready).await;
            let found = provider.resolve_string_value("dish", &paid).await.unwrap().value;
            assert_eq!(found, "for plan=paid,userkey=lingling", "{mode:?}");
        }
    }
}

/// Edge takes an event id to mean that everything up to it has arrived.
#[tokio::test]
async fn no_event_id_is_kept_until_a_new_contexts_full_set() {
    for (name, data) in [
        ("feature", string("dish", 2, "single")),
        ("delete_feature", json!({"id": "id-dish", "key": "dish"})),
        ("ack", json!({"status": "discover"})),
    ] {
        let server = Server::start(move |asked| match asked.number {
            1 => served(asked, None, 200),
            2 => Answer::events(vec![(Duration::ZERO, event(name, Some("7"), &data))], false),
            3 => {
                let all = event("features", Some("8"), &dish("everything"));
                Answer::events(vec![(Duration::ZERO, all)], false)
            }
            _ => Answer::events(Vec::new(), true),
        })
        .await;
        let policy = ReconnectPolicy { network_delay: millis(100), ..Default::default() };
        let provider = edge(&server, SERVER_KEY).reconnect_policy(policy).build().unwrap();
        provider.clone().initialize(&in_city("bangkok")).await;
        let found = provider.resolve_string_value("dish", &in_city("isaan")).await.unwrap().value;
        assert_eq!(found, "everything", "{name}");
        let asked = server.wait_for(4).await;
        let ids: Vec<_> = asked.iter().map(|asked| asked.header("last-event-id")).collect();
        assert_eq!(ids, [None, None, None, Some("8")], "{name}");
    }
}
