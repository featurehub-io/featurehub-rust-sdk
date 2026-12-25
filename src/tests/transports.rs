//! Polling and streaming.

use std::time::Duration;

use open_feature::provider::FeatureProvider;
use open_feature::EvaluationContext;
use serde_json::{json, Value};

use super::server::*;
use crate::provider::{FeatureHubProvider, ProviderEvent};
use crate::{ConnectMode, Readiness, ReconnectPolicy};

async fn started(builder: crate::FeatureHubProviderBuilder) -> FeatureHubProvider {
    let mut provider = builder.build().unwrap();
    provider.initialize(&EvaluationContext::default()).await;
    provider
}

fn value(provider: &FeatureHubProvider, key: &str) -> Option<String> {
    Some(provider.repository().feature(key)?.value.as_str()?.to_owned())
}

fn quick() -> ReconnectPolicy {
    let delay = millis(100);
    ReconnectPolicy {
        network_delay: delay,
        status_delay: delay,
        multiplier: 1.0,
        jitter: 0.0,
        ..Default::default()
    }
}

fn pastry(version: i64) -> Value {
    json!([string("kwong-pastry", version, &format!("mango {version}"))])
}

// --- polling ---

#[tokio::test]
async fn polls_from_the_end_of_each_poll_with_the_etag_it_was_given() {
    let server = Server::start(|asked| match asked.number {
        1 => Answer::features(pastry(1)).header("etag", "\"e1\"").header("cache-control", "max-age=1"),
        2 => Answer::status(304).after(millis(150)),
        3 => Answer::status(503),
        4 => Answer::status(304),
        _ => Answer::features(pastry(2)).header("etag", "\"e2\""),
    })
    .await;
    let provider = started(
        edge(&server, CLIENT_KEY)
            .poll_interval(millis(200))
            .header("x-shop", "omu&co")
            .header("If-None-Match", "\"pinned\""),
    )
    .await;
    assert_eq!(value(&provider, "kwong-pastry").unwrap(), "mango 1");
    let asked = server.wait_for(6).await;
    assert_eq!(value(&provider, "kwong-pastry").unwrap(), "mango 2");

    assert!(asked.iter().all(|asked| {
        asked.path == "/features"
            && asked.query == "apiKey=default%2Fling%2Form*kwong&contextSha=0&sdk_version=2"
            && asked.header("x-shop") == Some("omu&co")
            && asked.header("x-featurehub").is_none()
    }));
    let etags: Vec<_> = asked.iter().take(6).map(|asked| asked.header("if-none-match")).collect();
    let e1 = Some("\"e1\"");
    assert_eq!(etags, [None, e1, e1, e1, e1, Some("\"e2\"")]);
    let gaps = server.gaps();
    assert!(gaps[0] >= millis(200) && gaps[1] >= millis(350) && gaps[2] >= millis(200), "{gaps:?}");
}

#[tokio::test]
async fn the_servers_poll_interval_replaces_the_configured_one() {
    let environments = |intervals: Value| {
        let of = |interval: &Value| json!({"id": "isaan", "features": pastry(1), "pollInterval": interval});
        Answer::text(Value::Array(intervals.as_array().unwrap().iter().map(of).collect()).to_string())
    };
    let server = Server::start(move |asked| match asked.number {
        1 => environments(json!([30, 1, null, 0.5, 0, -1])),
        2 => Answer::status(502),
        _ => environments(json!([null])),
    })
    .await;
    let mut builder = edge(&server, CLIENT_KEY).poll_interval(millis(200));
    builder.limits.min_server_interval = Duration::from_secs(1);
    let _provider = started(builder).await;
    server.wait_for(5).await;
    let gaps = server.gaps();
    assert!(gaps[0] >= millis(1000) && gaps[1] >= millis(1000), "{gaps:?}");
    assert!(gaps[2] < millis(900) && gaps[3] < millis(900), "back to the configured interval: {gaps:?}");
}

#[tokio::test]
async fn a_zero_interval_polls_once() {
    for mode in [ConnectMode::ActivePolling, ConnectMode::PassivePolling] {
        let body = json!([{"features": pastry(1), "pollInterval": 5}]).to_string();
        let server = Server::start(move |_| Answer::text(body.clone())).await;
        let provider = started(edge(&server, CLIENT_KEY).mode(mode).poll_interval(Duration::ZERO)).await;
        for _ in 0..5 {
            let context = EvaluationContext::default();
            assert!(provider.resolve_string_value("kwong-pastry", &context).await.is_ok());
            tokio::time::sleep(millis(20)).await;
        }
        assert_eq!(server.count(), 1);
        assert_eq!(provider.repository().readiness(), Readiness::Ready);
    }
}

#[tokio::test]
async fn passive_polling_fetches_only_as_flags_are_resolved() {
    let server = Server::start(|asked| match asked.number {
        3 => Answer::status(500),
        number => Answer::features(pastry(number as i64)),
    })
    .await;
    let provider =
        started(edge(&server, CLIENT_KEY).mode(ConnectMode::PassivePolling).poll_interval(millis(200))).await;
    let read = || async {
        let context = EvaluationContext::default();
        provider.resolve_string_value("kwong-pastry", &context).await.unwrap().value
    };
    assert_eq!(read().await, "mango 1");
    tokio::time::sleep(millis(250)).await;
    assert_eq!(server.count(), 1);
    assert_eq!((read().await, read().await), ("mango 2".into(), "mango 2".into()));
    tokio::time::sleep(millis(250)).await;
    // the failure is not tried again until the interval has passed
    assert_eq!((read().await, read().await), ("mango 2".into(), "mango 2".into()));
    assert_eq!(server.count(), 3);
    tokio::time::sleep(millis(250)).await;
    assert_eq!(read().await, "mango 4");
}

/// Conformance `version-not-a-number`: such a feature is skipped, and the others are applied. (All of a
/// snapshot is refused instead: `feature_snapshot.decoding.errors`.)
#[tokio::test]
async fn a_feature_whose_version_is_not_a_number_is_skipped() {
    for version in [json!("kwong"), json!("5"), json!(true), json!({}), json!([5]), Value::Null] {
        let mut invalid = string("orm", 1, "tofu");
        invalid["version"] = version.clone();
        let features = json!([invalid, string("ling", 2, "char-siu")]);
        let server = Server::start({
            let features = features.clone();
            move |asked| match asked.path.as_str() {
                "/features" => Answer::features(features.clone()),
                _ => Answer::events(vec![(Duration::ZERO, event("features", None, &features))], true),
            }
        })
        .await;
        for builder in [
            edge(&server, CLIENT_KEY).poll_interval(Duration::ZERO),
            edge(&server, CLIENT_KEY).mode(ConnectMode::Streaming),
        ] {
            let provider = started(builder).await;
            let repository = provider.repository();
            assert_eq!(value(&provider, "ling").as_deref(), Some("char-siu"), "{version}");
            assert_eq!(repository.features().len(), 1, "{version}");
            // nor does a single one change anything, new or held
            for key in ["orm", "ling"] {
                let mut single = string(key, 9, "juad");
                single["version"] = version.clone();
                assert!(repository.apply_event("feature", &single.to_string()));
            }
            assert_eq!(value(&provider, "ling").as_deref(), Some("char-siu"), "{version}");
            assert_eq!(repository.features().len(), 1, "{version}");
        }
    }
}

#[tokio::test]
async fn invalid_bodies_change_nothing_and_are_tried_again() {
    let bodies = [
        r#"{"id":"e1","features":[]}"#,
        r#"["e1"]"#,
        r#"[{"id":"e1","features":{"key":"f1"}}]"#,
        "<html>",
        "",
    ];
    let server = Server::start(move |asked| match asked.number {
        1 => Answer::text(
            json!([null, {"features": pastry(1)}, {"features": [string("tofu", 1, "silken")]}, {}])
                .to_string(),
        ),
        number if number <= bodies.len() + 1 => Answer::text(bodies[number - 2]),
        _ => Answer::features(pastry(2)),
    })
    .await;
    let provider = started(edge(&server, CLIENT_KEY).poll_interval(millis(50))).await;
    assert_eq!(provider.repository().features().len(), 2);
    server.wait_for(bodies.len() + 1).await;
    assert_eq!(value(&provider, "tofu").unwrap(), "silken");
    eventually("a valid body", || value(&provider, "kwong-pastry").as_deref() == Some("mango 2")).await;
    assert!(value(&provider, "tofu").is_none());
}

#[tokio::test]
async fn polling_stops_for_a_rejection_or_a_stale_environment() {
    for (status, stale) in [(429, false), (404, false), (236, true)] {
        let server = Server::start(move |asked| match asked.number {
            1 => Answer::features(pastry(1)),
            _ => Answer::features(pastry(2)).with_status(status),
        })
        .await;
        let mut provider = edge(&server, CLIENT_KEY).poll_interval(millis(50)).build().unwrap();
        let mut events = provider.events();
        provider.initialize(&EvaluationContext::default()).await;
        let repository = provider.repository().clone();
        eventually("the end", || repository.readiness() == Readiness::Stale).await;
        tokio::time::sleep(millis(200)).await;
        assert_eq!(server.count(), 2);
        assert_eq!((repository.is_connection_failed(), repository.is_environment_stale()), (!stale, stale));
        assert_eq!(value(&provider, "kwong-pastry").unwrap(), if stale { "mango 2" } else { "mango 1" });

        assert_eq!(events.recv().await.unwrap(), ProviderEvent::Ready);
        if stale {
            let changed = ProviderEvent::ConfigurationChanged { flags_changed: vec!["kwong-pastry".into()] };
            assert_eq!(events.recv().await.unwrap(), changed);
        }
        assert_eq!(events.recv().await.unwrap(), ProviderEvent::Stale);
        assert!(events.is_empty());
    }
}

#[tokio::test]
async fn closing_or_dropping_the_provider_stops_its_requests() {
    for close in [true, false] {
        let server = Server::start(|_| Answer::features(pastry(1))).await;
        let provider = started(edge(&server, CLIENT_KEY).poll_interval(millis(50))).await;
        server.wait_for(2).await;
        if close {
            provider.close();
        } else {
            drop(provider);
        }
        tokio::time::sleep(millis(50)).await;
        let count = server.count();
        tokio::time::sleep(millis(200)).await;
        assert_eq!(server.count(), count);
    }
}

// --- streaming ---

fn features_event(id: &str, version: i64) -> (Duration, String) {
    (Duration::ZERO, event("features", Some(id), &pastry(version)))
}

fn bye(after: u64) -> (Duration, String) {
    (millis(after), "event: bye\ndata: {\"status\":\"closed\"}\n\n".to_owned())
}

#[tokio::test]
async fn streams_apply_events_and_reconnect_with_the_last_event_id() {
    let server = Server::start(|asked| match asked.number {
        1 => Answer::events(
            vec![
                (Duration::ZERO, event("ack", None, &json!({"status": "discover"}))),
                features_event("1", 1),
                (Duration::ZERO, event("ack", None, &json!("❤️"))),
                (Duration::ZERO, event("config", None, &json!({}))),
                (Duration::ZERO, event("config", None, &json!(["edge.stale"]))),
                (Duration::ZERO, event("feature", Some("2"), &string("kwong-pastry", 3, "taro"))),
                (Duration::ZERO, event("feature", Some("3"), &string("tofu", 1, "silken"))),
                (
                    Duration::ZERO,
                    event("delete_feature", Some("4"), &json!({"id": "id-tofu", "key": "tofu"})),
                ),
                (Duration::ZERO, event("feature", Some("5"), &json!({"id": "x", "key": "no-version"}))),
                bye(120),
            ],
            false,
        ),
        // nothing is new, many times
        2..=6 => Answer::events(vec![bye(120)], false),
        _ => Answer::events(
            vec![(Duration::ZERO, event("feature", Some("6"), &string("fwend", 1, "hi")))],
            true,
        ),
    })
    .await;
    let policy = ReconnectPolicy { max_attempts: Some(2), ..quick() };
    let provider = started(
        edge(&server, CLIENT_KEY)
            .reconnect_policy(policy)
            .header("x-shop", "omu&co")
            .header("Last-Event-ID", "9"),
    )
    .await;
    let asked = server.wait_for(7).await;
    eventually("the last feature", || value(&provider, "fwend").is_some()).await;
    assert_eq!(value(&provider, "kwong-pastry").unwrap(), "taro");
    assert!(value(&provider, "tofu").is_none());
    assert_eq!(provider.repository().readiness(), Readiness::Ready);

    for asked in &asked {
        assert_eq!(asked.path, "/features/default/ling/orm*kwong");
        assert_eq!(asked.query, "contextSha=0&sdk_version=2");
        assert_eq!(asked.header("x-shop"), Some("omu&co"));
        assert_eq!(asked.header("accept"), Some("text/event-stream"));
        assert_eq!(asked.header("last-event-id"), (asked.number > 1).then_some("5"));
    }
}

#[tokio::test]
async fn an_unreadable_event_forgets_the_last_event_id_until_the_next_full_set() {
    let server = Server::start(|asked| {
        let events = match asked.number {
            1 => vec![
                features_event("1", 1),
                (Duration::ZERO, "event: feature\nid: 2\ndata: {\"id\":\"x\",\n\n".to_owned()),
                (Duration::ZERO, event("feature", Some("3"), &string("tofu", 1, "silken"))),
                bye(120),
            ],
            2 => vec![features_event("4", 2), bye(120)],
            _ => return Answer::events(vec![], true),
        };
        Answer::events(events, false)
    })
    .await;
    let _provider = started(edge(&server, CLIENT_KEY).reconnect_policy(quick())).await;
    let asked = server.wait_for(3).await;
    let ids: Vec<_> = asked.iter().map(|asked| asked.header("last-event-id")).collect();
    assert_eq!(ids, [None, None, Some("4")]);
}

#[tokio::test]
async fn streams_stop_for_good() {
    let stale = |value: Value| {
        Answer::events(
            vec![
                features_event("1", 1),
                (Duration::ZERO, event("config", None, &json!({"edge.stale": value}))),
            ],
            true,
        )
    };
    type Script = Box<dyn Fn(&Asked) -> Answer + Send + Sync>;
    let cases: Vec<(&str, Script, usize, Readiness)> = vec![
        ("429", Box::new(|_| Answer::status(429)), 1, Readiness::Failed),
        (
            "a 503, then a 401",
            Box::new(|a| Answer::status(if a.number < 3 { 503 } else { 401 })),
            3,
            Readiness::Failed,
        ),
        ("a status that is not retried", Box::new(|_| Answer::status(501)), 1, Readiness::Failed),
        (
            "a failure event",
            Box::new(|_| {
                Answer::events(
                    vec![features_event("1", 1), (millis(5), event("failure", None, &json!({})))],
                    true,
                )
            }),
            1,
            Readiness::Stale,
        ),
        ("a stale environment", Box::new(move |_| stale(json!(false))), 1, Readiness::Stale),
        ("a null edge.stale", Box::new(move |_| stale(Value::Null)), 1, Readiness::Stale),
        (
            "a page instead of a stream",
            Box::new(|_| Answer::text("<html>").header("content-type", "text/html")),
            3,
            Readiness::Failed,
        ),
        (
            "connections without events",
            Box::new(|_| Answer::events(vec![(millis(120), ": hi\n\n".into())], false)),
            3,
            Readiness::Failed,
        ),
        (
            "a cache that replays a closed stream",
            Box::new(|_| Answer::events(vec![features_event("1", 1), bye(0)], false)),
            3,
            Readiness::Stale,
        ),
    ];
    for (what, script, requests, readiness) in cases {
        let server = Server::start(script).await;
        let policy =
            ReconnectPolicy { max_attempts: Some(3), retry_status: |status| status != 501, ..quick() };
        let provider = edge(&server, CLIENT_KEY).reconnect_policy(policy).build().unwrap();
        let mut events = provider.events();
        provider.clone().initialize(&EvaluationContext::default()).await;
        let repository = provider.repository().clone();
        eventually(what, || repository.readiness() == readiness).await;
        tokio::time::sleep(millis(250)).await;
        assert_eq!(server.count(), requests, "{what}");
        assert!(repository.is_connection_failed() != repository.is_environment_stale(), "{what}");

        let mut seen = Vec::new();
        while let Ok(event) = events.try_recv() {
            seen.push(event);
        }
        if readiness == Readiness::Stale {
            assert_eq!(seen, [ProviderEvent::Ready, ProviderEvent::Stale], "{what}");
            assert_eq!(value(&provider, "kwong-pastry").unwrap(), "mango 1");
        } else {
            assert!(matches!(seen[..], [ProviderEvent::Error { fatal: true, .. }]), "{what}: {seen:?}");
        }
    }
}

#[tokio::test]
async fn an_event_that_shows_the_connection_works_resets_the_failures() {
    let server = Server::start(|asked| match asked.number {
        number if number % 3 == 0 => Answer::events(
            vec![(Duration::ZERO, event("ack", None, &json!({}))), (millis(120), ":\n\n".into())],
            false,
        ),
        _ => Answer::status(500),
    })
    .await;
    let policy = ReconnectPolicy { max_attempts: Some(4), ..quick() };
    let provider =
        edge(&server, CLIENT_KEY).reconnect_policy(policy).wait_for_ready(millis(10)).build().unwrap();
    provider.clone().initialize(&EvaluationContext::default()).await;
    server.wait_for(9).await;
    assert!(!provider.repository().is_connection_failed());
}

#[tokio::test]
async fn waits_grow_and_the_servers_retry_is_at_least_a_second() {
    let server = Server::start(|_| Answer::status(503)).await;
    let policy = ReconnectPolicy { multiplier: 2.0, max_delay: millis(300), ..quick() };
    let provider =
        edge(&server, CLIENT_KEY).reconnect_policy(policy).wait_for_ready(millis(10)).build().unwrap();
    provider.clone().initialize(&EvaluationContext::default()).await;
    server.wait_for(5).await;
    let gaps = server.gaps();
    for (gap, least) in gaps.iter().zip([100, 200, 300, 300]) {
        assert!(*gap >= millis(least) && *gap < millis(least + 90), "{gaps:?}");
    }

    let server = Server::start(|_| {
        Answer::events(vec![features_event("1", 1), (millis(0), "retry: 1\n\n".into())], false)
    })
    .await;
    let _provider = started(edge(&server, CLIENT_KEY).reconnect_policy(quick())).await;
    server.wait_for(2).await;
    assert!(server.gaps()[0] >= millis(1000));
}

#[tokio::test]
async fn a_silent_stream_is_opened_again_after_the_read_timeout() {
    let server =
        Server::start(|asked| Answer::events(vec![features_event("1", asked.number as i64)], true)).await;
    let provider =
        started(edge(&server, CLIENT_KEY).reconnect_policy(quick()).read_timeout(millis(200))).await;
    server.wait_for(2).await;
    eventually("the new features", || value(&provider, "kwong-pastry").as_deref() != Some("mango 1")).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn closing_ends_a_quiet_stream_at_once() {
    use std::sync::{Arc, OnceLock};
    use std::time::Instant;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[derive(Clone, Copy, Debug)]
    enum By {
        AThread,
        AListener,
        Dropping,
    }
    for by in [By::AThread, By::AListener, By::Dropping] {
        // sends the features, then nothing, and tells when the client hangs up
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let mut server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buffer = [0; 4096];
            assert!(socket.read(&mut buffer).await.unwrap() > 0);
            let head = "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\n\r\n";
            let features = features_event("keep-silent", 1).1;
            socket.write_all(format!("{head}{features}").as_bytes()).await.unwrap();
            while socket.read(&mut buffer).await.is_ok_and(|read| read > 0) {}
            Instant::now()
        });

        let builder = builder().host(&url).api_key(CLIENT_KEY).mode(ConnectMode::Streaming);
        let mut provider = builder.build().unwrap();
        let repository = Arc::downgrade(provider.repository());
        let closed: Arc<OnceLock<(Instant, Duration)>> = Arc::default();
        let close = {
            let closed = closed.clone();
            move |provider: &FeatureHubProvider| {
                let started = Instant::now();
                provider.close();
                let _ = closed.set((started, started.elapsed()));
            }
        };
        let subscription = matches!(by, By::AListener).then(|| {
            let (provider, close) = (provider.clone(), close.clone());
            repository.upgrade().unwrap().subscribe(move |_| close(&provider))
        });
        provider.initialize(&EvaluationContext::default()).await;
        assert_eq!(value(&provider, "kwong-pastry").unwrap(), "mango 1", "{by:?}");
        if !matches!(by, By::AListener) {
            tokio::time::sleep(millis(100)).await; // the reader is waiting
            assert!(!server.is_finished(), "{by:?}");
        }
        let mut provider = Some(provider);
        match by {
            By::AThread => {
                let provider = provider.clone().unwrap();
                std::thread::spawn(move || close(&provider)).join().unwrap();
            }
            By::AListener => {}
            By::Dropping => {
                let started = Instant::now();
                provider = None;
                let _ = closed.set((started, started.elapsed()));
            }
        }

        let hung_up = tokio::time::timeout(Duration::from_secs(5), &mut server).await;
        let hung_up = hung_up.unwrap_or_else(|_| panic!("{by:?}: the connection stayed open")).unwrap();
        let (started, took) = *closed.get().unwrap();
        assert!(took < millis(500), "{by:?}: closing took {took:?}");
        assert!(hung_up.saturating_duration_since(started) < Duration::from_secs(1), "{by:?}");

        // the task held the repository, so it has ended once nothing does
        drop((subscription, provider));
        eventually(&format!("the task to end, closed by {by:?}"), || repository.strong_count() == 0).await;
    }
}

#[tokio::test]
async fn closing_while_connecting_or_waiting_to_retry_leaves_no_connection() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    for retrying in [false, true] {
        // answers 503, or not until the client has closed, and counts its connections and those still open
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let (asked, open): (Arc<AtomicUsize>, Arc<AtomicUsize>) = Default::default();
        let (counted, held) = (asked.clone(), open.clone());
        let server = tokio::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let (counted, held) = (counted.clone(), held.clone());
                tokio::spawn(async move {
                    held.fetch_add(1, Ordering::SeqCst);
                    let mut buffer = [0; 4096];
                    if socket.read(&mut buffer).await.unwrap() > 0 {
                        counted.fetch_add(1, Ordering::SeqCst);
                        let answer: &[u8] = if retrying {
                            b"HTTP/1.1 503 Unavailable\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
                        } else {
                            tokio::time::sleep(millis(300)).await;
                            b"HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\n\r\n"
                        };
                        let _ = socket.write_all(answer).await;
                        if !retrying {
                            while socket.read(&mut buffer).await.is_ok_and(|read| read > 0) {}
                        }
                    }
                    held.fetch_sub(1, Ordering::SeqCst);
                });
            }
        });

        let policy = ReconnectPolicy { status_delay: millis(300), ..quick() };
        let builder = builder().host(&url).api_key(CLIENT_KEY).mode(ConnectMode::Streaming);
        let provider = builder.reconnect_policy(policy).build().unwrap();
        provider.transport().unwrap().start().await;
        eventually("the request", || asked.load(Ordering::SeqCst) == 1).await;
        tokio::time::sleep(millis(100)).await; // waiting for the headers, or to retry
        provider.close();
        tokio::time::sleep(millis(700)).await;
        assert_eq!(asked.load(Ordering::SeqCst), 1, "retrying: {retrying}");
        assert_eq!(open.load(Ordering::SeqCst), 0, "retrying: {retrying}");
        server.abort();
    }
}

#[tokio::test]
async fn a_stream_without_a_content_type_is_the_stream() {
    let body = event("features", None, &pastry(1));
    let server = Server::start(move |_| Answer::text(body.clone())).await;
    let provider = started(edge(&server, CLIENT_KEY)).await;
    assert_eq!(value(&provider, "kwong-pastry").unwrap(), "mango 1");
}
