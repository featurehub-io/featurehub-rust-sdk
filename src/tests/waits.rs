//! Waiting for features: asking again, giving up, being cancelled and starting again; and which stores are closed.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use open_feature::provider::{FeatureProvider, ProviderStatus};
use open_feature::{EvaluationContext, EvaluationErrorCode};
use serde_json::json;

use super::server::*;
use crate::store::{FeatureStore, StoreTarget};
use crate::*;

/// The one user that a server-evaluated key is for, on this plan.
fn on_plan(plan: &str) -> EvaluationContext {
    EvaluationContext::default().with_targeting_key("lingling").with_custom_field("plan", plan)
}

async fn read(provider: &FeatureHubProvider, plan: &str) -> Result<String, EvaluationErrorCode> {
    let details = provider.resolve_string_value("dish", &on_plan(plan)).await;
    details.map(|details| details.value).map_err(|error| error.code)
}

const NOT_READY: Result<String, EvaluationErrorCode> = Err(EvaluationErrorCode::ProviderNotReady);

fn evaluated(asked: &Asked) -> Answer {
    let paid = asked.header("x-featurehub").unwrap_or_default().contains("plan=paid");
    Answer::features(json!([string("dish", 1, if paid { "paid" } else { "free" })]))
}

/// Conformance `waiting-asks-again`.
#[tokio::test]
async fn one_that_waits_asks_again_after_an_interval() {
    let server = Server::start(|asked| match asked.number {
        2 | 3 => Answer::status(503),
        _ => evaluated(asked),
    })
    .await;
    let interval = millis(300);
    let provider =
        edge(&server, SERVER_KEY).mode(ConnectMode::PassivePolling).poll_interval(interval).build().unwrap();
    provider.clone().initialize(&on_plan("free")).await;
    // the second waits for its turn
    let (first, second) = tokio::join!(read(&provider, "paid"), read(&provider, "paid"));
    assert_eq!((first, second), (Ok("paid".into()), Ok("paid".into())));
    assert_eq!(server.count(), 4);
    let gaps = &server.gaps()[1..];
    assert!(gaps.iter().all(|gap| (interval..interval * 2).contains(gap)), "{gaps:?}");
}

/// Conformance `passive-asks-again`: FeatureHub's `pollInterval` is the interval that has to pass after a failure.
#[tokio::test]
async fn after_a_failure_featurehubs_own_interval_has_to_pass() {
    let server = Server::start(|asked| {
        if asked.number == 2 {
            return Answer::status(503);
        }
        let paid = asked.header("x-featurehub").unwrap_or_default().contains("plan=paid");
        let features = json!([string("dish", 1, if paid { "paid" } else { "free" })]);
        Answer::text(json!([{"id": "isaan", "features": features, "pollInterval": 1}]).to_string())
    })
    .await;
    let builder = edge(&server, SERVER_KEY).mode(ConnectMode::PassivePolling).poll_interval(millis(100));
    let mut builder = builder.wait_for_ready(millis(300));
    builder.limits.min_server_interval = Duration::from_secs(1);
    let provider = builder.build().unwrap();
    provider.clone().initialize(&on_plan("free")).await;
    // each waits for longer than the configured interval
    for _ in 0..2 {
        assert_eq!(read(&provider, "paid").await, NOT_READY);
        assert_eq!(server.count(), 2);
    }
    let deadline = Instant::now() + Duration::from_secs(5);
    while read(&provider, "paid").await != Ok("paid".into()) {
        assert!(Instant::now() < deadline, "it never asked again");
    }
    assert_eq!(server.count(), 3);
    let gap = server.gaps()[1];
    assert!((Duration::from_secs(1)..millis(1900)).contains(&gap), "{gap:?}");
}

/// Initialisation waits for features too.
#[tokio::test]
async fn an_initialisation_that_waits_asks_again_after_an_interval() {
    let server =
        Server::start(|asked| if asked.number == 1 { Answer::status(503) } else { evaluated(asked) }).await;
    let builder = edge(&server, SERVER_KEY).mode(ConnectMode::PassivePolling).poll_interval(millis(300));
    let provider = builder.build().unwrap();
    provider.clone().initialize(&on_plan("free")).await;
    assert_eq!(provider.status(), ProviderStatus::Ready);
    let gaps = server.gaps();
    assert!(gaps.len() == 1 && (millis(300)..millis(600)).contains(&gaps[0]), "{gaps:?}");
}

/// Conformance `waiting-zero-interval`.
#[tokio::test]
async fn with_an_interval_of_zero_a_failed_request_ends_the_wait() {
    for mode in [ConnectMode::ActivePolling, ConnectMode::PassivePolling] {
        let server = Server::start(|asked| match asked.number {
            2 | 3 => Answer::status(503).after(millis(100)),
            _ => evaluated(asked),
        })
        .await;
        let provider = edge(&server, SERVER_KEY).mode(mode).poll_interval(Duration::ZERO).build().unwrap();
        provider.clone().initialize(&on_plan("free")).await;
        let started = Instant::now();
        assert_eq!(tokio::join!(read(&provider, "paid"), read(&provider, "paid")), (NOT_READY, NOT_READY));
        assert_eq!(read(&provider, "paid").await, NOT_READY);
        assert_eq!(server.count(), 2, "{mode:?}: nothing asks again");
        assert!(provider.set_context(&on_plan("paid")).await.is_err());
        assert!(started.elapsed() < Duration::from_secs(2), "{mode:?}: {:?}", started.elapsed());
        // but the application can
        provider.set_context(&on_plan("paid")).await.unwrap();
        assert_eq!(read(&provider, "paid").await, Ok("paid".into()));
        assert_eq!(server.count(), 4, "{mode:?}");
    }
}

/// Conformance `initialisation-zero-interval`. The provider is then as after a timeout.
#[tokio::test]
async fn with_an_interval_of_zero_initialisation_fails_with_its_request() {
    for mode in [ConnectMode::ActivePolling, ConnectMode::PassivePolling] {
        for key in [SERVER_KEY, CLIENT_KEY] {
            // a request the application made before does not count
            for asked_before in [false, true] {
                let server = Server::start(|_| Answer::status(503).after(millis(100))).await;
                let provider = edge(&server, key).mode(mode).poll_interval(Duration::ZERO).build().unwrap();
                if asked_before {
                    let _ = provider.set_context(&on_plan("free")).await;
                }
                let before = server.count();
                let mut events = provider.events();
                let started = Instant::now();
                provider.clone().initialize(&on_plan("free")).await;
                let took = started.elapsed();
                assert!((millis(100)..Duration::from_secs(2)).contains(&took), "{mode:?} {key}: {took:?}");
                assert!(matches!(events.try_recv(), Ok(ProviderEvent::Error { fatal: false, .. })));
                assert_eq!(server.count(), before + 1);
                assert_eq!(provider.status(), ProviderStatus::Error);

                let dish = FeatureState::new("1", "dish", 1, FeatureType::String).with_value("juad");
                provider.repository().set_features(vec![dish], Source::Store("shelf"));
                assert_eq!(events.try_recv(), Ok(ProviderEvent::Ready));
                assert_eq!(read(&provider, "free").await, Ok("juad".into()));
            }
        }
    }
}

/// With no shutdown between, and with the context of the one user, which may not have been known at first.
#[tokio::test]
async fn one_that_failed_can_be_initialised_again() {
    for mode in [ConnectMode::Streaming, ConnectMode::ActivePolling, ConnectMode::PassivePolling] {
        for key in [SERVER_KEY, CLIENT_KEY] {
            for interval in [Duration::ZERO, millis(50)] {
                for known in [true, false] {
                    let what = format!("{mode:?}, {key}, {interval:?}, known: {known}");
                    let working = Arc::new(AtomicBool::new(false));
                    let works = working.clone();
                    let server = Server::start(move |asked| match works.load(Ordering::SeqCst) {
                        false => Answer::status(503),
                        true if asked.path == "/features" => evaluated(asked),
                        true => {
                            let free = json!([string("dish", 1, "free")]);
                            Answer::events(vec![(Duration::ZERO, event("features", None, &free))], true)
                        }
                    })
                    .await;
                    let policy = ReconnectPolicy { max_delay: millis(20), ..Default::default() };
                    let builder = edge(&server, key).mode(mode).reconnect_policy(policy);
                    let provider =
                        builder.poll_interval(interval).wait_for_ready(millis(300)).build().unwrap();
                    let mut events = provider.events();
                    let context = if known { on_plan("free") } else { EvaluationContext::default() };
                    provider.clone().initialize(&context).await;
                    let failed = events.try_recv();
                    assert!(matches!(failed, Ok(ProviderEvent::Error { fatal: false, .. })), "{what}");

                    working.store(true, Ordering::SeqCst);
                    let count = server.count();
                    provider.clone().initialize(&on_plan("free")).await;
                    assert_eq!(events.try_recv(), Ok(ProviderEvent::Ready), "{what}");
                    assert_eq!(provider.status(), ProviderStatus::Ready, "{what}");
                    assert_eq!(read(&provider, "free").await, Ok("free".into()), "{what}");
                    if key == SERVER_KEY {
                        let last = server.asked().pop().unwrap();
                        assert_eq!(last.header("x-featurehub"), Some("plan=free,userkey=lingling"), "{what}");
                    }
                    if interval.is_zero() && mode != ConnectMode::Streaming {
                        assert_eq!(server.count(), count + 1, "{what}");
                    }
                }
            }
        }
    }
}

/// Conformance `initialise-after-shutdown`: here a new provider is needed.
#[tokio::test]
async fn a_closed_provider_says_it_cannot_be_initialised_again() {
    let server = Server::start(evaluated).await;
    let provider = edge(&server, SERVER_KEY).poll_interval(Duration::ZERO).build().unwrap();
    provider.clone().initialize(&on_plan("free")).await;
    let mut events = provider.events();
    provider.close();
    provider.clone().initialize(&on_plan("free")).await;
    match events.try_recv() {
        Ok(ProviderEvent::Error { fatal: true, message }) => assert!(message.contains("create a new one")),
        other => panic!("{other:?}"),
    }
    assert_eq!(provider.status(), ProviderStatus::Error);
    let error = provider.resolve_string_value("dish", &on_plan("free")).await.unwrap_err();
    assert_eq!(error.code, EvaluationErrorCode::ProviderNotReady);
    assert!(error.message.unwrap().contains("create a new one"));
    assert_eq!(server.count(), 1);
}

/// Attaches after a wait, unless it refuses. Says when it is closed.
#[derive(Clone, Default)]
struct Shelf {
    wait: Duration,
    refuses: Arc<AtomicBool>,
    closed: Arc<AtomicUsize>,
}

#[async_trait]
impl FeatureStore for Shelf {
    async fn attach(&self, _: StoreTarget) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        tokio::time::sleep(self.wait).await;
        if self.refuses.swap(true, Ordering::SeqCst) {
            return Err("it is another provider's".into());
        }
        Ok(())
    }

    fn close(&self) {
        self.closed.fetch_add(1, Ordering::SeqCst);
    }
}

/// Conformance `cancelled-initialisation`.
#[tokio::test]
async fn an_initialisation_that_is_dropped_carries_on() {
    for mode in [ConnectMode::Streaming, ConnectMode::ActivePolling, ConnectMode::PassivePolling] {
        // while a store attaches, and while the features are on their way
        for attaching in [millis(200), Duration::ZERO] {
            let server = Server::start(|asked| {
                let answer = if asked.path == "/features" {
                    evaluated(asked)
                } else {
                    let free = json!([string("dish", 1, "free")]);
                    Answer::events(vec![(Duration::ZERO, event("features", None, &free))], true)
                };
                answer.after(millis(200))
            })
            .await;
            let shelf = Shelf { wait: attaching, ..Default::default() };
            let builder = edge(&server, SERVER_KEY).mode(mode).store(shelf.clone());
            let builder =
                if mode == ConnectMode::Streaming { builder } else { builder.poll_interval(Duration::ZERO) };
            let provider = builder.build().unwrap();
            let mut events = provider.events();
            let mut starting = provider.clone();
            let context = on_plan("free");
            let cancelled = tokio::time::timeout(millis(100), starting.initialize(&context)).await;
            assert!(cancelled.is_err());
            assert_eq!(provider.status(), ProviderStatus::Error, "as after a timeout");
            let ready = tokio::time::timeout(Duration::from_secs(3), events.recv()).await;
            assert_eq!(ready.expect("it never became ready"), Ok(ProviderEvent::Ready), "{mode:?}");
            assert_eq!(read(&provider, "free").await, Ok("free".into()));
            assert_eq!((server.count(), shelf.closed.load(Ordering::SeqCst)), (1, 0));
            provider.close();
            assert_eq!(shelf.closed.load(Ordering::SeqCst), 1);
        }
    }
}

/// Conformance `store-refused-stays-open`.
#[tokio::test]
async fn only_the_stores_that_attached_are_closed() {
    let shelf = Shelf::default();
    let with_shelf = || async {
        let mut provider = builder().store(shelf.clone()).wait_for_ready(millis(50)).build().unwrap();
        provider.initialize(&EvaluationContext::default()).await;
        provider
    };
    let (first, second) = (with_shelf().await, with_shelf().await);
    second.close();
    assert_eq!(shelf.closed.load(Ordering::SeqCst), 0, "it is the first's");
    first.close();
    assert_eq!(shelf.closed.load(Ordering::SeqCst), 1);

    // nor is one that a provider was never initialised with
    let unused = Shelf::default();
    drop(builder().store(unused.clone()).build().unwrap());
    assert_eq!(unused.closed.load(Ordering::SeqCst), 0);
}

/// Conformance `stale-unreadable-body`.
#[tokio::test]
async fn a_stale_environments_unreadable_body_is_an_error() {
    let server = Server::start(|asked| match asked.number {
        1 => Answer::text("<html>").with_status(236),
        _ => evaluated(asked).with_status(236),
    })
    .await;
    let provider = edge(&server, SERVER_KEY).poll_interval(millis(200)).build().unwrap();
    let stale_at_first = async {
        server.wait_for(1).await;
        tokio::time::sleep(millis(50)).await;
        provider.repository().is_environment_stale()
    };
    let mut starting = provider.clone();
    let context = on_plan("free");
    assert!(!tokio::join!(starting.initialize(&context), stale_at_first).1);
    assert!(provider.repository().is_environment_stale());
    assert_eq!(read(&provider, "free").await, Ok("free".into()));
    tokio::time::sleep(millis(300)).await;
    assert_eq!(server.count(), 2, "polling has stopped");
}

/// Conformance `yaml-after-featurehub`: a change of context can fetch features before any store is attached.
#[tokio::test]
async fn a_yaml_store_is_ignored_once_featurehub_has_sent_its_features() {
    let file = std::env::temp_dir().join(format!("featurehub-waits-{}.yaml", std::process::id()));
    std::fs::write(&file, "flagValues:\n  dish: juad\n  only-here: true\n").unwrap();
    for changing in [false, true] {
        let server = Server::start(|asked| match asked.number {
            1 => evaluated(asked),
            _ => Answer::status(503),
        })
        .await;
        let builder = edge(&server, SERVER_KEY).poll_interval(Duration::ZERO).wait_for_ready(millis(100));
        let provider = builder.store(LocalYamlStore::with_file(&file)).build().unwrap();
        provider.set_context(&on_plan("free")).await.unwrap();
        if changing {
            assert!(provider.set_context(&on_plan("paid")).await.is_err());
        }
        let told: Arc<Mutex<Vec<String>>> = Arc::default();
        let heard = told.clone();
        let _subscription = provider
            .repository()
            .subscribe_own(move |event| heard.lock().unwrap().push(format!("{event:?}")));
        provider.clone().initialize(&on_plan("free")).await;
        assert_eq!(*told.lock().unwrap(), Vec::<String>::new());
        assert!(provider.repository().feature("only-here").is_none());
        assert_eq!(provider.repository().feature("dish").unwrap().value, "free");
        let expected = if changing { Readiness::Stale } else { Readiness::Ready };
        assert_eq!(provider.repository().readiness(), expected);
    }

    let server = Server::start(|_| Answer::status(403)).await;
    let provider = edge(&server, SERVER_KEY)
        .poll_interval(Duration::ZERO)
        .store(LocalYamlStore::with_file(&file))
        .build()
        .unwrap();
    assert!(provider.set_context(&on_plan("free")).await.is_err());
    provider.clone().initialize(&on_plan("free")).await;
    assert_eq!(read(&provider, "free").await, Ok("juad".into()));
    std::fs::remove_file(&file).unwrap();
}
