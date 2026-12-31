//! What a repository listener may do (featurehub-protocol.yaml `repository.connection_events.no_locks`).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use open_feature::provider::FeatureProvider;
use open_feature::{EvaluationContext, EvaluationErrorCode};
use serde_json::json;

use super::server::*;

use crate::*;

const LIMIT: Duration = Duration::from_secs(4);

/// The one user, on this plan.
fn plan(plan: &str) -> EvaluationContext {
    EvaluationContext::default().with_targeting_key("lingling").with_custom_field("plan", plan)
}

/// "dish" is the plan's, by polling or streaming; FeatureHub rejects the one that is refused.
fn evaluated(asked: &Asked) -> Answer {
    let header = asked.header("x-featurehub").unwrap_or_default();
    if header.contains("refused") {
        return Answer::status(403);
    }
    let features = json!([string("dish", 1, header)]);
    if asked.path == "/features" {
        Answer::features(features)
    } else {
        Answer::events(vec![(millis(0), event("features", None, &features))], true)
    }
}

type Found = (Result<(), EvaluationErrorCode>, Result<String, EvaluationErrorCode>, Duration);

/// Has another thread change the user's plan to paid and read a flag, the first time that a listener is told this, and
/// waits for it.
fn change_plan_when_told(
    provider: &FeatureHubProvider,
    expected: Readiness,
) -> (RepositorySubscription, mpsc::Receiver<Found>) {
    let (give, found) = mpsc::channel();
    let told = AtomicBool::new(false);
    let runtime = tokio::runtime::Handle::current();
    let using = provider.clone();
    let subscription = provider.repository().subscribe(move |event| {
        if !matches!(event, RepositoryEvent::Readiness(told) if *told == expected)
            || told.swap(true, Ordering::SeqCst)
        {
            return;
        }
        let (provider, runtime) = (using.clone(), runtime.clone());
        let other = std::thread::spawn(move || {
            runtime.block_on(async {
                let started = Instant::now();
                let changed = provider.set_context(&plan("paid")).await.map_err(|error| error.code);
                let read = provider.resolve_string_value("dish", &plan("paid")).await;
                (changed, read.map(|found| found.value).map_err(|error| error.code), started.elapsed())
            })
        });
        let _ = give.send(other.join().unwrap());
    });
    (subscription, found)
}

/// Conformance `listeners-still-true`, its last run, and the same for the other changes of readiness.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_listener_may_wait_for_another_thread_that_changes_the_context() {
    listeners_that_wait().await;
}

#[tokio::test]
async fn a_listener_may_wait_with_a_single_threaded_runtime() {
    listeners_that_wait().await;
}

/// One that is no longer wanted is not told of what is still to be delivered.
#[tokio::test]
async fn a_listener_is_told_nothing_once_its_subscription_is_dropped() {
    let provider = builder().host("http://127.0.0.1:1").api_key(SERVER_KEY).build().unwrap();
    let repository = provider.repository();
    let (give, told) = mpsc::channel();
    let (go, wait) = mpsc::channel::<()>();
    let wait = std::sync::Mutex::new(wait);
    let _first = repository.subscribe(move |_| {
        let _ = wait.lock().unwrap().recv(); // until the second has been dropped
    });
    let second = repository.subscribe({
        let give = give.clone();
        move |_| give.send("the dropped one").unwrap()
    });
    let _third = repository.subscribe(move |_| give.send("the third").unwrap());
    repository.connection_failed();
    drop(second);
    drop(go);
    let told = tokio::task::spawn_blocking(move || told.recv_timeout(LIMIT)).await.unwrap();
    assert_eq!(told, Ok("the third"));
}

async fn listeners_that_wait() {
    let mut runs = Vec::new();
    for mode in [ConnectMode::Streaming, ConnectMode::ActivePolling, ConnectMode::PassivePolling] {
        for told_of in [Readiness::Ready, Readiness::Stale, Readiness::Failed] {
            runs.push(tokio::spawn(async move {
                let what = format!("{mode:?}, told of {told_of:?}");
                let server = Server::start(evaluated).await;
                let builder = edge(&server, SERVER_KEY).mode(mode).poll_interval(Duration::from_secs(60));
                let provider = builder.wait_for_ready(LIMIT).build().unwrap();
                let (_subscription, found) = change_plan_when_told(&provider, told_of);
                let first = plan(if told_of == Readiness::Failed { "refused" } else { "free" });
                provider.clone().initialize(&first).await;
                if told_of == Readiness::Stale {
                    let _ = provider.set_context(&plan("silver")).await;
                }
                let found = tokio::task::spawn_blocking(move || found.recv_timeout(LIMIT * 3)).await.unwrap();
                let (changed, read, took) = found.expect(&what);
                assert!(took < LIMIT / 2, "{what}: it took {took:?}, {changed:?}, {read:?}");
                if told_of == Readiness::Failed {
                    assert!(changed.is_err() && read.is_err(), "{what}");
                } else {
                    assert_eq!(changed, Ok(()), "{what}");
                    assert_eq!(read, Ok("plan=paid,userkey=lingling".into()), "{what}");
                }
            }));
        }
    }
    let mut failed = Vec::new();
    for run in runs {
        if let Err(error) = run.await {
            failed.push(error.to_string());
        }
    }
    assert!(failed.is_empty(), "{failed:#?}");
}

/// Nothing waits for a listener to finish (`no_locks`): not closing the provider, dropping it, nor the end of the
/// runtime.
#[test]
fn nothing_waits_for_a_listener_that_does_not_return() {
    let (go, wait) = mpsc::channel::<()>();
    let wait = std::sync::Mutex::new(wait);
    let (done, finished) = mpsc::channel();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let server = runtime.block_on(Server::start(evaluated));
        let provider = edge(&server, SERVER_KEY).mode(ConnectMode::Streaming).build().unwrap();
        let (give, told) = mpsc::channel();
        let subscription = provider.repository().subscribe(move |_| {
            let _ = give.send(());
            let _ = wait.lock().unwrap().recv();
        });
        runtime.block_on(provider.clone().initialize(&plan("free")));
        told.recv().unwrap();
        let started = Instant::now();
        provider.close();
        done.send(started.elapsed()).unwrap();
        let started = Instant::now();
        drop((subscription, provider, server));
        done.send(started.elapsed()).unwrap();
        let started = Instant::now();
        drop(runtime);
        done.send(started.elapsed()).unwrap();
    });
    for step in ["closing", "dropping", "ending the runtime"] {
        let took = finished.recv_timeout(LIMIT).unwrap_or_else(|_| panic!("{step} waits for the listener"));
        assert!(took < Duration::from_secs(1), "{step}: {took:?}");
    }
    drop(go);
}

/// The listener itself reads a flag, with passive polling that is always due.
#[tokio::test]
async fn a_listener_that_reads_a_flag_does_not_wait_for_its_own_request() {
    let server = Server::start(evaluated).await;
    let builder = edge(&server, SERVER_KEY).mode(ConnectMode::PassivePolling).poll_interval(millis(1));
    let provider = builder.wait_for_ready(LIMIT).build().unwrap();
    let (give, found) = mpsc::channel();
    let (using, runtime) = (provider.clone(), tokio::runtime::Handle::current());
    let _subscription = provider.repository().subscribe(move |event| {
        if matches!(event, RepositoryEvent::Readiness(Readiness::Ready)) {
            let started = Instant::now();
            let read = runtime.block_on(using.resolve_string_value("dish", &plan("free")));
            let _ = give.send((read.map(|found| found.value).ok(), started.elapsed()));
        }
    });
    provider.clone().initialize(&plan("free")).await;
    let (read, took) =
        tokio::task::spawn_blocking(move || found.recv_timeout(LIMIT * 2)).await.unwrap().unwrap();
    assert_eq!(read.as_deref(), Some("plan=free,userkey=lingling"));
    assert!(took < Duration::from_secs(1), "{took:?}");
}
