//! What a repository listener may do (featurehub-protocol.yaml `repository.connection_events.no_locks`).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc};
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
    // silver's take a while: a listener is not told of a readiness that is over before its turn comes
    let delay = millis(if header.contains("silver") { 500 } else { 0 });
    let features = json!([string("dish", 1, header)]);
    if asked.path == "/features" {
        Answer::features(features).after(delay)
    } else {
        Answer::events(vec![(delay, event("features", None, &features))], true)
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

/// While a listener of the application's is blocked, the provider still hears of changes and reports its events.
#[tokio::test]
async fn a_provider_reports_its_events_while_a_listener_is_blocked() {
    let server = Server::start(evaluated).await;
    let provider = edge(&server, SERVER_KEY).mode(ConnectMode::Streaming).build().unwrap();
    let mut events = provider.events();
    let (go, wait) = mpsc::channel::<()>();
    let wait = std::sync::Mutex::new(wait);
    let (give, told) = mpsc::channel();
    let _subscription = provider.repository().subscribe(move |_| {
        let _ = give.send(());
        let _ = wait.lock().unwrap().recv();
    });
    provider.clone().initialize(&plan("free")).await;
    tokio::task::spawn_blocking(move || told.recv_timeout(LIMIT)).await.unwrap().expect("it is blocked");
    let newer = json!({"id": "id-tofu", "key": "tofu", "version": 1, "type": "STRING", "value": "uni"});
    provider.repository().apply_event("feature", &newer.to_string());
    provider.repository().connection_failed();
    let expected = [
        ProviderEvent::Ready,
        ProviderEvent::ConfigurationChanged { flags_changed: vec!["tofu".into()] },
        ProviderEvent::Stale,
    ];
    for expected in expected {
        let event = tokio::time::timeout(Duration::from_secs(1), events.recv()).await;
        assert_eq!(event.expect("nothing was reported"), Ok(expected));
    }
    drop(go);
}

/// The interval has passed when a listener changes the user's plan: one request, for the new plan, brings its features.
#[tokio::test]
async fn a_listener_that_changes_the_plan_when_a_poll_is_due_makes_one_request() {
    let server = Server::start(evaluated).await;
    let interval = millis(200);
    let builder = edge(&server, SERVER_KEY).mode(ConnectMode::PassivePolling).poll_interval(interval);
    let provider = builder.wait_for_ready(LIMIT).build().unwrap();
    let (give, found) = mpsc::channel();
    let (using, runtime) = (provider.clone(), tokio::runtime::Handle::current());
    let _subscription = provider.repository().subscribe(move |event| {
        if matches!(event, RepositoryEvent::FeatureReceived(..)) {
            std::thread::sleep(interval * 2);
            let read = runtime.block_on(using.resolve_string_value("dish", &plan("paid")));
            let _ = give.send(read.map(|found| found.value).ok());
        }
    });
    provider.clone().initialize(&plan("free")).await;
    // something for the listener to be told of
    let other = json!({"id": "id-tofu", "key": "tofu", "version": 1, "type": "STRING", "value": "uni"});
    provider.repository().apply_event("feature", &other.to_string());
    let found = tokio::task::spawn_blocking(move || found.recv_timeout(LIMIT * 2)).await.unwrap();
    assert_eq!(found.unwrap().as_deref(), Some("plan=paid,userkey=lingling"));
    let asked = server.asked();
    let plans: Vec<_> = asked.iter().map(|asked| asked.header("x-featurehub").unwrap()).collect();
    assert_eq!(plans, ["plan=free,userkey=lingling", "plan=paid,userkey=lingling"]);
}

/// A listener can hold the last clone of the provider, which closes when the listener is dropped.
#[test]
fn dropping_a_subscription_may_drop_the_provider() {
    for in_a_runtime in [false, true] {
        let (done, finished) = mpsc::channel();
        std::thread::spawn(move || {
            let runtime = tokio::runtime::Runtime::new().unwrap();
            let _entered = in_a_runtime.then(|| runtime.enter());
            let provider = builder().host("http://127.0.0.1:1").api_key(SERVER_KEY).build().unwrap();
            let repository = provider.repository().clone();
            let used = provider.clone();
            let subscription = repository.subscribe(move |_| {
                let _ = used.repository().readiness();
            });
            drop(provider);
            drop(subscription);
            // the repository still works
            done.send(repository.readiness()).unwrap();
        });
        let readiness = finished.recv_timeout(LIMIT).expect("dropping the subscription hangs");
        assert_eq!(readiness, Readiness::NotReady, "in a runtime: {in_a_runtime}");
    }
}

/// Says which plans it is asked for, and answers after a while.
struct Recording(crate::transport::TransportTarget, Arc<std::sync::Mutex<Vec<String>>>);

#[async_trait]
impl Transport for Recording {
    async fn start(&self) {
        self.context_changed().await;
    }
    async fn context_changed(&self) {
        let receiver = self.0.repository.receiver();
        let header = receiver.context_header().unwrap_or_default().to_owned();
        self.1.lock().unwrap().push(header.clone());
        tokio::time::sleep(millis(100)).await;
        receiver.set_features(vec![
            FeatureState::new("id-dish", "dish", 1, FeatureType::String).with_value(header)
        ]);
    }
    fn close(&self) {}
}

/// Changes the user's plan to gold, once, when a listener is told of something.
fn change_to_gold_when(
    provider: &FeatureHubProvider,
    told_of: impl Fn(&RepositoryEvent) -> bool + Send + Sync + 'static,
) -> (RepositorySubscription, mpsc::Receiver<Result<(), EvaluationErrorCode>>) {
    let (give, changed) = mpsc::channel();
    let (using, runtime) = (provider.clone(), tokio::runtime::Handle::current());
    let once = AtomicBool::new(false);
    let subscription = provider.repository().subscribe(move |event| {
        if told_of(event) && !once.swap(true, Ordering::SeqCst) {
            let result = runtime.block_on(using.set_context(&plan("gold")));
            let _ = give.send(result.map_err(|error| error.code));
        }
    });
    (subscription, changed)
}

async fn ends_with_gold(provider: &FeatureHubProvider, asked: impl Fn() -> Vec<String>, what: &str) {
    let gold = "plan=gold,userkey=lingling";
    let read = provider.resolve_string_value("dish", &plan("gold")).await;
    assert_eq!(read.map(|found| found.value).map_err(|error| error.code), Ok(gold.into()), "{what}");
    tokio::time::sleep(millis(150)).await; // nothing older comes after it
    let asked = asked();
    let first = asked.iter().position(|header| header == gold).expect(what);
    assert!(asked[first..].iter().all(|header| header == gold), "{what}: {asked:?}");
    assert_eq!(provider.repository().context_header().as_deref(), Some(gold), "{what}");
}

/// Conformance `context-changed-by-a-listener`: the plan goes from free to paid, and a listener changes it to gold.
#[tokio::test]
async fn a_plan_that_a_listener_changes_during_a_change_is_the_last_one_asked_for() {
    for mode in [
        Some(ConnectMode::Streaming),
        Some(ConnectMode::ActivePolling),
        Some(ConnectMode::PassivePolling),
        None,
    ] {
        let server = Server::start(|asked| evaluated(asked).after(millis(100))).await;
        let told: Arc<std::sync::Mutex<Vec<String>>> = Arc::default();
        let provider = match mode {
            Some(mode) => edge(&server, SERVER_KEY).mode(mode).poll_interval(Duration::from_secs(60)),
            None => {
                let told = told.clone();
                builder().send_context(true).transport(move |target| Recording(target, told))
            }
        }
        .build()
        .unwrap();
        provider.clone().initialize(&plan("free")).await;
        let stale = |event: &RepositoryEvent| matches!(event, RepositoryEvent::Readiness(Readiness::Stale));
        let (_subscription, changed) = change_to_gold_when(&provider, stale);
        let _ = provider.set_context(&plan("paid")).await;
        let changed = tokio::task::spawn_blocking(move || changed.recv_timeout(LIMIT)).await.unwrap();
        let what = format!("{mode:?}");
        assert_eq!(changed, Ok(Ok(())), "{what}");
        let asked = || match mode {
            Some(_) => {
                server.asked().iter().map(|asked| asked.header("x-featurehub").unwrap().to_owned()).collect()
            }
            None => told.lock().unwrap().clone(),
        };
        ends_with_gold(&provider, asked, &what).await;
    }
}

/// Brings features at once, and is then slow to attach.
struct SlowToAttach;

#[async_trait]
impl FeatureStore for SlowToAttach {
    async fn attach(&self, target: StoreTarget) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let dish = FeatureState::new("id-dish", "dish", 0, FeatureType::String).with_value("the store's");
        target.repository.set_features(vec![dish], Source::Store("juad-store"));
        tokio::time::sleep(millis(300)).await;
        Ok(())
    }
    fn close(&self) {}
}

/// The same while the connection is being made, which a change that began before can still be waiting for.
#[tokio::test]
async fn a_plan_that_a_listener_changes_as_the_connection_is_made_is_the_last_one_asked_for() {
    for mode in [ConnectMode::Streaming, ConnectMode::ActivePolling, ConnectMode::PassivePolling] {
        for changing in [false, true] {
            let what = format!("{mode:?}, changing: {changing}");
            let server = Server::start(evaluated).await;
            let builder = edge(&server, SERVER_KEY).mode(mode).poll_interval(Duration::from_secs(60));
            let provider = builder.store(SlowToAttach).build().unwrap();
            let received = |event: &RepositoryEvent| {
                matches!(event, RepositoryEvent::FeaturesReceived(_, Source::Store(_)))
            };
            let (_subscription, changed) = change_to_gold_when(&provider, received);
            // with polling this asks before there is a connection; the store's features end its wait
            let using = provider.clone();
            let first = changing.then(|| {
                tokio::spawn(async move {
                    let _ = using.set_context(&plan("free")).await;
                })
            });
            tokio::task::yield_now().await;
            provider.clone().initialize(&plan("paid")).await;
            let changed = tokio::task::spawn_blocking(move || changed.recv_timeout(LIMIT)).await.unwrap();
            assert_eq!(changed, Ok(Ok(())), "{what}");
            if let Some(first) = first {
                first.await.unwrap();
            }
            let asked = || {
                server.asked().iter().map(|asked| asked.header("x-featurehub").unwrap().to_owned()).collect()
            };
            ends_with_gold(&provider, asked, &what).await;
        }
    }
}

/// The request for paid is never answered: gold is asked for once paid's wait has ended.
#[tokio::test]
async fn a_plan_whose_request_never_answers_does_not_use_up_the_next_ones_wait() {
    let limit = millis(500);
    for mode in [ConnectMode::Streaming, ConnectMode::ActivePolling, ConnectMode::PassivePolling] {
        for by_reading in [false, true] {
            let what = format!("{mode:?}, by reading a flag: {by_reading}");
            let server = Server::start(|asked| match asked.header("x-featurehub").unwrap_or_default() {
                header if header.contains("paid") => Answer::never(),
                _ => evaluated(asked).after(millis(200)),
            })
            .await;
            let builder = edge(&server, SERVER_KEY).mode(mode).poll_interval(Duration::from_secs(60));
            let provider = builder.wait_for_ready(limit).build().unwrap();
            provider.clone().initialize(&plan("free")).await;
            let change = |to: &'static str| {
                let provider = provider.clone();
                async move {
                    let started = Instant::now();
                    let result = match by_reading {
                        true => provider.resolve_string_value("dish", &plan(to)).await.map(|_| ()),
                        false => provider.set_context(&plan(to)).await,
                    };
                    (result.map_err(|error| error.code), started.elapsed())
                }
            };
            let (paid, gold) = tokio::join!(biased; change("paid"), change("gold"));
            assert_eq!(paid.0, Err(EvaluationErrorCode::ProviderNotReady), "{what}");
            assert_eq!(gold.0, Ok(()), "{what}");
            assert!(gold.1 < limit * 2, "{what}: {:?}", gold.1);
            let asked = || {
                server.asked().iter().map(|asked| asked.header("x-featurehub").unwrap().to_owned()).collect()
            };
            ends_with_gold(&provider, asked, &what).await;
        }
    }
}

/// Those that wait for the same plan share one wait, however many they are and whenever they began.
#[tokio::test]
async fn flags_read_for_a_plan_that_never_answers_share_its_wait() {
    let limit = millis(400);
    let server = Server::start(|asked| match asked.header("x-featurehub").unwrap_or_default() {
        header if header.contains("free") => evaluated(asked),
        _ => Answer::never(),
    })
    .await;
    let builder = edge(&server, SERVER_KEY).mode(ConnectMode::PassivePolling);
    let provider = builder.poll_interval(Duration::from_secs(60)).wait_for_ready(limit).build().unwrap();
    provider.clone().initialize(&plan("free")).await;
    let started = Instant::now();
    let reads: Vec<_> = ["paid", "gold", "gold", "gold", "gold", "gold"]
        .into_iter()
        .map(|to| {
            let provider = provider.clone();
            tokio::spawn(async move {
                let read = provider.resolve_string_value("dish", &plan(to)).await;
                read.map(|found| found.value).map_err(|error| error.code)
            })
        })
        .collect();
    for read in reads {
        assert_eq!(read.await.unwrap(), Err(EvaluationErrorCode::ProviderNotReady));
    }
    let took = started.elapsed();
    assert!((limit * 2..limit * 3).contains(&took), "one wait for each plan: {took:?}");
    assert_eq!(server.count(), 3);
}

type Read = Result<String, EvaluationErrorCode>;

/// Reads "dish" for the user on this plan, on a task of its own.
fn reading(provider: &FeatureHubProvider, to: &'static str) -> tokio::task::JoinHandle<(Read, Duration)> {
    let provider = provider.clone();
    tokio::spawn(async move {
        let started = Instant::now();
        let read = provider.resolve_string_value("dish", &plan(to)).await;
        (read.map(|found| found.value).map_err(|error| error.code), started.elapsed())
    })
}

fn plans_asked_for(server: &Server) -> Vec<String> {
    let plan = |asked: &Asked| {
        let header = asked.header("x-featurehub").unwrap().to_owned();
        header.trim_start_matches("plan=").split(',').next().unwrap().to_owned()
    };
    server.asked().iter().map(plan).collect()
}

/// Conformance `single-context`: paid is never answered, and gold just before its own wait ends (`own_wait`).
#[tokio::test]
async fn a_queued_plan_has_a_whole_wait_of_its_own() {
    for mode in [ConnectMode::Streaming, ConnectMode::ActivePolling, ConnectMode::PassivePolling] {
        let server = Server::start(|asked| match asked.header("x-featurehub").unwrap_or_default() {
            header if header.contains("paid") => Answer::never(),
            header if header.contains("gold") => evaluated(asked).after(millis(700)),
            _ => evaluated(asked),
        })
        .await;
        let builder = edge(&server, SERVER_KEY).mode(mode).poll_interval(Duration::from_secs(60));
        let provider = builder.wait_for_ready(millis(1000)).build().unwrap();
        provider.clone().initialize(&plan("free")).await;
        let (paid, first, second) =
            (reading(&provider, "paid"), reading(&provider, "gold"), reading(&provider, "gold"));
        assert_eq!(paid.await.unwrap().0, Err(EvaluationErrorCode::ProviderNotReady), "{mode:?}");
        for gold in [first, second] {
            assert_eq!(gold.await.unwrap().0, Ok("plan=gold,userkey=lingling".into()), "{mode:?}");
        }
        assert_eq!(plans_asked_for(&server), ["free", "paid", "gold"], "{mode:?}");
    }
}

/// One that joins a wait for the same plan ends with it, and the next has a new one.
#[tokio::test]
async fn a_read_that_joins_a_wait_ends_with_it() {
    let server = Server::start(|asked| match asked.header("x-featurehub").unwrap_or_default() {
        header if header.contains("paid") => Answer::never(),
        _ => evaluated(asked),
    })
    .await;
    let builder =
        edge(&server, SERVER_KEY).poll_interval(Duration::from_secs(60)).wait_for_ready(millis(600));
    let provider = builder.build().unwrap();
    provider.clone().initialize(&plan("free")).await;
    let first = reading(&provider, "paid");
    tokio::time::sleep(millis(300)).await;
    let second = reading(&provider, "paid");
    assert!(first.await.unwrap().0.is_err());
    let (second, took) = second.await.unwrap();
    assert!(second.is_err() && took < millis(450), "{took:?}");
    let (third, took) = reading(&provider, "paid").await.unwrap();
    assert!(third.is_err() && took >= millis(590), "{took:?}");
    assert_eq!(plans_asked_for(&server), ["free", "paid"]);
}

/// Reads of one plan share its request though another plan was queued between them.
#[tokio::test]
async fn reads_made_while_their_plan_is_queued_share_its_request() {
    let server = Server::start(|asked| evaluated(asked).after(millis(100))).await;
    let builder = edge(&server, SERVER_KEY).poll_interval(Duration::from_secs(60));
    let provider = builder.build().unwrap();
    provider.clone().initialize(&plan("free")).await;
    let order = ["paid", "gold", "silver", "gold"];
    let reads = order.map(|to| (to, reading(&provider, to)));
    for (to, read) in reads {
        assert_eq!(read.await.unwrap().0, Ok(format!("plan={to},userkey=lingling")));
    }
    assert_eq!(plans_asked_for(&server), ["free", "paid", "gold", "silver"]);
    // the last change that is made is the last one asked for, though the same plan was queued before
    let change = |to: &'static str| {
        let provider = provider.clone();
        async move { provider.set_context(&plan(to)).await.map_err(|error| error.code) }
    };
    let changed = tokio::join!(biased; change("free"), change("paid"), change("gold"), change("paid"));
    assert_eq!(changed, (Ok(()), Ok(()), Ok(()), Ok(())));
    assert_eq!(plans_asked_for(&server)[4..], ["free", "paid", "gold", "paid"]);
}

/// A read whose application stopped waiting leaves the others that share its wait to end it.
#[tokio::test]
async fn a_read_that_is_given_up_does_not_end_the_wait_of_the_others() {
    let server = Server::start(|asked| evaluated(asked).after(millis(200))).await;
    let builder = edge(&server, SERVER_KEY).poll_interval(Duration::from_secs(60));
    let provider = builder.build().unwrap();
    provider.clone().initialize(&plan("free")).await;
    let first = reading(&provider, "paid");
    tokio::time::sleep(millis(50)).await;
    let second = reading(&provider, "paid");
    tokio::time::sleep(millis(20)).await;
    first.abort();
    assert_eq!(second.await.unwrap().0, Ok("plan=paid,userkey=lingling".into()));
    assert_eq!(plans_asked_for(&server), ["free", "paid"]);
}

/// A read for free waits for a poll when the plan changes to paid: it does not change it back (`overtaken`).
#[tokio::test]
async fn a_read_that_is_overtaken_does_not_change_the_plan_back() {
    let server =
        Server::start(|asked| evaluated(asked).after(millis(if asked.number == 2 { 400 } else { 0 }))).await;
    let builder = edge(&server, SERVER_KEY).mode(ConnectMode::PassivePolling).poll_interval(millis(200));
    let provider = builder.build().unwrap();
    provider.clone().initialize(&plan("free")).await;
    tokio::time::sleep(millis(250)).await;
    let free = reading(&provider, "free");
    server.wait_for(2).await;
    provider.set_context(&plan("paid")).await.unwrap();
    let free = free.await.unwrap().0;
    let own = [Ok("plan=free,userkey=lingling".into()), Err(EvaluationErrorCode::ProviderNotReady)];
    assert!(own.contains(&free), "{free:?}");
    assert_eq!(plans_asked_for(&server), ["free", "free", "paid"]);
    assert_eq!(provider.repository().context_header().as_deref(), Some("plan=paid,userkey=lingling"));
}

/// Conformance `context-changed-by-a-listener`: one told of paid's features starts a read for gold.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_for_gold_that_a_listener_starts_gives_nobody_else_golds_value() {
    for mode in [ConnectMode::Streaming, ConnectMode::ActivePolling, ConnectMode::PassivePolling] {
        for _ in 0..20 {
            let server = Server::start(evaluated).await;
            let builder = edge(&server, SERVER_KEY).mode(mode).poll_interval(Duration::from_secs(60));
            let provider = builder.build().unwrap();
            provider.clone().initialize(&plan("free")).await;
            let (give, started) = mpsc::channel();
            let using = provider.clone();
            let _subscription = provider.repository().subscribe(move |event| {
                let RepositoryEvent::FeaturesReceived(features, _) = event else { return };
                if features.iter().any(|feature| feature.value == json!("plan=paid,userkey=lingling")) {
                    let _ = give.send(reading(&using, "gold"));
                }
            });
            let reads: Vec<_> = (0..4).map(|_| reading(&provider, "paid")).collect();
            for paid in reads {
                let paid = paid.await.unwrap().0;
                let own =
                    [Ok("plan=paid,userkey=lingling".into()), Err(EvaluationErrorCode::ProviderNotReady)];
                assert!(own.contains(&paid), "{mode:?}: {paid:?}");
            }
            let gold =
                tokio::task::spawn_blocking(move || started.recv_timeout(LIMIT).unwrap()).await.unwrap();
            assert_eq!(gold.await.unwrap().0, Ok("plan=gold,userkey=lingling".into()), "{mode:?}");
            assert_eq!(plans_asked_for(&server), ["free", "paid", "gold"], "{mode:?}");
        }
    }
}

/// A listener that removes itself while it is told of something (`no_locks`).
#[test]
fn a_listener_may_remove_itself_while_it_is_told() {
    for in_a_runtime in [false, true] {
        let (done, finished) = mpsc::channel();
        std::thread::spawn(move || {
            let runtime = tokio::runtime::Runtime::new().unwrap();
            let _entered = in_a_runtime.then(|| runtime.enter());
            let repository = FeatureRepository::new();
            let itself: Arc<std::sync::Mutex<Option<RepositorySubscription>>> = Arc::default();
            let (mine, give) = (itself.clone(), done.clone());
            let subscription = repository.subscribe(move |_| {
                let subscription = mine.lock().unwrap().take();
                drop(subscription);
                give.send("told").unwrap();
            });
            *itself.lock().unwrap() = Some(subscription);
            repository.connection_failed(); // two events: its readiness, and the failure
            std::thread::sleep(millis(200));
            done.send("done").unwrap();
        });
        let told: Vec<_> = (0..2).map(|_| finished.recv_timeout(LIMIT)).collect();
        assert_eq!(told, [Ok("told"), Ok("done")], "in a runtime: {in_a_runtime}");
    }
}

/// What a store or a transport of the application's own has: when it goes, or is closed, another thread closes the
/// provider and reads a flag, and it waits for that.
struct UsesTheProvider(Arc<std::sync::Mutex<Option<FeatureHubProvider>>>, tokio::runtime::Handle);

impl UsesTheProvider {
    fn use_it(&self) {
        let Some(provider) = self.0.lock().unwrap().clone() else { return };
        let runtime = self.1.clone();
        let other = std::thread::spawn(move || {
            provider.close();
            let _ = runtime.block_on(provider.resolve_string_value("dish", &plan("free")));
            drop(provider);
        });
        other.join().unwrap();
    }
}

impl Drop for UsesTheProvider {
    fn drop(&mut self) {
        self.use_it();
    }
}

struct Closing(UsesTheProvider);

#[async_trait]
impl FeatureStore for Closing {
    async fn attach(&self, _: StoreTarget) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        Ok(())
    }
    fn close(&self) {
        self.0.use_it();
    }
}

#[async_trait]
impl Transport for Closing {
    async fn start(&self) {}
    async fn context_changed(&self) {}
    async fn refresh_if_stale(&self) {
        // what this holds goes when the provider is closed, as its future is dropped
        let _held = UsesTheProvider(self.0 .0.clone(), self.0 .1.clone());
        std::future::pending().await
    }
    fn close(&self) {
        self.0.use_it();
    }
}

/// Never attaches, so what it holds goes when the provider is closed.
struct NeverAttaches(UsesTheProvider);

#[async_trait]
impl FeatureStore for NeverAttaches {
    async fn attach(&self, _: StoreTarget) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let _held = UsesTheProvider(self.0 .0.clone(), self.0 .1.clone());
        std::future::pending().await
    }
}

/// Conformance `listeners-still-true`, its stores and connections that are closed or let go of.
#[test]
fn closing_what_the_application_gave_waits_for_nothing() {
    for (what, attaches, reads) in [
        ("a store and a transport", true, false),
        ("a store attaching", false, false),
        ("a read", true, true),
    ] {
        let (done, finished) = mpsc::channel();
        std::thread::spawn(move || {
            let runtime =
                tokio::runtime::Builder::new_multi_thread().worker_threads(4).enable_all().build().unwrap();
            runtime.block_on(async {
                let itself = Arc::<std::sync::Mutex<Option<FeatureHubProvider>>>::default();
                let uses = || UsesTheProvider(itself.clone(), tokio::runtime::Handle::current());
                let transport = Closing(uses());
                let builder = builder().send_context(true).transport(move |_| transport);
                let builder = match attaches {
                    true => builder.store(Closing(uses())),
                    false => builder.store(NeverAttaches(uses())),
                };
                let provider = builder.build().unwrap();
                *itself.lock().unwrap() = Some(provider.clone());
                let mut starting = provider.clone();
                let starting = tokio::spawn(async move { starting.initialize(&plan("free")).await });
                tokio::time::sleep(millis(100)).await;
                let read = reads.then(|| reading(&provider, "free"));
                tokio::time::sleep(millis(100)).await;
                provider.close();
                starting.await.unwrap();
                if let Some(read) = read {
                    assert!(read.await.unwrap().0.is_err());
                }
                itself.lock().unwrap().take(); // nothing uses it after
                drop(provider);
                tokio::time::sleep(millis(50)).await;
            });
            drop(runtime);
            done.send(()).unwrap();
        });
        assert!(finished.recv_timeout(LIMIT).is_ok(), "{what}: it hangs");
    }
}

/// A read that has a poll to wait for, and then its plan's features, has one wait for both.
#[tokio::test]
async fn a_read_that_waits_for_a_poll_has_no_second_wait() {
    let limit = millis(400);
    let server = Server::start(|asked| match asked.number {
        1 => evaluated(asked),
        2 => Answer::status(503),
        _ => Answer::never(),
    })
    .await;
    let builder = edge(&server, SERVER_KEY).mode(ConnectMode::PassivePolling).poll_interval(millis(500));
    let provider = builder.wait_for_ready(limit).build().unwrap();
    provider.clone().initialize(&plan("free")).await;
    assert!(reading(&provider, "paid").await.unwrap().0.is_err());
    tokio::time::sleep(millis(200)).await; // a poll is due
    let (read, took) = reading(&provider, "paid").await.unwrap();
    assert_eq!(read, Err(EvaluationErrorCode::ProviderNotReady));
    assert!(took < limit * 3 / 2, "{took:?}");
    assert_eq!(server.count(), 3);
}

const MODES: [ConnectMode; 3] =
    [ConnectMode::Streaming, ConnectMode::ActivePolling, ConnectMode::PassivePolling];

/// The first half of the plan's features, and then nothing.
fn half(asked: &Asked) -> Answer {
    let whole = match asked.path == "/features" {
        true => json!([{"features": [string("dish", 1, "half")]}]).to_string(),
        false => event("features", None, &json!([string("dish", 1, "half")])),
    };
    Answer::events(vec![(Duration::ZERO, whole[..whole.len() / 2].to_owned())], true)
}

/// Conformance `polling-request-never-answered`, and `single-context` with half an answer: no request times out.
#[tokio::test]
async fn an_older_plans_request_does_not_hold_up_the_new_plans() {
    for mode in MODES {
        for in_part in [false, true] {
            let what = format!("{mode:?}, in part: {in_part}");
            let server = Server::start(move |asked| match asked.header("x-featurehub").unwrap_or_default() {
                header if !header.contains("free") => evaluated(asked),
                _ if in_part => half(asked),
                _ => Answer::never(),
            })
            .await;
            let builder = edge(&server, SERVER_KEY).mode(mode).poll_interval(Duration::from_secs(60));
            let provider = builder.wait_for_ready(millis(400)).build().unwrap();
            provider.clone().initialize(&plan("free")).await;
            let (paid, took) = reading(&provider, "paid").await.unwrap();
            assert_eq!(paid, Ok("plan=paid,userkey=lingling".into()), "{what}");
            assert!(took < millis(300), "{what}: {took:?}");
            // and the other way, by several reads at once, with gold behind them
            let reads: Vec<_> = (0..5).map(|_| reading(&provider, "free")).collect();
            let gold = reading(&provider, "gold");
            for free in reads {
                let (free, took) = free.await.unwrap();
                assert_eq!(free, Err(EvaluationErrorCode::ProviderNotReady), "{what}");
                assert!((millis(390)..millis(600)).contains(&took), "{what}: {took:?}");
            }
            assert_eq!(gold.await.unwrap().0, Ok("plan=gold,userkey=lingling".into()), "{what}");
            assert_eq!(plans_asked_for(&server), ["free", "paid", "free", "gold"], "{what}");
        }
    }
}

/// A request's timeout covers the whole answer, and polling goes on after it.
#[tokio::test]
async fn half_an_answer_ends_when_the_request_times_out() {
    let server = Server::start(|asked| if asked.number == 1 { half(asked) } else { evaluated(asked) }).await;
    let builder = edge(&server, SERVER_KEY).mode(ConnectMode::ActivePolling).poll_interval(millis(100));
    let provider = builder.request_timeout(millis(200)).build().unwrap();
    provider.clone().initialize(&plan("free")).await;
    assert_eq!(reading(&provider, "free").await.unwrap().0, Ok("plan=free,userkey=lingling".into()));
}

/// A listener changes the plan straight back (`changed_back`), and the server answers 304 to any ETag it gave.
#[tokio::test]
async fn a_plan_that_is_changed_straight_back_is_asked_for_again() {
    for mode in MODES.map(Some).into_iter().chain([None]) {
        let what = format!("{mode:?}");
        let server = Server::start(|asked| match asked.header("if-none-match") {
            Some(_) => Answer::status(304),
            None => evaluated(asked).header("etag", "\"kwong\""),
        })
        .await;
        let told: Arc<std::sync::Mutex<Vec<String>>> = Arc::default();
        let provider = match mode {
            Some(mode) => edge(&server, SERVER_KEY).mode(mode).poll_interval(Duration::from_secs(60)),
            None => {
                let told = told.clone();
                builder().send_context(true).transport(move |target| Recording(target, told))
            }
        }
        .build()
        .unwrap();
        provider.clone().initialize(&plan("free")).await;
        let (give, changed) = mpsc::channel();
        let (using, runtime) = (provider.clone(), tokio::runtime::Handle::current());
        let once = AtomicBool::new(false);
        let _subscription = provider.repository().subscribe(move |event| {
            if matches!(event, RepositoryEvent::Readiness(Readiness::Stale))
                && !once.swap(true, Ordering::SeqCst)
            {
                give.send(runtime.block_on(using.set_context(&plan("free"))).is_ok()).unwrap();
            }
        });
        let _ = provider.set_context(&plan("paid")).await;
        let changed = tokio::task::spawn_blocking(move || changed.recv_timeout(LIMIT)).await.unwrap();
        assert_eq!(changed, Ok(true), "{what}");
        let free = "plan=free,userkey=lingling";
        let held = provider.repository().feature("dish").unwrap();
        assert_eq!(held.value, json!(free), "{what}");
        assert_eq!(provider.repository().readiness(), Readiness::Ready, "{what}");
        let asked = match mode {
            Some(_) => server.asked().iter().map(|a| a.header("x-featurehub").unwrap().to_owned()).collect(),
            None => told.lock().unwrap().clone(),
        };
        assert!(asked.len() >= 2 && asked.last().unwrap() == free, "{what}: {asked:?}");
    }
}

/// The application sets paid again as paid's features arrive, with gold queued: paid is the last it set (`own_wait`).
#[tokio::test]
async fn the_last_plan_the_application_sets_is_the_last_one_asked_for() {
    for mode in MODES {
        let server = Server::start(|asked| evaluated(asked).after(millis(50))).await;
        let builder = edge(&server, SERVER_KEY).mode(mode).poll_interval(Duration::from_secs(60));
        let provider = builder.build().unwrap();
        provider.clone().initialize(&plan("free")).await;
        let set = |to: &'static str| {
            let provider = provider.clone();
            Box::pin(async move { provider.set_context(&plan(to)).await.map_err(|error| error.code) })
        };
        let last = Arc::new(std::sync::Mutex::new(Some(set("paid"))));
        let (give, polled) = mpsc::channel();
        let _subscription = provider.repository().subscribe_own(move |event| {
            let RepositoryEvent::FeaturesReceived(features, _) = event else { return };
            if features[0].value == json!("plan=paid,userkey=lingling") {
                // as far as it gets before those that wait have been woken
                let Some(mut setting) = last.lock().unwrap().take() else { return };
                let done = futures_util::FutureExt::now_or_never(&mut setting);
                give.send((setting, done)).unwrap();
            }
        });
        let changed = tokio::join!(biased; set("paid"), set("gold"));
        assert_eq!(changed, (Ok(()), Ok(())), "{mode:?}");
        let (setting, done) = polled.recv().unwrap();
        let done = match done {
            Some(done) => done,
            None => setting.await,
        };
        assert_eq!(done, Ok(()), "{mode:?}");
        assert_eq!(plans_asked_for(&server).last().unwrap(), "paid", "{mode:?}");
        assert_eq!(provider.repository().context_header().as_deref(), Some("plan=paid,userkey=lingling"));
    }
}

/// A connection of the application's own that is slow to refresh does not keep a read that is overtaken.
struct SlowToRefresh(crate::transport::TransportTarget);

#[async_trait]
impl Transport for SlowToRefresh {
    async fn start(&self) {
        self.context_changed().await;
    }
    async fn context_changed(&self) {
        let receiver = self.0.repository.receiver();
        let header = receiver.context_header().unwrap_or_default().to_owned();
        receiver.set_features(vec![
            FeatureState::new("id-dish", "dish", 1, FeatureType::String).with_value(header)
        ]);
    }
    async fn refresh_if_stale(&self) {
        std::future::pending().await
    }
    fn close(&self) {}
}

#[tokio::test]
async fn a_read_that_is_overtaken_ends_at_once() {
    let builder = builder().send_context(true).transport(SlowToRefresh).wait_for_ready(LIMIT);
    let provider = builder.build().unwrap();
    provider.clone().initialize(&plan("free")).await;
    let free = reading(&provider, "free");
    tokio::time::sleep(millis(50)).await;
    provider.set_context(&plan("paid")).await.unwrap();
    let (free, took) = free.await.unwrap();
    assert!(took < LIMIT / 2, "{took:?}");
    assert_eq!(free, Ok("plan=free,userkey=lingling".into()), "it was held when the read began");
    assert_eq!(provider.repository().context_header().as_deref(), Some("plan=paid,userkey=lingling"));
}

/// Fails to close, or closes the provider itself, and counts.
struct ClosesBadly {
    fails: bool,
    provider: Arc<std::sync::Mutex<Option<FeatureHubProvider>>>,
    closed: Arc<std::sync::Mutex<Vec<&'static str>>>,
    name: &'static str,
}

impl ClosesBadly {
    fn close_it(&self) {
        self.closed.lock().unwrap().push(self.name);
        if self.fails {
            panic!("the kitchen is closed");
        }
        let provider = self.provider.lock().unwrap().clone();
        provider.unwrap().close();
    }
}

#[async_trait]
impl FeatureStore for ClosesBadly {
    async fn attach(&self, _: StoreTarget) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        Ok(())
    }
    fn close(&self) {
        self.close_it();
    }
}

#[async_trait]
impl Transport for ClosesBadly {
    async fn start(&self) {}
    async fn context_changed(&self) {}
    fn close(&self) {
        self.close_it();
    }
}

/// Everything is closed once, though one fails or closes the provider itself (`closing`).
#[tokio::test]
async fn everything_is_closed_once_though_one_fails() {
    for fails in [true, false] {
        let closed: Arc<std::sync::Mutex<Vec<&'static str>>> = Arc::default();
        let itself = Arc::<std::sync::Mutex<Option<FeatureHubProvider>>>::default();
        let part = |name| ClosesBadly { fails, provider: itself.clone(), closed: closed.clone(), name };
        let transport = part("the connection");
        let builder = builder().transport(move |_| transport).store(part("ling")).store(part("orm"));
        let provider = builder.wait_for_ready(millis(50)).build().unwrap();
        *itself.lock().unwrap() = Some(provider.clone());
        provider.clone().initialize(&EvaluationContext::default()).await;
        let closing = provider.clone();
        let _ = std::thread::spawn(move || closing.close()).join();
        provider.close();
        assert_eq!(*closed.lock().unwrap(), ["the connection", "ling", "orm"], "fails: {fails}");
        itself.lock().unwrap().take();
    }
}

/// An interceptor reads a flag for the user's other plan, on another thread, and waits for it (`no_locks`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_interceptor_may_read_a_flag_for_the_users_other_plan() {
    struct ReadsForGold(Arc<std::sync::Mutex<Option<FeatureHubProvider>>>, tokio::runtime::Handle);
    impl ValueInterceptor for ReadsForGold {
        fn intercept(&self, feature: &FeatureState) -> Option<serde_json::Value> {
            let provider = self.0.lock().unwrap().clone()?;
            if feature.key != "dish" {
                return None;
            }
            let runtime = self.1.clone();
            let read = move || runtime.block_on(provider.resolve_string_value("gold-dish", &plan("gold")));
            let read = std::thread::spawn(read).join().unwrap();
            Some(json!(format!("intercepted: {}", read.ok()?.value)))
        }
    }
    let server = Server::start(|asked| {
        let header = asked.header("x-featurehub").unwrap_or_default();
        Answer::features(json!([string("dish", 1, header), string("gold-dish", 1, header)]))
    })
    .await;
    let itself = Arc::<std::sync::Mutex<Option<FeatureHubProvider>>>::default();
    let builder = edge(&server, SERVER_KEY).mode(ConnectMode::ActivePolling).poll_interval(Duration::ZERO);
    let builder = builder.interceptor(ReadsForGold(itself.clone(), tokio::runtime::Handle::current()));
    let provider = builder.build().unwrap();
    provider.clone().initialize(&plan("free")).await;
    *itself.lock().unwrap() = Some(provider.clone());
    let (read, took) = reading(&provider, "paid").await.unwrap();
    assert_eq!(read, Ok("intercepted: plan=gold,userkey=lingling".into()));
    assert!(took < LIMIT / 2, "{took:?}");
    itself.lock().unwrap().take();
}
