//! A source that is sent the context is for one user (featurehub-protocol.yaml
//! `providers.context_change.single_context.one_user`). These are the only tests that try another.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use open_feature::provider::{FeatureProvider, ProviderStatus};
use open_feature::{EvaluationContext, EvaluationErrorCode, EvaluationResult};
use serde_json::json;

use super::server::*;
use crate::*;

fn user(name: &str) -> EvaluationContext {
    EvaluationContext::default().with_targeting_key(name)
}

fn nobody() -> EvaluationContext {
    EvaluationContext::default()
}

/// "dish" for whoever asks, by polling or streaming.
fn evaluated(asked: &Asked) -> Answer {
    let features = json!([string("dish", 1, asked.header("x-featurehub").unwrap_or("no context"))]);
    if asked.path == "/features" {
        Answer::features(features)
    } else {
        Answer::events(vec![(millis(0), event("features", None, &features))], true)
    }
}

async fn read(provider: &FeatureHubProvider, context: &EvaluationContext) -> EvaluationResult<String> {
    provider.resolve_string_value("dish", context).await.map(|details| details.value)
}

fn assert_refused<T: std::fmt::Debug>(result: EvaluationResult<T>, what: &str) {
    let error = result.expect_err(what);
    assert_eq!(error.code, EvaluationErrorCode::InvalidContext, "{what}");
    let message = error.message.unwrap();
    assert!(message.contains("create a new"), "{what}: {message}");
    assert!(!message.contains("lingling") && !message.contains("kornnaphat"), "{what}: {message}");
}

#[tokio::test]
async fn another_user_is_refused_and_changes_nothing() {
    let (ling, orm) = (user("lingling"), user("kornnaphat"));
    for (first, others) in
        [(&ling, [&orm, &nobody()]), (&nobody().with_custom_field("country", "thailand"), [&ling, &orm])]
    {
        for mode in [ConnectMode::Streaming, ConnectMode::ActivePolling, ConnectMode::PassivePolling] {
            for initialised_first in [true, false] {
                let server = Server::start(evaluated).await;
                // passive polling would ask again for every read, if one that is refused could make it
                let interval = millis(if mode == ConnectMode::PassivePolling { 1 } else { 60_000 });
                let provider = edge(&server, SERVER_KEY).mode(mode).poll_interval(interval).build().unwrap();
                let context = if initialised_first { first.clone() } else { nobody() };
                provider.clone().initialize(&context).await;
                let what = format!("{mode:?}, {first:?}, initialised first: {initialised_first}");
                let value = read(&provider, first).await.expect(&what);

                tokio::time::sleep(millis(20)).await;
                let count = server.count();
                let context = provider.repository().context_header();
                for other in others {
                    assert_refused(read(&provider, other).await, &what);
                    assert_refused(provider.set_context(other).await, &what);
                }
                tokio::time::sleep(millis(20)).await;
                assert_eq!(server.count(), count, "{what}: no request");
                assert_eq!(provider.repository().context_header(), context, "{what}");
                assert_eq!(provider.repository().readiness(), Readiness::Ready, "{what}");
                assert_eq!(read(&provider, first).await.unwrap(), value, "{what}");
            }
        }
    }
}

/// Conformance `another-user-after-restart`: here a closed provider cannot be started again, by anybody.
#[tokio::test]
async fn a_closed_provider_is_not_free_for_another_user() {
    for mode in [ConnectMode::Streaming, ConnectMode::ActivePolling, ConnectMode::PassivePolling] {
        let server = Server::start(evaluated).await;
        let interval = millis(if mode == ConnectMode::PassivePolling { 1 } else { 60_000 });
        let configured = || edge(&server, SERVER_KEY).mode(mode).poll_interval(interval).build().unwrap();
        let provider = configured();
        provider.clone().initialize(&user("lingling")).await;
        assert_eq!(read(&provider, &user("lingling")).await.unwrap(), "userkey=lingling");
        provider.close();
        tokio::time::sleep(millis(20)).await;
        let (count, held) = (server.count(), provider.repository().context_header());

        for other in [user("kornnaphat"), nobody()] {
            // closed, and then after trying to start it again
            for _ in 0..2 {
                for refused in
                    [read(&provider, &other).await.map(drop), provider.set_context(&other).await.map(drop)]
                {
                    let error = refused.expect_err("another user");
                    assert_eq!(error.code, EvaluationErrorCode::ProviderNotReady, "{mode:?}");
                    let message = error.message.unwrap();
                    assert!(message.contains("create a new one"), "{message}");
                    assert!(!message.contains("lingling") && !message.contains("kornnaphat"), "{message}");
                }
                provider.clone().initialize(&other).await;
            }
        }
        tokio::time::sleep(millis(20)).await;
        assert_eq!(server.count(), count, "{mode:?}: no request");
        assert_eq!(provider.repository().context_header(), held, "{mode:?}");
        let dish = provider.repository().feature("dish").unwrap();
        assert_eq!(dish.value, json!("userkey=lingling"), "{mode:?}");

        let new = configured();
        new.clone().initialize(&user("kornnaphat")).await;
        assert_eq!(read(&new, &user("kornnaphat")).await.unwrap(), "userkey=kornnaphat");
    }
}

#[tokio::test]
async fn the_users_own_attributes_may_change() {
    let server = Server::start(evaluated).await;
    let provider = edge(&server, SERVER_KEY).poll_interval(millis(0)).build().unwrap();
    provider.clone().initialize(&user("lingling")).await;
    for plan in ["free", "paid"] {
        let context = user("lingling").with_custom_field("plan", plan);
        assert_eq!(read(&provider, &context).await.unwrap(), format!("plan={plan},userkey=lingling"));
    }
    // however the user's key is given
    let spelt = nobody().with_custom_field("userKey", "lingling").with_custom_field("plan", "paid");
    assert_eq!(read(&provider, &spelt).await.unwrap(), "plan=paid,userkey=lingling");
    assert_refused(read(&provider, &nobody().with_custom_field("userKey", "kornnaphat")).await, "another");
    assert_eq!(server.count(), 3);
}

/// Until it is known who the user is, the first to ask says.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn of_two_users_at_once_only_one_is_served() {
    for _ in 0..50 {
        let server = Server::start(evaluated).await;
        let provider = edge(&server, SERVER_KEY).poll_interval(millis(0)).build().unwrap();
        provider.clone().initialize(&nobody()).await;
        let asks = ["lingling", "kornnaphat"].map(|name| {
            let provider = provider.clone();
            tokio::spawn(async move { (name, read(&provider, &user(name)).await) })
        });
        let mut served = 0;
        for ask in asks {
            match ask.await.unwrap() {
                (name, Ok(value)) => {
                    assert_eq!(value, format!("userkey={name}"));
                    served += 1;
                }
                (_, refused) => assert_refused(refused, "the second"),
            }
        }
        assert_eq!((served, server.count()), (1, 2));
    }
}

/// The provider's own error, as OpenFeature's initialisation has no result to give one in.
fn assert_initialisation_refused(events: &mut tokio::sync::broadcast::Receiver<ProviderEvent>, what: &str) {
    match events.try_recv() {
        Ok(ProviderEvent::Error { fatal: false, message }) => {
            assert!(message.contains("create a new"), "{what}: {message}");
            assert!(!message.contains("lingling") && !message.contains("kornnaphat"), "{what}: {message}");
        }
        other => panic!("{what}: {other:?}"),
    }
}

#[tokio::test]
async fn initialising_for_another_user_fails_and_keeps_the_first() {
    let server = Server::start(evaluated).await;
    let provider = edge(&server, SERVER_KEY).poll_interval(millis(0)).build().unwrap();
    provider.set_context(&user("lingling")).await.unwrap();
    let mut events = provider.events();
    provider.clone().initialize(&user("kornnaphat")).await;
    assert_initialisation_refused(&mut events, "the first time");
    assert_eq!(provider.status(), ProviderStatus::Error);
    assert_eq!(read(&provider, &user("lingling")).await.unwrap(), "userkey=lingling");
    assert_refused(read(&provider, &user("kornnaphat")).await, "the one it was initialised with");

    // the first time, a context that names nobody is only OpenFeature's global one
    provider.clone().initialize(&nobody()).await;
    assert_eq!(events.try_recv(), Ok(ProviderEvent::Ready));
    assert_eq!(provider.status(), ProviderStatus::Ready);
    provider.clone().initialize(&user("kornnaphat")).await;
    assert_initialisation_refused(&mut events, "again");
    assert!(server.asked().iter().all(|asked| asked.header("x-featurehub") == Some("userkey=lingling")));
    assert_eq!(server.count(), 1);
}

/// Conformance `another-user-after-restart`: initialising again with no user key, when the features never came but a
/// resolution has said who the user is.
#[tokio::test]
async fn one_that_failed_is_not_initialised_with_no_user_key_once_the_user_is_known() {
    for mode in [ConnectMode::Streaming, ConnectMode::ActivePolling, ConnectMode::PassivePolling] {
        let what = format!("{mode:?}");
        let working = Arc::new(AtomicBool::new(false));
        let works = working.clone();
        let server =
            Server::start(
                move |asked| {
                    if works.load(Ordering::SeqCst) {
                        evaluated(asked)
                    } else {
                        Answer::status(503)
                    }
                },
            )
            .await;
        let policy = ReconnectPolicy { max_delay: millis(20), ..Default::default() };
        let builder = edge(&server, SERVER_KEY).mode(mode).reconnect_policy(policy);
        let provider = builder.poll_interval(millis(50)).wait_for_ready(millis(300)).build().unwrap();
        let mut events = provider.events();
        provider.clone().initialize(&nobody()).await;
        assert!(matches!(events.try_recv(), Ok(ProviderEvent::Error { fatal: false, .. })), "{what}");
        assert!(read(&provider, &user("lingling")).await.is_err(), "{what}");

        let context = provider.repository().context_header();
        let started = std::time::Instant::now();
        provider.clone().initialize(&nobody()).await;
        assert!(started.elapsed() < millis(200), "{what}: it waited");
        assert_initialisation_refused(&mut events, &what);
        assert_eq!(provider.status(), ProviderStatus::Error, "{what}");
        assert_eq!(provider.repository().context_header(), context, "{what}");

        working.store(true, Ordering::SeqCst);
        provider.clone().initialize(&user("lingling")).await;
        assert_eq!(events.try_recv(), Ok(ProviderEvent::Ready), "{what}");
        assert_eq!(provider.status(), ProviderStatus::Ready, "{what}");
        assert_eq!(read(&provider, &user("lingling")).await.unwrap(), "userkey=lingling", "{what}");
    }
}

/// Conformance `already-running`: OpenFeature initialises a provider that is given to it again, under another name say.
#[tokio::test]
async fn one_that_is_running_is_initialised_again_with_no_user_key() {
    for mode in [ConnectMode::Streaming, ConnectMode::ActivePolling, ConnectMode::PassivePolling] {
        for interval in [millis(0), millis(60_000)] {
            let what = format!("{mode:?}, {interval:?}");
            let server = Server::start(evaluated).await;
            let provider = edge(&server, SERVER_KEY).mode(mode).poll_interval(interval).build().unwrap();
            let mut events = provider.events();
            provider.clone().initialize(&user("lingling")).await;
            assert_eq!(events.try_recv(), Ok(ProviderEvent::Ready), "{what}");
            let running = async |what: &str| {
                assert_eq!(provider.status(), ProviderStatus::Ready, "{what}");
                assert_eq!(read(&provider, &user("lingling")).await.unwrap(), "userkey=lingling", "{what}");
                assert_refused(read(&provider, &user("kornnaphat")).await, what);
                assert_eq!(server.count(), 1, "{what}");
            };
            provider.clone().initialize(&nobody()).await;
            running(&what).await;
            assert!(events.try_recv().is_err(), "{what}: nothing has happened");

            provider.clone().initialize(&user("kornnaphat")).await;
            assert_initialisation_refused(&mut events, &what);
            assert_eq!(provider.status(), ProviderStatus::Error, "{what}");
            assert_eq!(read(&provider, &user("lingling")).await.unwrap(), "userkey=lingling", "{what}");
            provider.clone().initialize(&nobody()).await;
            assert_eq!(events.try_recv(), Ok(ProviderEvent::Ready), "{what}");
            running(&what).await;
        }
    }
}

/// It is running though a request for the user's changed context has failed: it does not ask again, nor wait.
#[tokio::test]
async fn one_that_awaits_a_changed_context_is_still_running() {
    let server =
        Server::start(|asked| if asked.number == 1 { evaluated(asked) } else { Answer::status(503) }).await;
    let provider = edge(&server, SERVER_KEY).poll_interval(millis(0)).build().unwrap();
    let mut events = provider.events();
    provider.clone().initialize(&user("lingling")).await;
    assert!(read(&provider, &user("lingling").with_custom_field("plan", "paid")).await.is_err());
    provider.clone().initialize(&nobody()).await;
    assert_eq!((events.try_recv(), server.count()), (Ok(ProviderEvent::Ready), 2));
    assert!(events.try_recv().is_err());
}

/// A poll that is not needed would only be seen once the interval has passed.
#[tokio::test]
async fn one_that_is_running_asks_for_nothing_until_a_flag_is_read() {
    let paid = user("lingling").with_custom_field("plan", "paid");
    for stale in [false, true] {
        let server =
            Server::start(move |asked| evaluated(asked).with_status(if stale { 236 } else { 200 })).await;
        let builder = edge(&server, SERVER_KEY).mode(ConnectMode::PassivePolling).poll_interval(millis(50));
        let provider = builder.build().unwrap();
        provider.clone().initialize(&user("lingling")).await;
        let mut events = provider.events();
        tokio::time::sleep(millis(80)).await;
        let status = provider.status();
        assert_eq!(status, if stale { ProviderStatus::STALE } else { ProviderStatus::Ready });
        let nobodys = nobody().with_custom_field("plan", "paid");
        for context in [nobody(), nobodys, user("lingling"), paid.clone()] {
            provider.clone().initialize(&context).await;
            assert_eq!(provider.status(), status, "{context:?}");
            let sent = provider.repository().context_header();
            assert_eq!(sent.as_deref(), Some("userkey=lingling"), "{context:?}");
            assert!(events.try_recv().is_err(), "{context:?}");
        }
        provider.clone().initialize(&user("kornnaphat")).await;
        assert_initialisation_refused(&mut events, "another");
        tokio::time::sleep(millis(20)).await;
        assert_eq!(server.count(), 1, "stale: {stale}");
        if stale {
            assert_eq!(read(&provider, &user("lingling")).await.unwrap(), "userkey=lingling");
        } else {
            assert_eq!(read(&provider, &paid).await.unwrap(), "plan=paid,userkey=lingling");
            tokio::time::sleep(millis(20)).await; // a second request would be made in the background
            let asked = server.asked();
            assert_eq!(asked.len(), 2, "one for the changed plan, though the interval has passed too");
            assert_eq!(asked[1].header("x-featurehub"), Some("plan=paid,userkey=lingling"));
        }
    }
}

/// There are no features yet, as the first request failed: a flag read with a changed plan asks for the new one at once,
/// and waits for it (`asynchronous_resolution`).
#[tokio::test]
async fn a_plan_changed_before_there_are_features_is_asked_for_and_waited_for() {
    let mut runs = Vec::new();
    for mode in [ConnectMode::Streaming, ConnectMode::ActivePolling, ConnectMode::PassivePolling] {
        for interval in [millis(0), millis(60_000)] {
            for paid_status in [200, 503, 403] {
                runs.push(plan_changed_before_there_are_features(mode, interval, paid_status));
            }
        }
    }
    futures_util::future::join_all(runs).await; // at once, as each waits for its limit
}

async fn plan_changed_before_there_are_features(mode: ConnectMode, interval: Duration, paid_status: u16) {
    let what = format!("{mode:?}, {interval:?}, {paid_status}");
    let paid = user("lingling").with_custom_field("plan", "paid");
    let server = Server::start(move |asked| match asked.header("x-featurehub") {
        Some(header) if !header.contains("paid") => Answer::status(503),
        _ if paid_status != 200 => Answer::status(paid_status).after(millis(50)),
        _ => evaluated(asked).after(millis(50)),
    })
    .await;
    let limit = millis(1500); // a stream tries again only after 30 seconds
    let builder = edge(&server, SERVER_KEY).mode(mode).poll_interval(interval).wait_for_ready(limit);
    let provider = builder.build().unwrap();
    provider.clone().initialize(&user("lingling")).await;
    assert_eq!(server.count(), 1, "{what}");
    // the same plan is not asked for again, nor waited for
    let started = Instant::now();
    assert!(read(&provider, &user("lingling")).await.is_err(), "{what}");
    assert!(started.elapsed() < limit, "{what}");

    let (first, second) = tokio::join!(read(&provider, &paid), read(&provider, &paid));
    let asked = server.asked();
    assert_eq!(asked.len(), 2, "one for the changed plan: {what}");
    assert_eq!(asked[1].header("x-featurehub"), Some("plan=paid,userkey=lingling"), "{what}");
    for found in [first, second] {
        match paid_status {
            200 => assert_eq!(found.unwrap(), "plan=paid,userkey=lingling", "{what}"),
            403 => {
                let fatal = EvaluationErrorCode::General(PROVIDER_FATAL.into());
                assert_eq!(found.unwrap_err().code, fatal, "{what}");
            }
            _ => assert_eq!(found.unwrap_err().code, EvaluationErrorCode::ProviderNotReady, "{what}"),
        }
    }
}

/// The first request failed, so there are no features yet, and another is due: it is for the changed plan, and the only one.
#[tokio::test]
async fn a_plan_changed_after_a_failure_is_asked_for_once() {
    let server =
        Server::start(|asked| if asked.number == 1 { Answer::status(503) } else { evaluated(asked) }).await;
    let builder = edge(&server, SERVER_KEY).mode(ConnectMode::PassivePolling).poll_interval(millis(300));
    let provider = builder.wait_for_ready(millis(100)).build().unwrap();
    provider.clone().initialize(&user("lingling")).await;
    let paid = user("lingling").with_custom_field("plan", "paid");
    tokio::time::sleep(millis(350)).await;
    assert_eq!(server.count(), 1);
    assert_eq!(read(&provider, &paid).await.unwrap(), "plan=paid,userkey=lingling");
    tokio::time::sleep(millis(20)).await;
    let asked = server.asked();
    assert_eq!(asked.len(), 2);
    assert_eq!(asked[1].header("x-featurehub"), Some("plan=paid,userkey=lingling"));
}

/// One whose features arrived only after its initialisation had timed out is running too.
#[tokio::test]
async fn one_whose_features_came_late_is_running() {
    for key in [SERVER_KEY, CLIENT_KEY] {
        for mode in [ConnectMode::Streaming, ConnectMode::ActivePolling, ConnectMode::PassivePolling] {
            let what = format!("{key}, {mode:?}");
            let server = Server::start(|asked| evaluated(asked).after(millis(150))).await;
            let builder = edge(&server, key).mode(mode).poll_interval(millis(60_000));
            let provider = builder.wait_for_ready(millis(30)).build().unwrap();
            let mut events = provider.events();
            provider.clone().initialize(&user("lingling")).await;
            assert!(matches!(events.try_recv(), Ok(ProviderEvent::Error { fatal: false, .. })), "{what}");
            eventually(&what, || provider.status() == ProviderStatus::Ready).await;
            assert_eq!(events.try_recv(), Ok(ProviderEvent::Ready), "{what}");
            for context in [nobody(), user("lingling"), user("lingling").with_custom_field("plan", "paid")] {
                provider.clone().initialize(&context).await;
                assert_eq!(provider.status(), ProviderStatus::Ready, "{what}, {context:?}");
                assert!(events.try_recv().is_err(), "{what}, {context:?}");
            }
            if key == SERVER_KEY {
                provider.clone().initialize(&user("kornnaphat")).await;
                assert_initialisation_refused(&mut events, &what);
            }
            assert!(read(&provider, &user("lingling")).await.is_ok(), "{what}");
            tokio::time::sleep(millis(20)).await;
            assert_eq!(server.count(), 1, "{what}");
        }
    }
}

/// With a client-evaluated key no context makes a request, and the connection is kept.
#[tokio::test]
async fn one_that_is_running_with_a_client_evaluated_key_asks_for_nothing() {
    let paid = user("lingling").with_custom_field("plan", "paid");
    for mode in [ConnectMode::Streaming, ConnectMode::ActivePolling, ConnectMode::PassivePolling] {
        for interval in [millis(0), millis(60_000), millis(50)] {
            if mode == ConnectMode::ActivePolling && interval == millis(50) {
                continue; // it asks by itself
            }
            let what = format!("{mode:?}, {interval:?}");
            let server = Server::start(evaluated).await;
            let provider = edge(&server, CLIENT_KEY).mode(mode).poll_interval(interval).build().unwrap();
            provider.clone().initialize(&user("lingling")).await;
            let mut events = provider.events();
            tokio::time::sleep(millis(80)).await;
            for closed in [false, true] {
                if closed {
                    provider.transport().unwrap().close(); // the connection alone
                }
                for context in [nobody(), user("lingling"), user("kornnaphat"), paid.clone()] {
                    provider.clone().initialize(&context).await;
                    assert!(
                        !matches!(events.try_recv(), Ok(ProviderEvent::Error { .. })),
                        "{what}, {context:?}"
                    );
                }
                tokio::time::sleep(millis(20)).await;
                assert_eq!(server.count(), 1, "{what}, closed: {closed}");
            }
            assert_eq!(read(&provider, &paid).await.unwrap(), "no context", "{what}");
        }
    }
}

/// An anonymous user has no key to give: attributes given without one are their new ones, and none at all say nothing.
#[tokio::test]
async fn an_anonymous_users_new_attributes_are_used() {
    let plan = |plan: &str| nobody().with_custom_field("plan", plan);
    for mode in [ConnectMode::ActivePolling, ConnectMode::PassivePolling] {
        for (given, expected) in [(plan("paid"), "plan=paid"), (nobody(), "plan=free")] {
            for set in [true, false] {
                let what = format!("{mode:?}, {expected}, set: {set}");
                let server = Server::start(evaluated).await;
                let builder = edge(&server, SERVER_KEY).mode(mode).poll_interval(millis(60_000));
                let provider = builder.build().unwrap();
                if set {
                    provider.set_context(&plan("free")).await.unwrap();
                } else {
                    assert!(read(&provider, &plan("free")).await.is_err(), "{what}");
                }
                provider.clone().initialize(&given).await;
                assert_eq!(provider.status(), ProviderStatus::Ready, "{what}");
                assert_eq!(provider.repository().feature("dish").unwrap().value, expected, "{what}");
                let asked = server.asked();
                assert_eq!(asked.len(), if set && expected == "plan=paid" { 2 } else { 1 }, "{what}");
                assert_eq!(asked.last().unwrap().header("x-featurehub"), Some(expected), "{what}");
                assert_refused(read(&provider, &user("lingling")).await, &what);
            }
        }
    }
}

/// Conformance `user-known-before-initialisation`: here the application makes the user known with `set_context`, or by
/// resolving a flag.
#[tokio::test]
async fn a_user_known_before_initialisation_is_the_providers() {
    let plan = |plan: &str| user("lingling").with_custom_field("plan", plan);
    for mode in [ConnectMode::ActivePolling, ConnectMode::PassivePolling] {
        for interval in [millis(0), millis(60_000)] {
            for set in [true, false] {
                let what = format!("{mode:?}, {interval:?}, set: {set}");
                let server = Server::start(evaluated).await;
                let provider = edge(&server, SERVER_KEY).mode(mode).poll_interval(interval).build().unwrap();
                if set {
                    provider.set_context(&plan("free")).await.unwrap();
                } else {
                    let early = read(&provider, &plan("free")).await.unwrap_err();
                    assert_eq!(early.code, EvaluationErrorCode::ProviderNotReady, "{what}");
                }
                // attributes with no user key are not this user's
                let given =
                    if interval.is_zero() { nobody().with_custom_field("plan", "paid") } else { nobody() };
                provider.clone().initialize(&given).await;
                assert_eq!(provider.status(), ProviderStatus::Ready, "{what}");
                assert_eq!(read(&provider, &plan("free")).await.unwrap(), "plan=free,userkey=lingling");
                assert_refused(read(&provider, &user("kornnaphat")).await, &what);
                assert_refused(read(&provider, &nobody()).await, &what);
                let asked = server.asked();
                let headers: Vec<_> = asked.iter().map(|asked| asked.header("x-featurehub")).collect();
                assert_eq!(headers, [Some("plan=free,userkey=lingling")], "{what}");
            }
        }
    }
}

#[tokio::test]
async fn features_for_the_context_known_before_are_not_the_initial_contexts() {
    let plan = |plan: &str| user("lingling").with_custom_field("plan", plan);
    for mode in [ConnectMode::Streaming, ConnectMode::ActivePolling, ConnectMode::PassivePolling] {
        for status in [200, 503, 236] {
            let what = format!("{mode:?}, {status}");
            // 236: the environment became stale with the features for free, so there are none for paid
            let server = Server::start(move |asked| match asked.header("x-featurehub") {
                Some(header) if header.contains("paid") && status == 503 => Answer::status(503),
                _ if status == 236 && asked.path == "/features" => evaluated(asked).with_status(236),
                _ => evaluated(asked),
            })
            .await;
            if mode == ConnectMode::Streaming && status == 236 {
                continue;
            }
            let builder = edge(&server, SERVER_KEY).mode(mode).poll_interval(millis(60_000));
            let provider = builder.wait_for_ready(millis(300)).build().unwrap();
            let mut events = provider.events();
            if mode == ConnectMode::Streaming {
                // a stream makes no request before it is started, so these are from elsewhere
                assert!(provider.set_context(&plan("free")).await.is_err());
                let dish = FeatureState::new("1", "dish", 1, FeatureType::String).with_value("for free");
                provider.repository().receiver().set_features(vec![dish]);
            } else {
                provider.set_context(&plan("free")).await.unwrap();
            }
            provider.clone().initialize(&plan("paid")).await;
            let event = events.try_recv();
            let value = read(&provider, &plan("paid")).await;
            if status == 200 {
                assert_eq!(event, Ok(ProviderEvent::Ready), "{what}");
                assert_eq!(provider.status(), ProviderStatus::Ready, "{what}");
                assert_eq!(value.unwrap(), "plan=paid,userkey=lingling", "{what}");
            } else {
                assert!(matches!(event, Ok(ProviderEvent::Error { .. })), "{what}: {event:?}");
                assert!(events.try_recv().is_err(), "{what}: it is not ready");
                assert_eq!(provider.status(), ProviderStatus::Error, "{what}");
                assert_eq!(value.unwrap_err().code, EvaluationErrorCode::ProviderNotReady, "{what}");
            }
        }
    }
}

/// While nobody is known, it is as the first time.
#[tokio::test]
async fn initialising_again_before_the_user_is_known_succeeds() {
    for mode in [ConnectMode::Streaming, ConnectMode::ActivePolling, ConnectMode::PassivePolling] {
        for key in [SERVER_KEY, CLIENT_KEY] {
            let server = Server::start(evaluated).await;
            let provider = edge(&server, key).mode(mode).poll_interval(millis(60_000)).build().unwrap();
            for _ in 0..2 {
                provider.clone().initialize(&nobody()).await;
                assert_eq!(provider.status(), ProviderStatus::Ready, "{mode:?}, {key}");
            }
            assert_eq!(server.count(), 1, "{mode:?}, {key}");
            // the next to be given is the user
            provider.clone().initialize(&user("lingling")).await;
            let expected = if key == SERVER_KEY { "userkey=lingling" } else { "no context" };
            assert_eq!(provider.repository().feature("dish").unwrap().value, expected, "{mode:?}");
            assert_eq!(read(&provider, &user("lingling")).await.unwrap(), expected);
            assert_eq!(server.count(), if key == SERVER_KEY { 2 } else { 1 }, "{mode:?}, {key}");
            if key == SERVER_KEY {
                assert_refused(read(&provider, &user("kornnaphat")).await, "another");
            }
        }
    }
}

#[tokio::test]
async fn your_own_server_and_custom_transports_have_one_user_only_if_sent_the_context() {
    let strategies = json!([{"id": "lingling", "value": "for lingling", "attributes": [
        {"conditional": "EQUALS", "fieldName": "userkey", "type": "STRING", "values": ["lingling"]}]}]);
    for send_context in [true, false] {
        let strategies = strategies.clone();
        let server = Server::start(move |_| {
            let mut dish = string("dish", 1, "for all");
            if !send_context {
                dish["strategies"] = strategies.clone();
            }
            Answer::text(json!({"features": [dish]}).to_string())
        })
        .await;
        let builder = builder().features_url(&server.url).send_context(send_context);
        let provider = builder.poll_interval(millis(0)).build().unwrap();
        provider.clone().initialize(&user("lingling")).await;
        let other = read(&provider, &user("kornnaphat")).await;
        if send_context {
            assert_refused(other, "sent the context");
        } else {
            assert_eq!(other.unwrap(), "for all");
            assert_eq!(read(&provider, &user("lingling")).await.unwrap(), "for lingling");
            assert_eq!(read(&provider, &nobody()).await.unwrap(), "for all");
        }
    }
}

#[tokio::test]
async fn a_client_evaluated_key_is_for_any_number_of_users() {
    let server = Server::start(evaluated).await;
    let provider = edge(&server, CLIENT_KEY).poll_interval(millis(0)).build().unwrap();
    provider.clone().initialize(&user("lingling")).await;
    for context in [user("lingling"), user("kornnaphat"), nobody()] {
        assert_eq!(read(&provider, &context).await.unwrap(), "no context");
        provider.set_context(&context).await.unwrap();
    }
    assert_eq!(server.count(), 1);
}

#[tokio::test]
async fn keys_are_compared_exactly_and_an_empty_one_is_none() {
    let server = Server::start(evaluated).await;
    let provider_for = async |first: EvaluationContext| {
        let provider = edge(&server, SERVER_KEY).poll_interval(millis(0)).build().unwrap();
        provider.clone().initialize(&nobody()).await;
        read(&provider, &first).await.unwrap();
        provider
    };
    let provider = provider_for(user("lingling")).await;
    for other in ["LingLing", "lingling ", ""] {
        assert_refused(read(&provider, &user(other)).await, other);
    }
    // they look the same: an é, and an e with an accent after it
    for (first, other) in [("lingl\u{e9}", "lingle\u{301}"), ("lingle\u{301}", "lingl\u{e9}")] {
        let provider = provider_for(user(first)).await;
        let asked = server.count();
        let refused = read(&provider, &user(other)).await;
        let message = format!("{refused:?}");
        assert!(!message.contains(first) && !message.contains(other), "{message}");
        assert_refused(refused, "one that looks the same");
        assert_eq!(server.count(), asked);
        read(&provider, &user(first)).await.unwrap();
    }
    for (first, same) in [(nobody(), user("")), (user(""), nobody())] {
        let provider = provider_for(first).await;
        read(&provider, &same).await.unwrap();
        assert_refused(read(&provider, &user("lingling")).await, "signing in");
    }
}

/// Used directly, a context with no attributes at all is an anonymous user's (`one_user_enforced.no_attributes`).
#[tokio::test]
async fn a_context_with_no_attributes_makes_the_user_anonymous() {
    let server = Server::start(evaluated).await;
    let provider = edge(&server, SERVER_KEY).poll_interval(millis(0)).build().unwrap();
    provider.set_context(&nobody()).await.unwrap();
    assert_refused(provider.set_context(&user("lingling")).await, "signing in");
    provider.clone().initialize(&user("lingling")).await;
    assert_refused(read(&provider, &user("lingling")).await, "signing in, initialised with a key");
    assert_eq!(read(&provider, &nobody()).await.unwrap(), "no context");
    assert_eq!(server.count(), 1);
}

#[tokio::test]
async fn a_resolution_that_is_not_ready_says_who_the_user_is() {
    // before there are any features, and while a new context's are awaited
    for features_at_first in [false, true] {
        let server = Server::start(move |asked| match asked.number {
            1 if features_at_first => evaluated(asked),
            _ => evaluated(asked).after(millis(400)),
        })
        .await;
        let builder = edge(&server, SERVER_KEY).poll_interval(millis(0)).wait_for_ready(millis(100));
        let provider = builder.build().unwrap();
        provider.clone().initialize(&nobody()).await;
        let late = read(&provider, &user("lingling")).await.unwrap_err();
        assert_eq!(late.code, EvaluationErrorCode::ProviderNotReady);
        assert_refused(read(&provider, &user("kornnaphat")).await, "another");
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while read(&provider, &user("lingling")).await.is_err() {
            assert!(std::time::Instant::now() < deadline, "never served: {features_at_first}");
            tokio::time::sleep(millis(5)).await;
        }
        assert!(server
            .asked()
            .iter()
            .all(|asked| { asked.header("x-featurehub").is_none_or(|header| header == "userkey=lingling") }));
    }
}

/// Conformance `passive-read-as-a-request-ends`: a flag read as the answer is applied does not ask again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn flags_read_while_a_passive_request_ends_do_not_ask_again() {
    for interval in [millis(0), millis(60_000)] {
        for _ in 0..10 {
            let server = Server::start(|asked| evaluated(asked).after(millis(10))).await;
            let builder = edge(&server, SERVER_KEY).mode(ConnectMode::PassivePolling).poll_interval(interval);
            let provider = builder.build().unwrap();
            for (plan, requests) in [("free", 1), ("paid", 2)] {
                let context = user("lingling").with_custom_field("plan", plan);
                let expected = format!("plan={plan},userkey=lingling");
                let readers: Vec<_> = (0..3)
                    .map(|_| {
                        let (provider, context, expected) =
                            (provider.clone(), context.clone(), expected.clone());
                        tokio::spawn(async move {
                            let started = Instant::now();
                            let mut last = None;
                            // for longer if the computer is busy
                            while started.elapsed() < millis(40)
                                || (last.is_none() && started.elapsed() < Duration::from_secs(5))
                            {
                                last = read(&provider, &context).await.ok();
                                tokio::task::yield_now().await;
                            }
                            assert_eq!(last, Some(expected));
                        })
                    })
                    .collect();
                provider.clone().initialize(&context).await;
                for reader in readers {
                    reader.await.unwrap();
                }
                let sent: Vec<_> = server
                    .asked()
                    .iter()
                    .map(|asked| asked.header("x-featurehub").map(String::from))
                    .collect();
                assert_eq!(sent.len(), requests, "{interval:?}: {sent:?}");
            }
        }
    }
}
