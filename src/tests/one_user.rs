//! A source that is sent the context is for one user (featurehub-protocol.yaml
//! `providers.context_change.single_context.one_user`). These are the only tests that try another.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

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

/// Conformance `another-user-after-restart`: initialising again with no user key, once the user is known.
#[tokio::test]
async fn initialising_again_with_no_user_key_fails_once_the_user_is_known() {
    for mode in [ConnectMode::Streaming, ConnectMode::ActivePolling, ConnectMode::PassivePolling] {
        for fails_at_first in [false, true] {
            let what = format!("{mode:?}, fails at first: {fails_at_first}");
            let working = Arc::new(AtomicBool::new(!fails_at_first));
            let works = working.clone();
            let server = Server::start(move |asked| {
                if works.load(Ordering::SeqCst) {
                    evaluated(asked)
                } else {
                    Answer::status(503)
                }
            })
            .await;
            let policy = ReconnectPolicy { max_delay: millis(20), ..Default::default() };
            let builder = edge(&server, SERVER_KEY).mode(mode).reconnect_policy(policy);
            let interval = millis(if fails_at_first { 50 } else { 60_000 });
            let provider = builder.poll_interval(interval).wait_for_ready(millis(300)).build().unwrap();
            let mut events = provider.events();
            provider.clone().initialize(&nobody()).await;
            let first = events.try_recv();
            assert_eq!(first == Ok(ProviderEvent::Ready), !fails_at_first, "{what}: {first:?}");
            assert_eq!(read(&provider, &user("lingling")).await.is_err(), fails_at_first, "{what}");

            let context = provider.repository().context_header();
            let count = server.count();
            let started = std::time::Instant::now();
            provider.clone().initialize(&nobody()).await;
            assert!(started.elapsed() < millis(200), "{what}: it waited");
            assert_initialisation_refused(&mut events, &what);
            assert_eq!(provider.status(), ProviderStatus::Error, "{what}");
            assert_eq!(provider.repository().context_header(), context, "{what}");
            if !fails_at_first {
                tokio::time::sleep(millis(20)).await;
                assert_eq!(server.count(), count, "{what}: no request");
            }

            working.store(true, Ordering::SeqCst);
            provider.clone().initialize(&user("lingling")).await;
            assert_eq!(events.try_recv(), Ok(ProviderEvent::Ready), "{what}");
            assert_eq!(provider.status(), ProviderStatus::Ready, "{what}");
            assert_eq!(read(&provider, &user("lingling")).await.unwrap(), "userkey=lingling", "{what}");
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
