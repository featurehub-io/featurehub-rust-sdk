//! The provider: through OpenFeature's client, one context at a time, stores, custom transports and tracking.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use open_feature::provider::{FeatureProvider, ProviderStatus};
use open_feature::{
    EvaluationContext, EvaluationErrorCode, EvaluationReason, OpenFeature, StructValue, Value as OfValue,
};
use serde_json::{json, Value};

use super::server::*;
use crate::provider::{FeatureHubProvider, ProviderEvent};
use crate::store::{FeatureStore, StoreTarget};
use crate::transport::{Transport, TransportTarget};
use crate::*;

fn user(name: &str) -> EvaluationContext {
    EvaluationContext::default().with_targeting_key(name)
}

/// The one user that a server-evaluated key is for, in this city.
fn in_city(city: &str) -> EvaluationContext {
    EvaluationContext::default().with_custom_field("city", city)
}

fn error_code<T: std::fmt::Debug>(result: open_feature::EvaluationResult<T>) -> EvaluationErrorCode {
    result.unwrap_err().code
}

async fn initialised(builder: FeatureHubProviderBuilder) -> FeatureHubProvider {
    let mut provider = builder.build().unwrap();
    provider.initialize(&EvaluationContext::default()).await;
    provider
}

async fn read(provider: &FeatureHubProvider, city: &str) -> Result<String, EvaluationErrorCode> {
    read_as(provider, &in_city(city)).await
}

async fn read_as(
    provider: &FeatureHubProvider,
    context: &EvaluationContext,
) -> Result<String, EvaluationErrorCode> {
    let details = provider.resolve_string_value("dish", context).await;
    details.map(|details| details.value).map_err(|error| error.code)
}

fn once(server: &Server, key: &str) -> FeatureHubProviderBuilder {
    edge(server, key).poll_interval(Duration::ZERO)
}

/// Edge evaluating "dish" for whoever asks.
fn evaluated(asked: &Asked) -> Answer {
    let who = asked.header("x-featurehub").unwrap_or("city=nowhere").replace("city=", "");
    Answer::features(json!([string("dish", 1, &format!("for {who}"))]))
}

#[tokio::test]
async fn resolves_through_openfeatures_client() {
    let features = json!([
        {"id": "1", "key": "keep-silent", "version": 3, "type": "BOOLEAN", "value": false, "l": true, "strategies": [
            {"id": "sirilak", "value": true, "attributes": [
                {"conditional": "EQUALS", "fieldName": "city", "values": ["ขอนแก่น"], "type": "STRING"}]}]},
        {"id": "2", "key": "price", "version": 1, "type": "NUMBER", "value": 42},
        {"id": "3", "key": "shop", "version": 1, "type": "JSON", "value": "{\"name\":\"omu&co\"}"},
        {"id": "4", "key": "unset", "version": 1, "type": "STRING"},
    ]);
    let server = Server::start(move |_| Answer::features(features.clone())).await;
    let provider = once(&server, CLIENT_KEY).build().unwrap();
    let mut api = OpenFeature::default();
    api.set_provider(provider.clone()).await;
    let client = api.create_client();

    let ling = user("หลิงหลิง").with_custom_field("city", "ขอนแก่น");
    let details = client.get_bool_details("keep-silent", Some(&ling), None).await.unwrap();
    assert!(details.value);
    assert_eq!(details.reason, Some(EvaluationReason::TargetingMatch));
    assert_eq!(details.variant.as_deref(), Some("sirilak"));
    assert!(!client.get_bool_value("keep-silent", Some(&user("鄺玲玲")), None).await.unwrap());
    assert_eq!(client.get_int_value("price", None, None).await, Ok(42));
    assert_eq!(client.get_float_value("price", None, None).await, Ok(42.0));
    assert_eq!(
        client.get_string_value("unset", None, None).await.unwrap_or("always wonder".into()),
        "always wonder"
    );
    let disabled = EvaluationErrorCode::General(DISABLED.into());
    assert_eq!(error_code(client.get_string_value("unset", None, None).await), disabled);
    assert_eq!(
        error_code(client.get_bool_value("fiona", None, None).await),
        EvaluationErrorCode::FlagNotFound
    );
    let nested = EvaluationContext::default()
        .with_custom_field("shop", open_feature::EvaluationContextFieldValue::Struct(Arc::new(4)));
    assert_eq!(
        error_code(client.get_int_value("price", Some(&nested), None).await),
        EvaluationErrorCode::InvalidContext
    );
    assert_eq!(FeatureProvider::status(&provider), ProviderStatus::Ready);

    provider.close();
    assert_eq!(
        error_code(client.get_int_value("price", None, None).await),
        EvaluationErrorCode::ProviderNotReady
    );
}

#[tokio::test]
async fn initialisation_ends_in_time_whatever_the_server_does() {
    let server = Server::start(|_| Answer::never()).await;
    let provider = once(&server, CLIENT_KEY).wait_for_ready(millis(150)).build().unwrap();
    let mut events = provider.events();
    let started = Instant::now();
    provider.clone().initialize(&EvaluationContext::default()).await;
    assert!(started.elapsed() < Duration::from_secs(2));
    assert!(matches!(events.recv().await, Ok(ProviderEvent::Error { fatal: false, .. })));
    assert_eq!(read(&provider, "ling").await, Err(EvaluationErrorCode::ProviderNotReady));
    assert_eq!(FeatureProvider::status(&provider), ProviderStatus::Error);

    let server = Server::start(|_| Answer::status(401)).await;
    let provider = initialised(once(&server, CLIENT_KEY)).await;
    assert_eq!(read(&provider, "ling").await, Err(EvaluationErrorCode::General(PROVIDER_FATAL.into())));
}

#[tokio::test]
async fn a_passive_refresh_is_waited_for_only_so_long() {
    let server =
        Server::start(|asked| if asked.number == 1 { evaluated(asked) } else { Answer::never() }).await;
    let builder = edge(&server, CLIENT_KEY).mode(ConnectMode::PassivePolling).poll_interval(millis(20));
    let provider = initialised(builder.wait_for_ready(millis(200))).await;
    tokio::time::sleep(millis(40)).await;
    let started = Instant::now();
    assert_eq!(read(&provider, "ling").await, Ok("for nowhere".into()));
    assert!(started.elapsed() < Duration::from_secs(2));
}

#[tokio::test]
async fn a_late_start_still_becomes_ready() {
    let server = Server::start(|asked| evaluated(asked).after(millis(200))).await;
    let provider = once(&server, CLIENT_KEY).wait_for_ready(millis(50)).build().unwrap();
    let mut events = provider.events();
    provider.clone().initialize(&EvaluationContext::default()).await;
    assert!(matches!(events.recv().await, Ok(ProviderEvent::Error { fatal: false, .. })));
    assert_eq!(events.recv().await, Ok(ProviderEvent::Ready));
    assert_eq!(FeatureProvider::status(&provider), ProviderStatus::Ready);
}

#[tokio::test]
async fn an_unknown_type_or_conditional_keeps_the_feature_and_its_other_strategies() {
    let odd = |id: &str, attribute: Value| json!({"id": id, "value": id, "attributes": [attribute]});
    let features = json!([{"id": "1", "key": "dish", "version": 1, "type": "STRING", "value": "plain", "strategies": [
        odd("type", json!({"fieldName": "country", "type": "COLOUR", "conditional": "NOT_EQUALS", "values": ["tofu"]})),
        odd("conditional", json!({"fieldName": "country", "type": "STRING", "conditional": "SOUNDS_LIKE", "values": ["thailand"]})),
        odd("no type", json!({"fieldName": "country", "conditional": "EQUALS", "values": ["thailand"]})),
        odd("not text", json!({"fieldName": "country", "type": 5, "conditional": ["EQUALS"], "values": ["thailand"]})),
        odd("isaan", json!({"fieldName": "country", "type": "STRING", "conditional": "EQUALS", "values": ["thailand"]})),
    ]}]);
    let server = Server::start(move |_| Answer::features(features.clone())).await;
    let provider = initialised(once(&server, CLIENT_KEY)).await;
    let ling = user("ling").with_custom_field("country", "thailand");
    assert_eq!(read_as(&provider, &ling).await, Ok("isaan".into()));
    assert_eq!(read(&provider, "orm").await, Ok("plain".into()));
}

// --- one context at a time ---

#[tokio::test]
async fn each_context_gets_its_own_values() {
    let server = Server::start(|asked| {
        if asked.path.starts_with("/features/") {
            let who = asked.header("x-featurehub").unwrap_or("city=nowhere").replace("city=", "");
            let features = json!([string("dish", 1, &format!("for {who}"))]);
            Answer::events(vec![(millis(20), event("features", Some("7"), &features))], true)
        } else {
            evaluated(asked).after(millis(20)).header("etag", "\"same\"")
        }
    })
    .await;
    for builder in [
        edge(&server, SERVER_KEY),
        once(&server, SERVER_KEY),
        edge(&server, SERVER_KEY).poll_interval(millis(30)),
        edge(&server, SERVER_KEY).mode(ConnectMode::PassivePolling).poll_interval(millis(30)),
    ] {
        let provider = initialised(builder).await;
        let reads = (0..12).map(|n| {
            let provider = provider.clone();
            tokio::spawn(async move {
                let who = ["bangkok", "isaan", "ubon"][n % 3];
                assert_eq!(read(&provider, who).await, Ok(format!("for {who}")));
            })
        });
        for read in reads.collect::<Vec<_>>() {
            read.await.unwrap();
        }
        assert_eq!(provider.repository().readiness(), Readiness::Ready);
        provider.close();
    }
    for asked in server.asked() {
        let sha = asked.header("x-featurehub").map_or("0".to_owned(), crate::js::sha256_hex);
        assert!(asked.query.ends_with(&format!("contextSha={sha}&sdk_version=2")), "{asked:?}");
    }
}

#[tokio::test]
async fn a_new_context_sends_nothing_that_belongs_to_the_last() {
    let server = Server::start(|asked| match asked.number {
        3 => Answer::status(500),
        _ => evaluated(asked).header("etag", "\"e\""),
    })
    .await;
    let provider = initialised(once(&server, SERVER_KEY).wait_for_ready(millis(300))).await;
    assert_eq!(read(&provider, "bangkok").await, Ok("for bangkok".into()));
    assert_eq!(read(&provider, "isaan").await, Err(EvaluationErrorCode::ProviderNotReady));
    assert_eq!(read(&provider, "bangkok").await, Ok("for bangkok".into()));
    assert!(server.asked().iter().all(|asked| asked.header("if-none-match").is_none()));
    assert_eq!(server.count(), 4);

    let server = Server::start(|asked| {
        let features = json!([string("dish", 1, asked.header("x-featurehub").unwrap_or("none"))]);
        Answer::events(vec![(Duration::ZERO, event("features", Some("7"), &features))], true)
    })
    .await;
    let provider = initialised(edge(&server, SERVER_KEY)).await;
    assert_eq!(read(&provider, "bangkok").await, Ok("city=bangkok".into()));
    assert!(server.asked().iter().all(|asked| asked.header("last-event-id").is_none()));
}

#[tokio::test]
async fn a_context_whose_features_are_late_is_waited_for_again_and_asked_for_once() {
    let server = Server::start(|asked| match asked.number {
        2 => evaluated(asked).after(millis(500)),
        _ => evaluated(asked),
    })
    .await;
    let provider = initialised(once(&server, SERVER_KEY).wait_for_ready(millis(300))).await;
    let mut events = provider.events();
    assert_eq!(read(&provider, "isaan").await, Err(EvaluationErrorCode::ProviderNotReady));
    assert_eq!(provider.repository().readiness(), Readiness::Stale);
    assert_eq!(read(&provider, "isaan").await, Ok("for isaan".into()));
    assert_eq!(server.count(), 2);
    assert!(events.try_recv().is_err(), "a change of context is not a provider event");
}

#[tokio::test]
async fn a_context_is_only_asked_for_again_by_the_application() {
    let server =
        Server::start(|asked| if asked.number == 2 { Answer::status(500) } else { evaluated(asked) }).await;
    let provider = initialised(once(&server, SERVER_KEY).wait_for_ready(millis(150))).await;
    for _ in 0..2 {
        assert_eq!(read(&provider, "isaan").await, Err(EvaluationErrorCode::ProviderNotReady));
    }
    assert_eq!(server.count(), 2);
    provider.set_context(&in_city("isaan")).await.unwrap();
    provider.set_context(&in_city("isaan")).await.unwrap();
    assert_eq!(read(&provider, "isaan").await, Ok("for isaan".into()));
    assert_eq!(server.count(), 3);
}

#[tokio::test]
async fn asking_for_a_context_twice_waits_for_the_one_request() {
    let server =
        Server::start(|asked| evaluated(asked).after(millis(if asked.number == 2 { 150 } else { 0 }))).await;
    let provider = initialised(once(&server, SERVER_KEY)).await;
    let ask = || async {
        provider.set_context(&in_city("isaan")).await.unwrap();
        provider.repository().feature("dish").unwrap().value.clone()
    };
    let second = async {
        tokio::time::sleep(millis(50)).await;
        ask().await
    };
    assert_eq!(tokio::join!(ask(), second), (json!("for isaan"), json!("for isaan")));
    assert_eq!(server.count(), 2);
}

#[tokio::test]
async fn passive_reads_ask_again_after_a_context_changes_request_failed() {
    let server = Server::start(|asked| match asked.number {
        2 => Answer::status(503),
        _ => evaluated(asked),
    })
    .await;
    let builder = edge(&server, SERVER_KEY).mode(ConnectMode::PassivePolling).poll_interval(millis(300));
    let provider = initialised(builder.wait_for_ready(millis(100))).await;
    assert_eq!(read(&provider, "isaan").await, Err(EvaluationErrorCode::ProviderNotReady));
    assert_eq!(read(&provider, "isaan").await, Err(EvaluationErrorCode::ProviderNotReady));
    assert_eq!(server.count(), 2, "once an interval");
    tokio::time::sleep(millis(350)).await;
    // a flag that is not there asks too
    let _ = provider.resolve_string_value("no such dish", &in_city("isaan")).await;
    assert_eq!(server.count(), 3);
    assert_eq!(read(&provider, "isaan").await, Ok("for isaan".into()));
    assert_eq!(server.count(), 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn starting_many_times_at_once_opens_one_connection() {
    for mode in [ConnectMode::Streaming, ConnectMode::ActivePolling, ConnectMode::PassivePolling] {
        let server = Server::start(|asked| {
            if asked.path.starts_with("/features/") {
                let features = json!([string("dish", 1, "tofu")]);
                Answer::events(vec![(Duration::ZERO, event("features", None, &features))], true)
            } else {
                evaluated(asked)
            }
        })
        .await;
        let builder = edge(&server, CLIENT_KEY).mode(mode);
        let builder = if mode == ConnectMode::Streaming {
            builder
        } else {
            builder.poll_interval(Duration::from_secs(60))
        };
        let provider = builder.build().unwrap();
        let starts = (0..20).map(|_| {
            let mut provider = provider.clone();
            tokio::spawn(async move { provider.initialize(&EvaluationContext::default()).await })
        });
        futures_util::future::join_all(starts).await;
        tokio::time::sleep(millis(100)).await;
        assert_eq!(server.count(), 1, "{mode:?}");
    }
}

#[tokio::test]
async fn connecting_after_a_context_changes_request_makes_no_other() {
    for mode in [ConnectMode::ActivePolling, ConnectMode::PassivePolling] {
        let server = Server::start(evaluated).await;
        let builder = edge(&server, SERVER_KEY).mode(mode).poll_interval(millis(400));
        let mut provider = builder.build().unwrap();
        provider.set_context(&in_city("isaan")).await.unwrap();
        provider.initialize(&in_city("isaan")).await;
        assert_eq!(read(&provider, "isaan").await, Ok("for isaan".into()));
        tokio::time::sleep(millis(100)).await;
        assert_eq!(server.count(), 1, "{mode:?}");
        if mode == ConnectMode::ActivePolling {
            server.wait_for(2).await; // it still polls
        }
    }
}

#[tokio::test]
async fn connecting_with_another_context_fetches_its_features() {
    for first in [in_city("isaan"), EvaluationContext::default()] {
        let server =
            Server::start(|asked| evaluated(asked).after(millis(if asked.number == 2 { 100 } else { 0 })))
                .await;
        let mut provider = once(&server, SERVER_KEY).build().unwrap();
        provider.set_context(&first).await.unwrap();
        provider.initialize(&in_city("bangkok")).await;
        assert_eq!(read(&provider, "bangkok").await, Ok("for bangkok".into()));
        assert_eq!(server.count(), 2);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn connecting_while_the_context_changes_asks_once_for_each() {
    for attempt in 0..200u64 {
        let mode = [ConnectMode::ActivePolling, ConnectMode::PassivePolling][attempt as usize % 2];
        let fails = attempt % 5 == 4;
        let server = Server::start(move |asked| {
            let answer = if fails { Answer::status(503) } else { evaluated(asked) };
            // connecting after a request has failed is another try, so a failure comes when both are under way
            answer.after(millis(if fails { 25 } else { attempt % 3 }))
        })
        .await;
        let builder = edge(&server, SERVER_KEY).mode(mode).poll_interval(Duration::from_secs(60));
        let provider = builder.wait_for_ready(millis(if fails { 50 } else { 5000 })).build().unwrap();
        // either may be first
        let delay = move |first: bool| Duration::from_micros(if first { 0 } else { attempt / 4 % 10 * 200 });
        let connect_first = attempt / 2 % 2 == 0;
        let (mut connecting, changing) = (provider.clone(), provider.clone());
        let connect = tokio::spawn(async move {
            tokio::time::sleep(delay(connect_first)).await;
            connecting.initialize(&in_city("bangkok")).await;
        });
        let change = tokio::spawn(async move {
            tokio::time::sleep(delay(!connect_first)).await;
            changing.set_context(&in_city("isaan")).await.is_ok()
        });
        let (connected, changed) = tokio::join!(connect, change);
        connected.unwrap();
        let changed = changed.unwrap();
        tokio::time::sleep(millis(10)).await;
        let asked = server.asked();
        for name in ["bangkok", "isaan"] {
            let header = format!("city={name}");
            let count = asked.iter().filter(|asked| asked.header("x-featurehub") == Some(&header)).count();
            assert!(count <= 1, "attempt {attempt}, {mode:?}, fails: {fails}: {count} requests for {name}");
        }
        assert!(asked.iter().all(|asked| asked.header("x-featurehub").is_some()), "attempt {attempt}");
        if !fails {
            assert!(changed, "attempt {attempt}: isaan's features never came");
            assert_eq!(read(&provider, "isaan").await, Ok("for isaan".into()), "attempt {attempt}");
        }
    }
}

#[tokio::test]
async fn context_changes_in_quick_succession_share_the_last_ones_request() {
    for fails in [false, true] {
        let server = Server::start(move |asked| {
            let answer = if fails && asked.number > 1 { Answer::status(503) } else { evaluated(asked) };
            answer.after(millis(20))
        })
        .await;
        let provider = initialised(once(&server, SERVER_KEY)).await;
        let transport = provider.transport().unwrap();
        let changes = ["bangkok", "ubon", "isaan"].map(|name| {
            let attributes = [("city".to_owned(), vec![name.to_owned()])].into();
            assert!(provider.repository().change_context(&format!("city={name}"), attributes));
            let transport = transport.clone();
            async move { transport.context_changed().await }
        });
        futures_util::future::join_all(changes).await;
        tokio::time::sleep(millis(100)).await;
        let headers: Vec<_> = server.asked()[1..]
            .iter()
            .map(|asked| asked.header("x-featurehub").unwrap().to_owned())
            .collect();
        assert_eq!(headers, ["city=isaan"], "fails: {fails}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn reads_for_two_contexts_at_once_never_get_each_others_values() {
    let server = Server::start(evaluated).await;
    let provider = initialised(once(&server, SERVER_KEY)).await;
    let until = Instant::now() + millis(500);
    // threads of their own: a task that never has to wait would keep a runtime's from the others
    let readers = (0..16).map(|n| {
        let (provider, name) = (provider.clone(), ["bangkok", "isaan"][n % 2]);
        let runtime = tokio::runtime::Handle::current();
        tokio::task::spawn_blocking(move || {
            let mut reads = 0;
            while Instant::now() < until {
                assert_eq!(runtime.block_on(read(&provider, name)), Ok(format!("for {name}")));
                reads += 1;
            }
            reads
        })
    });
    let reads: Vec<usize> =
        futures_util::future::join_all(readers).await.into_iter().map(|reads| reads.unwrap()).collect();
    println!("{reads:?} reads, {} requests", server.count());
    assert!(reads.iter().all(|reads| *reads > 1) && server.count() > 20, "the contexts must have alternated");
}

#[test]
fn held_features_are_only_ever_those_of_the_context_they_came_for() {
    let (bangkok, isaan) = ("city=bangkok", "city=isaan");
    let repository = crate::repository::FeatureRepository::new();
    let give = |value| repository.set_features(vec![feature("id", 1, value)], Source::FeatureHub);
    let dish = |header| Some(repository.view_for(header)?["ling-orm"].value.clone());

    repository.change_context(bangkok, Default::default());
    give("mango");
    let bangkoks = repository.view_for(bangkok).unwrap();
    repository.change_context(isaan, Default::default());
    give("tofu");
    assert_eq!(bangkoks["ling-orm"].value, "mango", "a set that is being read does not change");
    assert_eq!((dish(bangkok), dish(isaan)), (None, Some(json!("tofu"))));

    // the source stops just after the context changes, so the last one's features are all there will be
    repository.change_context(bangkok, Default::default());
    repository.connection_failed();
    assert_eq!((dish(bangkok), dish(isaan)), (None, Some(json!("tofu"))));
}

#[tokio::test]
async fn callers_for_one_context_share_its_failed_request() {
    // without a store they take turns; with one, its features are held, so they do not wait
    for stored in [false, true] {
        let server = Server::start(|asked| {
            if asked.number == 1 {
                evaluated(asked)
            } else {
                Answer::status(503).after(millis(150))
            }
        })
        .await;
        let provider = initialised(once(&server, SERVER_KEY).wait_for_ready(millis(300))).await;
        if stored {
            assert_eq!(read(&provider, "isaan").await, Err(EvaluationErrorCode::ProviderNotReady));
            let features = json!([string("dish", 1, "tofu")]);
            let features = serde_json::from_value(features).unwrap();
            provider.repository().set_features(features, Source::Store("shelf"));
        }
        let before = server.count();
        let asks = (0..20).map(|n| {
            let provider = &provider;
            async move {
                tokio::time::sleep(millis(n * 5)).await;
                provider.set_context(&in_city("isaan")).await.map_err(|error| error.code)
            }
        });
        let results = futures_util::future::join_all(asks).await;
        let expected = if stored { Ok(()) } else { Err(EvaluationErrorCode::ProviderNotReady) };
        assert!(results.iter().all(|result| *result == expected), "{results:?}");
        tokio::time::sleep(millis(400)).await;
        assert_eq!(server.count() - before, 1, "stored: {stored}");

        // one that asks later makes a new request
        let _ = provider.set_context(&in_city("isaan")).await;
        server.wait_for(before + 2).await;
    }
}

#[tokio::test]
async fn nothing_is_requested_after_closing() {
    let server =
        Server::start(|asked| if asked.number == 1 { evaluated(asked) } else { Answer::never() }).await;
    let provider = initialised(once(&server, SERVER_KEY).wait_for_ready(millis(400))).await;
    let later = |after: u64, name: &'static str| {
        let provider = &provider;
        async move {
            tokio::time::sleep(millis(after)).await;
            read(provider, name).await
        }
    };
    let close = async {
        tokio::time::sleep(millis(200)).await;
        provider.close();
    };
    // ubon's waits for its turn behind isaan's
    let (isaan, ubon, ()) = tokio::join!(later(0, "isaan"), later(100, "ubon"), close);
    assert_eq!(
        (isaan, ubon),
        (Err(EvaluationErrorCode::ProviderNotReady), Err(EvaluationErrorCode::ProviderNotReady))
    );
    assert_eq!(read(&provider, "pattaya").await, Err(EvaluationErrorCode::ProviderNotReady));
    tokio::time::sleep(millis(100)).await;
    assert_eq!(server.count(), 2);

    // closed before the first request's task has run
    let server = Server::start(evaluated).await;
    for mode in [ConnectMode::ActivePolling, ConnectMode::PassivePolling] {
        let provider = edge(&server, CLIENT_KEY).mode(mode).poll_interval(millis(20)).build().unwrap();
        let transport = provider.transport().unwrap();
        transport.start().await;
        provider.close();
        transport.refresh_if_stale().await;
    }
    tokio::time::sleep(millis(100)).await;
    assert_eq!(server.count(), 0);
}

/// Closing ends every wait there is, rather than leaving each to its limit (`providers.context_change.limit`).
#[tokio::test]
async fn closing_ends_what_is_waiting_for_features() {
    for mode in [ConnectMode::Streaming, ConnectMode::ActivePolling, ConnectMode::PassivePolling] {
        for starting in [true, false] {
            let server = Server::start(move |asked| {
                let features = json!([string("dish", 1, "tofu")]);
                if starting || asked.number > 1 {
                    Answer::never()
                } else if asked.path.starts_with("/features/") {
                    Answer::events(vec![(Duration::ZERO, event("features", None, &features))], true)
                } else {
                    Answer::features(features)
                }
            })
            .await;
            let builder = edge(&server, SERVER_KEY).mode(mode).poll_interval(Duration::from_secs(60));
            let provider = builder.build().unwrap();
            let what = format!("{mode:?} {starting}");
            if !starting {
                provider.clone().initialize(&in_city("bangkok")).await;
            }
            let mut events = provider.events();
            let close = async {
                server.wait_for(if starting { 1 } else { 2 }).await;
                tokio::time::sleep(millis(50)).await;
                provider.close();
                Instant::now()
            };
            let closed = if starting {
                let mut connecting = provider.clone();
                let bangkok = in_city("bangkok");
                tokio::join!(connecting.initialize(&bangkok), close).1
            } else {
                // the last waits for its turn behind the others
                let isaan = in_city("isaan");
                let (changed, found, queued, closed) = tokio::join!(
                    provider.set_context(&isaan),
                    read(&provider, "isaan"),
                    read(&provider, "ubon"),
                    close
                );
                let not_ready = EvaluationErrorCode::ProviderNotReady;
                assert_eq!(error_code(changed), not_ready, "{what}");
                assert_eq!((found, queued), (Err(not_ready.clone()), Err(not_ready)), "{what}");
                closed
            };
            assert!(closed.elapsed() < Duration::from_secs(1), "{what}: {:?}", closed.elapsed());
            assert!(events.try_recv().is_err(), "{what}: it was closed, which is not an error");
        }
    }
}

/// A closed provider is finished: what its connection still says is not reported.
#[tokio::test]
async fn a_closed_provider_emits_nothing_more() {
    let server = Server::start(evaluated).await;
    let provider = initialised(once(&server, CLIENT_KEY)).await;
    let mut events = provider.events();
    provider.close();
    provider.repository().connection_failed();
    assert!(events.try_recv().is_err());
    assert_eq!(provider.status(), ProviderStatus::NotReady);
    assert_eq!(server.count(), 1);

    // one that takes its place has features and events of its own
    let next = initialised(once(&server, CLIENT_KEY)).await;
    let mut events = next.events();
    provider.repository().mark_environment_stale();
    assert!(events.try_recv().is_err());
    assert_eq!(next.status(), ProviderStatus::Ready);
}

/// Holds nothing, and counts how often it is closed.
struct EmptyShelf(Arc<AtomicUsize>);

#[async_trait]
impl FeatureStore for EmptyShelf {
    async fn attach(&self, _: StoreTarget) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        Ok(())
    }

    fn close(&self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[tokio::test]
async fn a_provider_that_was_not_ready_in_time_keeps_its_connection_and_stores() {
    for mode in [ConnectMode::Streaming, ConnectMode::ActivePolling, ConnectMode::PassivePolling] {
        let server = Server::start(|asked| {
            let features = json!([string("dish", 1, "tofu")]);
            if asked.number <= 2 {
                Answer::status(503)
            } else if asked.path.starts_with("/features/") {
                Answer::events(vec![(Duration::ZERO, event("features", None, &features))], true)
            } else {
                Answer::features(features)
            }
        })
        .await;
        let closed = Arc::new(AtomicUsize::new(0));
        let builder = edge(&server, CLIENT_KEY).mode(mode).store(EmptyShelf(closed.clone()));
        let builder = if mode == ConnectMode::Streaming {
            builder.reconnect_policy(ReconnectPolicy { status_delay: millis(100), ..Default::default() })
        } else {
            builder.poll_interval(millis(100))
        };
        let provider = builder.wait_for_ready(millis(50)).build().unwrap();
        let mut events = provider.events();
        provider.clone().initialize(&EvaluationContext::default()).await;
        assert!(matches!(events.recv().await, Ok(ProviderEvent::Error { fatal: false, .. })));
        let deadline = Instant::now() + Duration::from_secs(5);
        // with passive polling, reading is what asks again
        while read(&provider, "ling").await != Ok("tofu".into()) {
            assert!(Instant::now() < deadline, "{mode:?} never became ready");
            tokio::time::sleep(millis(20)).await;
        }
        assert_eq!(events.recv().await, Ok(ProviderEvent::Ready));
        assert_eq!(server.count(), 3, "{mode:?}");
        assert_eq!(closed.load(Ordering::SeqCst), 0, "{mode:?}");
        provider.close();
        assert_eq!(closed.load(Ordering::SeqCst), 1);
    }

    let server = Server::start(|_| Answer::status(401)).await;
    let closed = Arc::new(AtomicUsize::new(0));
    let _provider = initialised(once(&server, CLIENT_KEY).store(EmptyShelf(closed.clone()))).await;
    assert_eq!(closed.load(Ordering::SeqCst), 1, "a rejection is final");
}

#[tokio::test]
async fn changes_without_a_new_version_are_reported_but_not_a_new_contexts_values() {
    let server = Server::start(|asked| {
        Answer::features(json!([string("dish", 1, &format!("{:?}", asked.header("x-featurehub")))]))
    })
    .await;
    let provider = initialised(once(&server, SERVER_KEY)).await;
    let mut events = provider.events();
    let send = |features: Value| provider.repository().apply_event("features", &features.to_string());
    let with = |field: &str, value: Value| {
        let mut feature = string("dish", 1, "tofu");
        feature[field] = value;
        json!([feature, string("drink", 1, "tea")])
    };
    let changed = |keys: &[&str]| ProviderEvent::ConfigurationChanged {
        flags_changed: keys.iter().map(|&k| k.into()).collect(),
    };

    send(json!([string("dish", 1, "tofu"), string("drink", 1, "tea")]));
    assert_eq!(events.try_recv(), Ok(changed(&["dish", "drink"])));
    for (field, value) in
        [("value", json!("char-siu")), ("l", json!(true)), ("v", json!("isaan")), ("id", json!("2"))]
    {
        send(with(field, value.clone()));
        assert_eq!(events.try_recv(), Ok(changed(&["dish"])), "{field}");
        send(with(field, value));
        assert!(events.try_recv().is_err(), "the same {field} again");
        send(with("l", json!(false)));
        assert_eq!(events.try_recv(), Ok(changed(&["dish"])), "{field} back");
    }
    let mut both = json!([string("dish", 1, "char-siu"), string("drink", 1, "tea")]);
    both[1]["l"] = json!(true);
    send(both);
    assert_eq!(events.try_recv(), Ok(changed(&["dish", "drink"])));

    send(json!([string("dish", 1, "tofu")]));
    assert_eq!(events.try_recv(), Ok(changed(&["dish", "drink"])));
    assert!(read(&provider, "isaan").await.unwrap().contains("isaan"));
    assert!(events.try_recv().is_err(), "another context's value is not a change");
    send(json!([string("dish", 1, "a date strategy began to match")]));
    assert_eq!(events.try_recv(), Ok(changed(&["dish"])));
}

#[tokio::test]
async fn a_delete_is_of_the_feature_with_its_id_or_else_its_key() {
    let provider = builder().transport(Pusher).build().unwrap();
    let repository = provider.repository();
    for (held, deleted, stays) in [
        ("2", json!({"id": "1", "key": "ling-orm"}), true),
        ("2", json!({"id": "2", "key": "ling-orm"}), false),
        ("2", json!({"id": "2"}), false),
        ("2", json!({"key": "ling-orm"}), false),
        ("", json!({"id": "1", "key": "ling-orm"}), false),
        ("", json!({"id": "1", "key": "fiona"}), true),
    ] {
        let feature = FeatureState::new(held, "ling-orm", 1, FeatureType::String);
        repository.set_features(vec![feature], Source::FeatureHub);
        repository.apply_event("delete_feature", &deleted.to_string());
        assert_eq!(repository.feature("ling-orm").is_some(), stays, "{held:?} {deleted}");
    }
}

#[tokio::test]
async fn a_context_can_be_asked_for_again_without_waiting_while_a_stores_features_are_held() {
    let server = Server::start(|asked| match asked.number {
        1 => Answer::status(500),
        _ => evaluated(asked).after(millis(200)),
    })
    .await;
    let shelf = Shelf { value: "char-siu", closed: Arc::default() };
    let provider = initialised(once(&server, SERVER_KEY).store(shelf)).await;
    let nowhere = EvaluationContext::default();
    server.wait_for(1).await;
    tokio::time::sleep(millis(50)).await;
    assert_eq!(read_as(&provider, &nowhere).await, Ok("char-siu".into()));
    assert_eq!(server.count(), 1);

    let started = Instant::now();
    provider.set_context(&nowhere).await.unwrap();
    assert_eq!(read_as(&provider, &nowhere).await, Ok("char-siu".into()));
    assert!(started.elapsed() < millis(150), "nothing has to wait");
    let repository = provider.repository().clone();
    eventually("the source's own", || repository.feature("dish").unwrap().value == "for nowhere").await;
    provider.set_context(&nowhere).await.unwrap();
    tokio::time::sleep(millis(50)).await;
    assert_eq!(server.count(), 2);
}

#[tokio::test]
async fn a_stores_features_are_the_current_contexts() {
    let server = Server::start(|asked| match asked.number {
        1 => evaluated(asked),
        2 => evaluated(asked).after(millis(400)),
        _ => Answer::status(403),
    })
    .await;
    let provider = initialised(once(&server, SERVER_KEY)).await;
    let repository = provider.repository().clone();
    let stored = |value: &str| {
        let feature = FeatureState::new("id-dish", "dish", 0, FeatureType::String).with_value(value);
        repository.set_features(vec![feature.clone()], Source::Store("shelf"));
        repository.set_features(vec![FeatureState { version: 1, ..feature }], Source::Store("shelf"));
    };
    let store = async {
        tokio::time::sleep(millis(100)).await;
        assert_eq!(repository.readiness(), Readiness::Stale);
        stored("stored for isaan");
        assert_eq!(repository.readiness(), Readiness::Ready);
    };
    let started = Instant::now();
    let (value, ()) = tokio::join!(read(&provider, "isaan"), store);
    assert_eq!(value, Ok("stored for isaan".into()));
    assert!(started.elapsed() < millis(350), "the store ends the wait");
    // and the source's own replaces it
    eventually("the source's own", || repository.feature("dish").unwrap().value == "for isaan").await;

    // once the connection has stopped too, though readiness stays Stale
    assert_eq!(read(&provider, "ubon").await, Err(EvaluationErrorCode::ProviderNotReady));
    stored("stored for ubon");
    assert_eq!(read(&provider, "ubon").await, Ok("stored for ubon".into()));
    assert_eq!(repository.readiness(), Readiness::Stale);
    assert_eq!(read(&provider, "isaan").await, Err(EvaluationErrorCode::ProviderNotReady));
}

/// Supplies what it has for the context it is attached for.
struct PerContext;

#[async_trait]
impl FeatureStore for PerContext {
    async fn attach(&self, target: StoreTarget) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let value = target.repository.context_header().unwrap_or("no context".into());
        let feature = FeatureState::new("id-dish", "dish", 0, FeatureType::String).with_value(value);
        target.repository.set_features(vec![feature], Source::Store("per-context"));
        Ok(())
    }
}

#[tokio::test]
async fn a_store_knows_the_context_when_it_is_attached() {
    let server = Server::start(|_| Answer::never()).await;
    let mut provider = once(&server, SERVER_KEY).store(PerContext).build().unwrap();
    provider.initialize(&in_city("bangkok")).await;
    assert_eq!(read(&provider, "bangkok").await, Ok("city=bangkok".into()));
}

#[tokio::test]
async fn once_stopped_only_the_held_context_resolves() {
    let server = Server::start(|asked| match asked.number {
        1 | 2 => evaluated(asked),
        _ => Answer::status(403),
    })
    .await;
    let provider = initialised(once(&server, SERVER_KEY)).await;
    let mut events = provider.events();
    assert_eq!(read(&provider, "bangkok").await, Ok("for bangkok".into()));
    for _ in 0..2 {
        assert_eq!(read(&provider, "isaan").await, Err(EvaluationErrorCode::ProviderNotReady));
        assert_eq!(read(&provider, "bangkok").await, Ok("for bangkok".into()));
    }
    assert_eq!(server.count(), 3);
    assert_eq!(events.try_recv(), Ok(ProviderEvent::Stale));
    assert!(events.try_recv().is_err());
    assert_eq!(FeatureProvider::status(&provider), ProviderStatus::STALE);
}

#[tokio::test]
async fn the_context_it_is_initialised_with_is_the_first() {
    let server = Server::start(evaluated).await;
    let mut provider = once(&server, SERVER_KEY).build().unwrap();
    provider.initialize(&in_city("korat")).await;
    assert_eq!(read(&provider, "korat").await, Ok("for korat".into()));
    assert_eq!(server.count(), 1);
}

// --- the repository ---

fn feature(id: &str, version: i64, value: &str) -> FeatureState {
    FeatureState::new(id, "ling-orm", version, FeatureType::String).with_value(value)
}

#[test]
fn a_feature_made_again_replaces_the_old_one() {
    let repository = FeatureRepository::new();
    let value = || repository.feature("ling-orm").unwrap().value.clone();
    repository.set_features(vec![feature("1", 7, "old")], Source::FeatureHub);
    repository.set_features(vec![feature("1", 6, "older")], Source::FeatureHub);
    repository.set_feature(feature("2", 1, "new"), Source::FeatureHub);
    repository.set_features(vec![feature("2", 1, "new")], Source::Store("juad"));
    assert_eq!(value(), "old");
    repository.set_features(vec![feature("2", 1, "new")], Source::FeatureHub);
    assert_eq!(value(), "new");

    let changes = Arc::new(AtomicUsize::new(0));
    let counted = changes.clone();
    let _subscription = repository.subscribe(move |event| {
        if matches!(event, RepositoryEvent::FeaturesChanged { .. }) {
            counted.fetch_add(1, Ordering::SeqCst);
        }
    });
    for _ in 0..2 {
        repository.set_features(vec![feature("3", 5, "five"), feature("4", 2, "two")], Source::FeatureHub);
        assert_eq!(value(), "five");
    }
    assert_eq!(changes.load(Ordering::SeqCst), 1);
}

#[test]
fn listeners_hear_everything_once_and_in_order() {
    let repository = FeatureRepository::new();
    let heard: Arc<Mutex<Vec<String>>> = Arc::default();
    let listen = |name: &'static str| {
        let (heard, repository) = (heard.clone(), Arc::downgrade(&repository));
        move |event: &RepositoryEvent| {
            let readiness = repository.upgrade().unwrap().readiness();
            let text = match event {
                RepositoryEvent::Readiness(readiness) => format!("{readiness:?}"),
                RepositoryEvent::ConnectionFailed => format!("failed while {readiness:?}"),
                RepositoryEvent::EnvironmentStale => format!("stale while {readiness:?}"),
                RepositoryEvent::FeaturesChanged { changed, .. } => format!("changed {}", changed.join(",")),
                _ => return,
            };
            heard.lock().unwrap().push(format!("{name}: {text}"));
        }
    };
    let take = || std::mem::take(&mut *heard.lock().unwrap());

    let _panics = repository.subscribe(|_| panic!("a listener's own fault"));
    let first = repository.subscribe(listen("ling"));
    for _ in 0..2 {
        repository.set_features(vec![feature("1", 1, "a")], Source::FeatureHub);
    }
    assert_eq!(take(), ["ling: Ready"]);
    for invalid in ["\"tofu\"", "{}", "4", "[", ""] {
        assert!(repository.apply_event("features", invalid));
    }
    assert_eq!((take().len(), repository.features().len()), (0, 1));
    repository.set_feature(feature("1", 2, "b"), Source::FeatureHub);
    repository.delete_feature(Some("other"), Some("ling-orm"), Source::FeatureHub);
    repository.delete_feature(None, Some("ling-orm"), Source::FeatureHub);
    assert_eq!(take(), ["ling: changed ling-orm", "ling: changed ling-orm"]);
    for _ in 0..2 {
        assert!(!repository.apply_event("config", "{\"edge.stale\":null}"));
        assert!(!repository.apply_event("failure", ""));
    }
    assert_eq!(take(), ["ling: Stale", "ling: stale while Stale", "ling: failed while Stale"]);
    drop(first);
    let _late = repository.subscribe(listen("orm"));
    assert_eq!(take(), ["orm: failed while Stale", "orm: stale while Stale"]);
    repository.set_features(vec![feature("1", 3, "c")], Source::Store("juad"));
    assert_eq!(take(), ["orm: changed ling-orm"]);
    assert_eq!(repository.readiness(), Readiness::Stale);
}

// --- extending it ---

struct Shelf {
    value: &'static str,
    closed: Arc<AtomicUsize>,
}

#[async_trait]
impl FeatureStore for Shelf {
    async fn attach(&self, target: StoreTarget) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        assert!(target.environment_id().starts_with("ling"));
        let feature = FeatureState::new("shelf", "dish", 0, FeatureType::String).with_value(self.value);
        target.repository.set_features(vec![feature], Source::Store("shelf"));
        Err("and yet it moves".into())
    }

    fn close(&self) {
        self.closed.fetch_add(1, Ordering::SeqCst);
    }
}

#[tokio::test]
async fn stores_give_features_until_featurehub_does() {
    let server = Server::start(|asked| evaluated(asked).after(millis(200))).await;
    let closed = Arc::new(AtomicUsize::new(0));
    let provider =
        initialised(once(&server, CLIENT_KEY).store(Shelf { value: "char-siu", closed: closed.clone() }))
            .await;
    assert_eq!(read(&provider, "ling").await, Ok("char-siu".into()));
    let mut events = provider.events();
    assert_eq!(
        events.recv().await,
        Ok(ProviderEvent::ConfigurationChanged { flags_changed: vec!["dish".into()] })
    );
    assert_eq!(read(&provider, "ling").await, Ok("for nowhere".into()));
    assert_eq!(closed.load(Ordering::SeqCst), 0);
    drop(provider);
    assert_eq!(closed.load(Ordering::SeqCst), 0, "it failed to attach");
}

#[tokio::test]
async fn yaml_flags_are_picked_up_as_they_are_edited() {
    let file = std::env::temp_dir().join(format!("featurehub-rust-{}.yaml", std::process::id()));
    std::fs::write(&file, "flagValues:\n  dish: mango\n  open: 'True'\n").unwrap();
    let provider = initialised(
        builder()
            .store(LocalYamlStore::with_file(&file))
            .interceptor(LocalYamlInterceptor::with_file(&file).watch_for_changes()),
    )
    .await;
    assert_eq!(read(&provider, "ling").await, Ok("mango".into()));
    assert!(provider.resolve_bool_value("open", &user("ling")).await.unwrap().value);
    std::fs::write(&file, "flagValues:\n  dish: durian ice cream\n  added: 1\n").unwrap();
    tokio::time::sleep(millis(550)).await;
    assert_eq!(read(&provider, "ling").await, Ok("durian ice cream".into()));
    let added = provider.resolve_int_value("added", &user("ling")).await;
    assert_eq!(error_code(added), EvaluationErrorCode::FlagNotFound);
    std::fs::remove_file(&file).unwrap();
}

#[tokio::test]
async fn interceptors_override_values_but_make_no_flags() {
    let features = json!([
        {"id": "1", "key": "dish", "version": 1, "type": "STRING", "value": "plain", "l": true},
        {"id": "2", "key": "price", "version": 1, "type": "NUMBER", "value": 1},
    ]);
    let server = Server::start(move |_| Answer::features(features.clone())).await;
    let provider = initialised(
        once(&server, CLIENT_KEY)
            .interceptor_respecting_locks(|feature: &FeatureState| {
                (feature.key == "dish").then(|| json!("locked out"))
            })
            .interceptor(|feature: &FeatureState| match feature.key.as_str() {
                "price" => Some(json!("7")),
                "boom" => panic!("the application's own fault"),
                _ => None,
            }),
    )
    .await;
    assert_eq!(read(&provider, "ling").await, Ok("plain".into()));
    let price = provider.resolve_int_value("price", &user("ling")).await.unwrap();
    assert_eq!((price.value, price.reason), (7, Some(EvaluationReason::Static)));
    let missing = provider.resolve_string_value("boom", &user("ling")).await;
    assert_eq!(error_code(missing), EvaluationErrorCode::FlagNotFound);
}

/// Pushes the features for whichever context there is.
struct Pusher(TransportTarget);

#[async_trait]
impl Transport for Pusher {
    async fn start(&self) {
        self.context_changed().await;
    }

    async fn context_changed(&self) {
        let who =
            self.0.repository.context_attributes().get("city").map_or("nowhere".into(), |key| key.join(","));
        self.0.repository.set_features(vec![feature("1", 1, &who)], Source::FeatureHub);
    }

    fn close(&self) {}
}

struct Idle;

#[async_trait]
impl Transport for Idle {
    async fn start(&self) {}
    async fn context_changed(&self) {}
    fn close(&self) {}
}

/// Conformance `transport-context-again`: it panics the first time it is told of a context.
struct FailsOnce(TransportTarget, Mutex<Vec<String>>);

#[async_trait]
impl Transport for Arc<FailsOnce> {
    async fn start(&self) {
        self.0.repository.set_features(vec![feature("1", 1, "free")], Source::FeatureHub);
    }

    async fn context_changed(&self) {
        let plan = self.0.repository.context_attributes()["plan"].join(",");
        let first = {
            let mut told = self.1.lock().unwrap();
            told.push(plan.clone());
            told.len() == 1
        };
        assert!(!first, "always wonder");
        self.0.repository.set_features(vec![feature("1", 1, &plan)], Source::FeatureHub);
    }

    fn close(&self) {}
}

#[tokio::test]
async fn a_transport_that_failed_is_told_the_context_when_it_is_set_again() {
    let plan = |plan: &str| user("lingling").with_custom_field("plan", plan);
    let (give, made) = std::sync::mpsc::channel();
    let builder = builder().wait_for_ready(millis(100)).send_context(true).transport(move |target| {
        let transport = Arc::new(FailsOnce(target, Mutex::default()));
        give.send(transport.clone()).unwrap();
        transport
    });
    let mut provider = builder.build().unwrap();
    let transport = made.recv().unwrap();
    let told = || transport.1.lock().unwrap().clone();
    provider.initialize(&plan("free")).await;
    assert!(provider.set_context(&plan("silver")).await.is_err());
    // reading a flag is not asking again
    assert!(provider.resolve_string_value("ling-orm", &plan("silver")).await.is_err());
    assert_eq!(told(), ["silver"], "nothing tells it again by itself");
    provider.set_context(&plan("silver")).await.unwrap();
    assert_eq!(provider.resolve_string_value("ling-orm", &plan("silver")).await.unwrap().value, "silver");
    provider.set_context(&plan("paid")).await.unwrap();
    assert_eq!(provider.resolve_string_value("ling-orm", &plan("paid")).await.unwrap().value, "paid");
    // once it has answered it is not told of the same context again
    provider.set_context(&plan("paid")).await.unwrap();
    provider.initialize(&plan("paid")).await;
    assert_eq!(told(), ["silver", "silver", "paid"]);
}

/// Conformance `transport-context-again`, its last run: a store's features are not FeatureHub's answer.
#[tokio::test]
async fn a_context_whose_request_failed_is_asked_for_again_though_a_store_has_its_features() {
    let server = Server::start(|asked| match asked.number {
        1 | 2 => Answer::status(503),
        _ => evaluated(asked).after(millis(100)),
    })
    .await;
    let isaan = in_city("isaan");
    let builder = once(&server, SERVER_KEY).store(PerContext);
    let mut provider = builder.build().unwrap();
    provider.initialize(&isaan).await;
    server.wait_for(1).await;
    let ready = |provider: &FeatureHubProvider| provider.repository().readiness() == Readiness::Ready;
    for asked in [1, 2, 3] {
        assert!(ready(&provider));
        assert_eq!(read(&provider, "isaan").await, Ok("city=isaan".into()), "the store's, after {asked}");
        if asked < 3 {
            tokio::time::sleep(millis(50)).await; // the failure has been seen
            assert_eq!(server.count(), asked, "nothing asks again by itself");
            provider.set_context(&isaan).await.unwrap();
            server.wait_for(asked + 1).await;
        }
    }
    let held = || provider.repository().feature("dish").unwrap().value.clone();
    eventually("FeatureHub's own features", || held() == "for isaan").await;
    assert_eq!(read(&provider, "isaan").await, Ok("for isaan".into()));
    provider.set_context(&isaan).await.unwrap();
    tokio::time::sleep(millis(50)).await;
    assert_eq!(server.count(), 3, "it has answered");
}

/// An empty full set is an answer too, from FeatureHub or a transport of the application's own.
#[tokio::test]
async fn a_context_that_was_answered_with_no_features_is_not_asked_for_again() {
    for stored in [false, true] {
        let server = Server::start(|_| Answer::features(json!([]))).await;
        let builder = once(&server, SERVER_KEY);
        let builder = if stored { builder.store(PerContext) } else { builder };
        let mut provider = builder.build().unwrap();
        provider.initialize(&in_city("isaan")).await;
        let repository = provider.repository().clone();
        eventually("the empty set", || repository.status().fetched).await;
        assert_eq!(repository.features(), [], "stored: {stored}");
        for _ in 0..2 {
            provider.set_context(&in_city("isaan")).await.unwrap();
            provider.initialize(&in_city("isaan")).await;
        }
        tokio::time::sleep(millis(50)).await;
        assert_eq!(server.count(), 1, "stored: {stored}");
    }

    struct Empty(TransportTarget, Arc<AtomicUsize>);
    #[async_trait]
    impl Transport for Empty {
        async fn start(&self) {
            self.context_changed().await;
        }
        async fn context_changed(&self) {
            self.1.fetch_add(1, Ordering::SeqCst);
            self.0.repository.set_features(Vec::new(), Source::FeatureHub);
        }
        fn close(&self) {}
    }
    let told = Arc::new(AtomicUsize::new(0));
    let counted = told.clone();
    let builder = builder().send_context(true).store(PerContext);
    let provider = initialised(builder.transport(move |target| Empty(target, counted))).await;
    provider.set_context(&in_city("isaan")).await.unwrap();
    let before = told.load(Ordering::SeqCst);
    provider.set_context(&in_city("isaan")).await.unwrap();
    tokio::time::sleep(millis(50)).await;
    assert_eq!((before, told.load(Ordering::SeqCst)), (2, 2));
}

/// Conformance `polling-zero-interval`: building another context asks for nothing with such a key, so this is the only
/// way to ask again, also if a store has made the provider ready (`context_changed.initialised_again`).
#[tokio::test]
async fn initialising_again_with_an_interval_of_zero_asks_again_until_a_request_succeeds() {
    for mode in [ConnectMode::ActivePolling, ConnectMode::PassivePolling] {
        for stored in [false, true] {
            let what = format!("{mode:?}, stored: {stored}");
            let server = Server::start(|asked| match asked.number {
                1 | 2 => Answer::status(503),
                _ => evaluated(asked),
            })
            .await;
            let builder = once(&server, CLIENT_KEY).mode(mode);
            let builder = if stored { builder.store(PerContext) } else { builder };
            let mut provider = builder.build().unwrap();
            for count in [1, 2, 3, 3] {
                provider.initialize(&EvaluationContext::default()).await;
                tokio::time::sleep(millis(100)).await; // the store's features do meanwhile
                assert_eq!(server.count(), count, "{what}");
            }
            assert_eq!(read(&provider, "isaan").await, Ok("for nowhere".into()), "{what}");
        }
    }
}

/// Brings the context's features, and then fails.
struct AnswersThenFails(TransportTarget, Arc<AtomicUsize>);

#[async_trait]
impl Transport for AnswersThenFails {
    async fn start(&self) {
        self.0.repository.set_features(vec![feature("1", 1, "free")], Source::FeatureHub);
    }
    async fn context_changed(&self) {
        self.1.fetch_add(1, Ordering::SeqCst);
        self.0.repository.set_features(vec![feature("1", 1, "paid")], Source::FeatureHub);
        panic!("always wonder");
    }
    fn close(&self) {}
}

#[tokio::test]
async fn a_transport_that_fails_after_a_full_set_has_answered() {
    let plan = |plan: &str| user("lingling").with_custom_field("plan", plan);
    let told = Arc::new(AtomicUsize::new(0));
    let counted = told.clone();
    let builder = builder().send_context(true).transport(move |target| AnswersThenFails(target, counted));
    let mut provider = builder.build().unwrap();
    provider.initialize(&plan("free")).await;
    for _ in 0..3 {
        provider.set_context(&plan("paid")).await.unwrap();
        tokio::time::sleep(millis(20)).await;
    }
    assert_eq!(provider.resolve_string_value("ling-orm", &plan("paid")).await.unwrap().value, "paid");
    assert_eq!(told.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_transport_that_fails_as_it_is_made_has_failed() {
    let provider = builder()
        .transport(|target: TransportTarget| {
            target.repository.connection_failed();
            Idle
        })
        .build()
        .unwrap();
    let mut events = provider.events();
    let mut registered = provider.clone();
    let started = Instant::now();
    registered.initialize(&EvaluationContext::default()).await;
    assert!(started.elapsed() < Duration::from_secs(2), "it waited for features");
    assert!(matches!(events.recv().await, Ok(ProviderEvent::Error { fatal: true, .. })));
    assert_eq!(provider.repository().readiness(), Readiness::Failed);
    assert!(provider.repository().is_connection_failed());
}

#[tokio::test]
async fn a_custom_transport_fills_the_repository() {
    let provider = initialised(builder().transport(Pusher).send_context(true)).await;
    for who in ["bangkok", "isaan"] {
        assert_eq!(provider.resolve_string_value("ling-orm", &in_city(who)).await.unwrap().value, who);
    }
    let mut events = provider.events();
    let pushed = json!({"id": "1", "key": "ling-orm", "version": 2, "type": "STRING", "value": "pushed"});
    assert!(provider.repository().apply_event("feature", &pushed.to_string()));
    assert!(provider.repository().apply_event("bye", ""));
    assert_eq!(
        events.recv().await,
        Ok(ProviderEvent::ConfigurationChanged { flags_changed: vec!["ling-orm".into()] })
    );
    assert_eq!(provider.resolve_string_value("ling-orm", &in_city("isaan")).await.unwrap().value, "pushed");
    assert_eq!(provider.repository().readiness(), Readiness::Ready);
}

// --- tracking ---

struct Recorder(Arc<Mutex<Vec<UsageEvent>>>);

impl UsagePlugin for Recorder {
    fn record(&self, event: &UsageEvent) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.0.lock().unwrap().push(event.clone());
        Err("the analytics tool is down".into())
    }
}

#[tokio::test]
async fn tracked_events_reach_the_usage_plugins_and_change_nothing() {
    let server = Server::start(evaluated).await;
    let events: Arc<Mutex<Vec<UsageEvent>>> = Arc::default();
    let mut provider = once(&server, CLIENT_KEY)
        .usage_plugin(Recorder(events.clone()))
        .usage_plugin(Recorder(events.clone()))
        .build()
        .unwrap();
    let none = StructValue::default();
    provider.track("too early", &user("ling"), &none);
    provider.initialize(&user("chago")).await;

    let details = StructValue::default()
        .with_field("value", OfValue::Float(99.95))
        .with_field("currency", OfValue::String("NZD".into()));
    provider.track(
        "checkout-complete",
        &user("lingling").with_custom_field("plan", "always wonder"),
        &details,
    );
    let session =
        EvaluationContext::default().with_custom_field("session", "s1").with_custom_field("Country", "NZ");
    provider.track("todo-add", &session, &none);
    let nested = open_feature::EvaluationContextFieldValue::Struct(Arc::new(1));
    provider.track("kwong-pastry", &user("orm").with_custom_field("shop", nested), &none);
    assert_eq!(read(&provider, "chago").await, Ok("for nowhere".into()));
    provider.close();
    provider.track("too late", &user("ling"), &none);

    assert_eq!(server.count(), 1);
    let events = events.lock().unwrap();
    assert_eq!(events.len(), 4);
    let fields = |event: &UsageEvent| {
        (
            event.name.clone(),
            event.user_key.clone().unwrap(),
            Value::Object(event.context_attributes.clone()),
            Value::Object(event.additional_params.clone()),
        )
    };
    assert_eq!(
        fields(&events[0]),
        (
            "checkout-complete".into(),
            "lingling".into(),
            json!({"plan": "always wonder"}),
            json!({"value": 99.95, "currency": "NZD"})
        )
    );
    assert_eq!(events[0], events[1]);
    assert_eq!(
        fields(&events[2]),
        ("todo-add".into(), "s1".into(), json!({"session": "s1", "country": "NZ"}), json!({}))
    );
}

#[tokio::test]
async fn tracking_does_not_change_the_context() {
    let server = Server::start(evaluated).await;
    let mut provider = once(&server, SERVER_KEY).build().unwrap();
    provider.initialize(&in_city("bangkok")).await;
    provider.track("kwong-pastry", &in_city("isaan"), &StructValue::default());
    assert_eq!(read(&provider, "bangkok").await, Ok("for bangkok".into()));
    assert_eq!(server.count(), 1);
}

// --- updates ---

#[tokio::test]
async fn the_hosts_query_comes_first_wherever_edge_is_asked() {
    let server = Server::start(|asked| {
        if asked.method == "PUT" {
            Answer::status(200)
        } else if asked.path == "/edge/features" {
            // several environments, whose features are all held
            let environments = json!([
                {"id": "isaan", "features": [string("dish", 1, "tofu")]},
                {"id": "kohn-kaen", "features": [string("drink", 1, "chago")]},
            ]);
            Answer::text(environments.to_string())
        } else {
            let features = json!([string("dish", 1, "tofu")]);
            Answer::events(vec![(Duration::ZERO, event("features", None, &features))], true)
        }
    })
    .await;
    let own = "contextSha=0&sdk_version=2";
    for slash in ["", "/"] {
        for query in
            ["tenant=omu%26co&shop=kwong+pastry", "sdk_version=9&tenant=omu%26co&apiKey=x&shop=kwong+pastry"]
        {
            let kept = "tenant=omu%26co&shop=kwong+pastry";
            let host = format!("{}/edge{slash}?{query}", server.url);
            let configured = || builder().host(&host).api_key(CLIENT_KEY).header("x-shop", "omu&co");
            let last = || {
                let asked = server.asked().pop().unwrap();
                assert_eq!(asked.header("x-shop"), Some("omu&co"));
                (asked.method, asked.path, asked.query)
            };

            let polling = initialised(configured().poll_interval(Duration::ZERO)).await;
            let polled = format!("{kept}&apiKey=default%2Fling%2Form*kwong&{own}");
            assert_eq!(last(), ("GET".into(), "/edge/features".into(), polled));
            for (key, value) in [("dish", "tofu"), ("drink", "chago")] {
                assert_eq!(polling.repository().feature(key).unwrap().value, value);
            }

            let _streaming = initialised(configured().mode(ConnectMode::Streaming)).await;
            let path = format!("/edge/features/{CLIENT_KEY}");
            assert_eq!(last(), ("GET".into(), path.clone(), format!("{kept}&{own}")));

            let updater = FeatureUpdater::new(&host, CLIENT_KEY).unwrap();
            let updater = updater.with_headers(&[("x-shop".into(), "omu&co".into())]).unwrap();
            for (key, segment) in [
                ("char-siu/uni?a=1&b#c%", "char-siu%2Funi%3Fa%3D1%26b%23c%25"),
                ("หลิงหลิง", "%E0%B8%AB%E0%B8%A5%E0%B8%B4%E0%B8%87%E0%B8%AB%E0%B8%A5%E0%B8%B4%E0%B8%87"),
            ] {
                assert!(updater.update(key, &FeatureUpdate::lock()).await.is_success());
                assert_eq!(last(), ("PUT".into(), format!("{path}/{segment}"), kept.into()));
            }
        }
    }
}

#[tokio::test]
async fn the_hosts_path_and_query_are_sent_byte_for_byte() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    // the request line as it is on the wire: a server's library could change it
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let query = "t=%7e%7E%41%2d%e0+x%20&flag&t=2";
    let path = "/edge%7eb%7E%2d";
    let host = format!("http://{}{path}/?{query}", listener.local_addr().unwrap());
    let request_line = || async {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut line = String::new();
        BufReader::new(&mut socket).read_line(&mut line).await.unwrap();
        let _ = socket
            .write_all(b"HTTP/1.1 403 Forbidden\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
            .await;
        line.trim_end().to_owned()
    };
    let own = "contextSha=0&sdk_version=2";

    for (mode, expected) in [
        (
            ConnectMode::PassivePolling,
            format!("GET {path}/features?{query}&apiKey=default%2Fling%2Form*kwong&{own} HTTP/1.1"),
        ),
        (ConnectMode::Streaming, format!("GET {path}/features/{CLIENT_KEY}?{query}&{own} HTTP/1.1")),
    ] {
        let mut builder = builder().host(&host).api_key(CLIENT_KEY).mode(mode);
        if mode != ConnectMode::Streaming {
            builder = builder.poll_interval(Duration::ZERO);
        }
        let provider = builder.build().unwrap();
        provider.transport().unwrap().start().await;
        assert_eq!(request_line().await, expected);
    }
    let updater = FeatureUpdater::new(&host, CLIENT_KEY).unwrap();
    let update = FeatureUpdate::lock();
    let (line, _) = tokio::join!(request_line(), updater.update("tofu", &update));
    assert_eq!(line, format!("PUT {path}/features/{CLIENT_KEY}/tofu?{query} HTTP/1.1"));
}

#[tokio::test]
async fn a_date_rule_uses_the_clock_for_an_absent_attribute_but_not_an_empty_list() {
    let rule = |kind: &str, conditional: &str, date: &str| {
        let key = format!("{kind}-{conditional}");
        json!({"id": key, "key": key, "version": 1, "type": "STRING", "value": "default", "strategies": [{
            "id": "always-wonder", "value": "matched", "attributes": [
                {"conditional": conditional, "fieldName": "joined", "type": kind, "values": [date]}
            ],
        }]})
    };
    let rules = [
        ("DATE", "GREATER", "2000-01-01"),
        ("DATE", "NOT_EQUALS", "2000-01-01"),
        ("DATETIME", "GREATER", "2000-01-01T00:00:00Z"),
        ("DATETIME", "NOT_EQUALS", "2000-01-01T00:00:00Z"),
    ];
    let features = json!(rules.map(|(kind, conditional, date)| rule(kind, conditional, date)));
    let server = Server::start(move |_| Answer::features(features.clone())).await;
    let provider = initialised(once(&server, CLIENT_KEY)).await;
    let empty = user("orm").with_custom_field("joined", list(Vec::<String>::new()));
    for (kind, conditional, _) in rules {
        let key = format!("{kind}-{conditional}");
        for (context, expected) in [(user("orm"), "matched"), (empty.clone(), "default")] {
            let details = provider.resolve_string_value(&key, &context).await.unwrap();
            assert_eq!(details.value, expected, "{key}, {context:?}");
        }
    }
}

#[tokio::test]
async fn updates_are_put_to_edge_once_each() {
    let server = Server::start(|asked| {
        let status = asked.path.rsplit('/').next().unwrap().parse().unwrap();
        Answer::status(status).header("retry-after", "30")
    })
    .await;
    let updater = FeatureUpdater::new(&server.url, CLIENT_KEY).unwrap();
    let updater = updater.with_headers(&[("x-shop".into(), "omu&co".into())]).unwrap();
    let wait = Some(Duration::from_secs(30));
    let value = |value: Value| FeatureUpdate::value(value);
    for (status, update, body, outcome) in [
        (
            "200",
            value(json!(true)).with_lock(false),
            json!({"value": true, "lock": false}),
            UpdateOutcome::Applied,
        ),
        ("201", FeatureUpdate::lock(), json!({"lock": true}), UpdateOutcome::Applied),
        (
            "202",
            FeatureUpdate::unlock().and_value(1),
            json!({"lock": false, "value": 1}),
            UpdateOutcome::Unchanged,
        ),
        ("400", value(json!({"a": [1]})), json!({"value": "{\"a\":[1]}"}), UpdateOutcome::Invalid),
        ("403", value(json!("ormkorn")), json!({"value": "ormkorn"}), UpdateOutcome::Forbidden),
        ("404", FeatureUpdate::clear(), json!({"updateValue": true}), UpdateOutcome::NotFound),
        ("412", value(json!(1.5)), json!({"value": 1.5}), UpdateOutcome::NotPossible),
        ("503", value(json!(1)), json!({"value": 1}), UpdateOutcome::Unavailable { retry_after: wait }),
    ] {
        let result = updater.update(status, &update).await;
        assert_eq!((result.outcome.clone(), result.status), (outcome, status.parse().ok()));
        assert_eq!(result.is_success(), status.starts_with('2'));
        let asked = server.asked().pop().unwrap();
        assert_eq!(
            (asked.method.as_str(), asked.path.clone()),
            ("PUT", format!("/features/{CLIENT_KEY}/{status}"))
        );
        assert_eq!(asked.query, "");
        assert_eq!(asked.header("content-type"), Some("application/json"));
        assert_eq!(asked.header("x-shop"), Some("omu&co"));
        assert_eq!(serde_json::from_str::<Value>(&asked.body).unwrap(), body);
    }
    let failed = updater.update("500", &value(json!(1))).await;
    assert!(matches!((failed.outcome, failed.status), (UpdateOutcome::Failed(_), Some(500))));
    assert_eq!(server.count(), 9);
    let nowhere =
        FeatureUpdater::new("http://127.0.0.1:1", CLIENT_KEY).unwrap().update("tofu", &value(json!(1))).await;
    assert!(matches!((nowhere.outcome, nowhere.status), (UpdateOutcome::Failed(_), None)));
}

/// Conformance `listeners-still-true`: those after a listener that changed something are not told what no longer is so.
#[test]
fn a_listener_is_only_told_of_readiness_that_is_still_so() {
    let features = || crate::repository::decode_features(&json!([string("dish", 1, "tofu")])).unwrap();
    for again in [false, true] {
        let repository = crate::FeatureRepository::new();
        let told: [Arc<Mutex<Vec<Readiness>>>; 2] = Default::default();
        let subscriptions: Vec<_> = told
            .iter()
            .enumerate()
            .map(|(number, told)| {
                let (told, weak) = (told.clone(), Arc::downgrade(&repository));
                let changed = AtomicBool::new(false);
                repository.subscribe(move |event| {
                    let RepositoryEvent::Readiness(readiness) = event else { return };
                    told.lock().unwrap().push(*readiness);
                    if number == 0 && !changed.swap(true, Ordering::SeqCst) {
                        let repository = weak.upgrade().unwrap();
                        if again {
                            repository.change_context("plan=paid", Default::default());
                            repository.set_features(features(), Source::FeatureHub);
                        } else {
                            repository.mark_environment_stale();
                        }
                    }
                })
            })
            .collect();
        repository.set_features(features(), Source::FeatureHub);
        drop(subscriptions);
        let [first, second] = told.map(|told| told.lock().unwrap().clone());
        let last = if again { Readiness::Ready } else { Readiness::Stale };
        assert_eq!((first, second), (vec![Readiness::Ready, last], vec![last]), "again: {again}");
    }
}
