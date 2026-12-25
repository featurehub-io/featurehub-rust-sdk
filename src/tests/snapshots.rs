//! Serving snapshots, and fetching them.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use open_feature::provider::FeatureProvider;
use open_feature::{EvaluationContext, EvaluationErrorCode};
use serde_json::{json, Value};

use super::server::*;
use crate::*;

fn dish() -> Value {
    json!([{"id": "f1", "key": "dish", "version": 1, "type": "STRING", "value": "mango", "fp": {"shop": "omu&co"},
        "strategies": [{"id": "isaan", "value": "som tam", "attributes": [
            {"conditional": "EQUALS", "fieldName": "country", "values": ["thailand"], "type": "STRING"}]}]}])
}

async fn initialised(builder: FeatureHubProviderBuilder) -> FeatureHubProvider {
    let mut provider = builder.build().unwrap();
    provider.initialize(&EvaluationContext::default()).await;
    provider
}

async fn serving() -> (Server, FeatureHubProvider) {
    let server = Server::start(|_| Answer::features(dish())).await;
    let builder = edge(&server, CLIENT_KEY).poll_interval(Duration::ZERO);
    let provider = initialised(builder.interceptor(|_: &FeatureState| Some(json!("local")))).await;
    (server, provider)
}

fn header<'r>(response: &'r SnapshotResponse, name: &str) -> &'r str {
    &response.headers.iter().find(|(header, _)| *header == name).unwrap().1
}

#[tokio::test]
async fn serves_features_evaluated_for_the_query() {
    let (_edge, provider) = serving().await;
    let body = |query, include_strategies| {
        let response = provider.serve_snapshot(query, None, include_strategies);
        assert_eq!(response.status, 200);
        let mut body: Value = serde_json::from_str(&response.body).unwrap();
        assert_eq!(header(&response, "ETag"), format!("\"{}\"", body["sha"].as_str().unwrap()));
        body["features"][0].take()
    };
    let evaluated = |value: &str| json!({"id": "f1", "key": "dish", "l": false, "version": 1, "type": "STRING", "value": value, "fp": {"shop": "omu&co"}});
    let mut thailand = evaluated("som tam");
    thailand["v"] = json!("isaan");
    for include_strategies in [true, false] {
        assert_eq!(body(Some("country=thailand"), include_strategies), thailand);
        assert_eq!(body(Some("country=new%20zealand"), include_strategies), evaluated("mango"));
    }
    assert_eq!(body(None, false), evaluated("mango"));
    assert_eq!(body(Some(""), true)["strategies"][0]["id"], "isaan");

    let context = EvaluationContext::default().with_custom_field("country", "thailand");
    let snapshot = provider.feature_snapshot(Some(&context), true).unwrap();
    assert_eq!(snapshot.features[0].value, "som tam");
    let etag = snapshot.etag();
    let status = |query, tag: &str| provider.serve_snapshot(query, Some(tag), false).status;
    assert_eq!(status(Some("country=thailand"), &etag), 304);
    assert_eq!(status(Some("country=thailand"), &format!("\"x\", W/{etag}")), 304);
    assert_eq!(status(Some("country=laos"), &etag), 200);
    let delivered = provider.feature_snapshot(None, true).unwrap().etag();
    assert_eq!(status(None, &delivered), 200);

    let nested = open_feature::EvaluationContextFieldValue::Struct(Arc::new(1));
    let invalid = EvaluationContext::default().with_custom_field("shop", nested);
    assert!(matches!(
        provider.feature_snapshot(Some(&invalid), false),
        Err(SnapshotError::InvalidContext(_))
    ));
}

#[tokio::test]
async fn refuses_to_serve_features_it_does_not_have() {
    let server = Server::start(|_| Answer::features(dish())).await;
    let once = |key| edge(&server, key).poll_interval(Duration::ZERO);
    let unready = once(CLIENT_KEY).build().unwrap();
    assert_eq!(unready.serve_snapshot(None, None, false).status, 503);
    let own_context = initialised(once(SERVER_KEY)).await;
    assert_eq!(own_context.serve_snapshot(None, None, false).status, 503);
    assert_eq!(own_context.feature_snapshot(None, false), Err(SnapshotError::NotReady));
}

/// A server that serves its provider's features, as an application would.
async fn application(provider: FeatureHubProvider, include_strategies: bool) -> Server {
    Server::start(move |asked| {
        let response =
            provider.serve_snapshot(Some(&asked.query), asked.header("if-none-match"), include_strategies);
        response
            .headers
            .iter()
            .fold(Answer::text(response.body), |answer, (name, value)| answer.header(name, value))
            .with_status(response.status)
    })
    .await
}

#[tokio::test]
async fn a_provider_reads_another_servers_snapshots() {
    let (_edge, upstream) = serving().await;
    let context = EvaluationContext::default().with_custom_field("country", "thailand");
    for send_context in [true, false] {
        let server = application(upstream.clone(), !send_context).await;
        // a query makes the server evaluate, so a client that does that itself must not have one
        let query = if send_context { "?app=kwong" } else { "" };
        let builder = builder().features_url(format!("{}/api/features{query}", server.url));
        let provider = initialised(builder.send_context(send_context).poll_interval(millis(40))).await;
        let details = provider.resolve_string_value("dish", &context).await.unwrap();
        assert_eq!((details.value.as_str(), details.variant.as_deref()), ("som tam", Some("isaan")));

        let count = server.count();
        let asked = server.wait_for(count + 2).await;
        let last = asked.last().unwrap();
        assert_eq!(last.query, if send_context { "app=kwong&country=thailand" } else { "" });
        assert!(last.header("if-none-match").is_some());
        assert_eq!(last.header("accept"), Some("application/json"));
        let first_for_context = asked.iter().find(|asked| asked.query == last.query).unwrap();
        assert!(first_for_context.header("if-none-match").is_none());
        // a server that serves one context's features cannot serve them on
        assert_eq!(provider.serve_snapshot(None, None, false).status, if send_context { 503 } else { 200 });
    }
}

#[tokio::test]
async fn the_snapshot_client_retries_429_but_not_other_rejections() {
    let statuses = Arc::new(Mutex::new(vec![408, 304, 200, 429, 500]));
    let script = statuses.clone();
    let server = Server::start(move |_| match script.lock().unwrap().pop() {
        Some(200) => Answer::text(dish().to_string()),
        Some(status) => Answer::status(status),
        None => Answer::text("[]"),
    })
    .await;
    let builder = builder().features_url(format!("{}/features", server.url)).poll_interval(millis(30));
    let provider = initialised(builder).await;
    assert_eq!(server.count(), 3);
    assert_eq!(provider.repository().features().len(), 1);
    let repository = provider.repository().clone();
    eventually("the rejection", || repository.is_connection_failed()).await;
    tokio::time::sleep(millis(120)).await;
    assert_eq!(server.count(), 5);
    assert!(server.asked().iter().all(|asked| asked.header("if-none-match").is_none()), "there was no ETag");
    let missing = provider.resolve_string_value("tofu", &EvaluationContext::default()).await;
    assert_eq!(missing.unwrap_err().code, EvaluationErrorCode::FlagNotFound);
}

/// A 304 to a first request would leave the client with no features.
#[tokio::test]
async fn the_snapshot_client_never_sends_the_applications_own_etag() {
    for name in ["If-None-Match", "if-none-match"] {
        let server = Server::start(|asked| match asked.header("if-none-match") {
            Some("\"pinned\"") => Answer::status(304),
            _ => Answer::text(json!({"features": dish()}).to_string()).header("etag", "\"kwong\""),
        })
        .await;
        let builder = builder().features_url(&server.url).header(name, "\"pinned\"").send_context(true);
        let provider = initialised(builder.poll_interval(millis(40))).await;
        assert!(provider.repository().status().has_features, "{name}");
        server.wait_for(2).await;
        provider.set_context(&EvaluationContext::default().with_custom_field("city", "isaan")).await.unwrap();
        let count = server.count();
        let asked = server.wait_for(count + 1).await;
        for (index, asked_for) in asked.iter().enumerate() {
            let first = index == 0 || asked[index - 1].query != asked_for.query;
            let expected = if first { None } else { Some("\"kwong\"") };
            assert_eq!(asked_for.header("if-none-match"), expected, "{name}, request {}", index + 1);
        }
    }
}

/// Snapshots are of the repository's features, so a store's copy from before a rename is not in them either.
#[tokio::test]
async fn a_stores_old_copy_is_not_in_a_snapshot() {
    let feature = |key: &str| FeatureState::new("1", key, 1, FeatureType::String).with_value("mango");
    for single in [false, true] {
        let provider = builder().store(LocalYamlStore::with_file("none.yaml")).build().unwrap();
        let repository = provider.repository();
        repository.set_features(vec![feature("always-wonder")], Source::FeatureHub);
        if single {
            repository.set_feature(feature("keep-silent"), Source::Store("juad"));
        } else {
            repository.set_features(vec![feature("keep-silent")], Source::Store("juad"));
        }
        let snapshot = serde_json::to_string(&provider.feature_snapshot(None, true).unwrap()).unwrap();
        assert!(snapshot.contains("always-wonder") && !snapshot.contains("keep-silent"), "{snapshot}");
    }
}
