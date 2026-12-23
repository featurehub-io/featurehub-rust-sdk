//! Every request's URL, as it is on the wire: a CDN keys on it, so every SDK sends the same (featurehub-protocol.yaml
//! `featurehub_edge.request_url` and feature-snapshot-protocol.yaml `client.request.url_construction`).

use std::time::Duration;

use open_feature::provider::FeatureProvider;
use open_feature::EvaluationContext;
use serde_json::Value;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;

use super::server::builder;
use crate::context::FeatureContext;
use crate::repository::SourceContext;
use crate::transport::snapshot::url_for;
use crate::{list, ConnectMode, FeatureHubProviderBuilder, FeatureUpdate, FeatureUpdater};

const EDGE: &str = "https://edge.example.com";
const APP: &str = "https://my.app";

/// Takes one request, rejects it, and gives its method, target and `x-featurehub` header as they were sent.
async fn asked(listener: &TcpListener) -> (String, String, Option<String>) {
    let (mut socket, _) = listener.accept().await.unwrap();
    let mut lines = BufReader::new(&mut socket).lines();
    let request = lines.next_line().await.unwrap().unwrap();
    let mut header = None;
    while let Some(line) = lines.next_line().await.unwrap().filter(|line| !line.is_empty()) {
        if let Some((_, value)) = line.split_once(": ").filter(|(name, _)| *name == "x-featurehub") {
            header = Some(value.to_owned());
        }
    }
    let answer = b"HTTP/1.1 403 Forbidden\r\ncontent-length: 0\r\nconnection: close\r\n\r\n";
    socket.write_all(answer).await.unwrap();
    let mut parts = request.split(' ').map(String::from);
    (parts.next().unwrap(), parts.next().unwrap(), header)
}

/// What a provider asks for when it is initialised with a context.
async fn asked_by(
    listener: &TcpListener,
    builder: FeatureHubProviderBuilder,
    context: &EvaluationContext,
) -> (String, String, Option<String>) {
    let mut provider = builder.build().unwrap();
    tokio::join!(asked(listener), provider.initialize(context)).0
}

fn context_of(entry: &Value) -> EvaluationContext {
    entry["context"].as_object().unwrap().iter().fold(
        EvaluationContext::default(),
        |context, (name, values)| {
            let values: Vec<_> =
                values.as_array().unwrap().iter().map(|value| value.as_str().unwrap()).collect();
            match name.as_str() {
                "userkey" => context.with_targeting_key(values[0]),
                _ => context.with_custom_field(name, list(values)),
            }
        },
    )
}

#[tokio::test]
async fn every_request_has_the_url_that_every_sdk_sends() {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/request_urls.json");
    let fixture: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let here = format!("http://{}", listener.local_addr().unwrap());
    // for hosts other than EDGE: it is asked for the whole URL
    let proxy = reqwest::Proxy::http(&here).unwrap();
    let through_proxy = reqwest::Client::builder().proxy(proxy).build().unwrap();
    let mut wrong = Vec::new();
    let mut compared = 0;
    let mut check = |entry: &Value, method: &str, url: &str, origin: &str, header: Option<&str>, sent| {
        let expected =
            (method.to_owned(), url.strip_prefix(origin).unwrap_or(url).to_owned(), header.map(String::from));
        compared += 1;
        if sent != expected {
            wrong.push(format!("{} {method}\n  sent     {sent:?}\n  expected {expected:?}", entry["name"]));
        }
    };

    for entry in fixture["edge"].as_array().unwrap() {
        let keys = entry["api_keys"].as_array().unwrap();
        let [key] = keys.as_slice() else { continue }; // this SDK takes one
        let (key, context) = (key.as_str().unwrap(), context_of(entry));
        let host = entry["host"].as_str().unwrap().replace(EDGE, &here);
        let text = |name: &str| entry[name].as_str().unwrap();
        let header = entry["x_featurehub"].as_str();
        let direct = host.starts_with(&here);
        let edge = || {
            let edge = builder().host(&host).api_key(key);
            if direct {
                edge
            } else {
                edge.http_client(through_proxy.clone())
            }
        };

        let sent = asked_by(&listener, edge().poll_interval(Duration::ZERO), &context).await;
        check(entry, "GET", text("poll"), EDGE, header, sent);
        let sent = asked_by(&listener, edge().mode(ConnectMode::Streaming), &context).await;
        check(entry, "GET", text("stream"), EDGE, header, sent);
        let (mut updater, update) = (FeatureUpdater::new(&host, key).unwrap(), FeatureUpdate::lock());
        if !direct {
            updater = updater.with_http_client(through_proxy.clone());
        }
        let (sent, _) = tokio::join!(asked(&listener), updater.update(text("feature_key"), &update));
        check(entry, "PUT", text("update"), EDGE, None, sent);
    }
    for entry in fixture["snapshot"].as_array().unwrap() {
        let url = entry["url"].as_str().unwrap().replace(APP, &here);
        let snapshots = builder().features_url(url).send_context(true).poll_interval(Duration::ZERO);
        let (context, request) = (context_of(entry), entry["request"].as_str().unwrap());
        let sent = asked_by(&listener, snapshots, &context).await;
        check(entry, "GET", request, APP, None, sent);
        let attributes = FeatureContext::from_open_feature(&context).unwrap().wire();
        let context = SourceContext { attributes, ..Default::default() };
        // as the SDK builds it, leaving nothing to the HTTP library
        let built = ("built".into(), url_for(entry["url"].as_str().unwrap(), &context), None);
        check(entry, "built", request, "", None, built);
    }
    assert!(wrong.is_empty(), "{} of {compared} are wrong:\n{}", wrong.len(), wrong.join("\n"));
    assert_eq!(compared, 34 * 3 + 10 * 2);
}
