//! The todo-server end-to-end tests that every FeatureHub SDK shares (featurehub-sdk-docs specs/todo-server-tests.yaml).
//!
//! They change features in FeatureHub with this SDK's updater, watch for each change with its provider, and check that
//! a running todo server, in any language, picks it up. They need a FeatureHub, so are ignored by default:
//!
//! ```sh
//! FEATUREHUB_EDGE_URL=http://localhost:8085 FEATUREHUB_CLIENT_API_KEY=... \
//!     cargo test --test todo_server -- --ignored --test-threads=1 --nocapture
//! ```
//!
//! `APP_SERVER_URL` is the todo server (`http://localhost:8099` by default). `FEATUREHUB_CONNECT_INTERVAL` is the
//! interval it polls at, if it does: the tests then poll too. With `FEATUREHUB_SNAPSHOT_URL`, the todo server's
//! `/features`, the tests read their features from there.

use std::sync::Arc;
use std::time::{Duration, Instant};

use featurehub_openfeature::{
    reqwest, FeatureHubProvider, FeatureState, FeatureType, FeatureUpdate, FeatureUpdater, UpdateOutcome,
};
use open_feature::provider::FeatureProvider;
use open_feature::EvaluationContext;
use serde_json::{json, Value};
use tokio::time::sleep;

const UPPERCASE: &str = "FEATURE_TITLE_TO_UPPERCASE";
const STRING: &str = "FEATURE_STRING";
const NUMBER: &str = "FEATURE_NUMBER";
const JSON: &str = "FEATURE_JSON";

struct Harness {
    updater: FeatureUpdater,
    provider: FeatureHubProvider,
    http: reqwest::Client,
    todo_server: String,
    /// How long a change may take to reach the provider.
    patience: Duration,
}

fn variable(name: &str) -> Option<String> {
    std::env::var(name).ok().map(|value| value.trim().to_owned()).filter(|value| !value.is_empty())
}

/// A duration such as `5s` or `500ms`: enough of the format for a test's own setting.
fn duration(text: &str) -> Duration {
    let (number, unit) = text.split_at(text.find(char::is_alphabetic).expect("a duration needs a unit"));
    let unit = match unit {
        "ms" => 0.001,
        "s" => 1.0,
        "m" => 60.0,
        _ => panic!("{text} is not a duration"),
    };
    Duration::from_secs_f64(number.parse::<f64>().unwrap() * unit)
}

impl Harness {
    async fn start() -> Self {
        let _ = env_logger::builder().is_test(true).try_init();
        let host = variable("FEATUREHUB_EDGE_URL").expect("set FEATUREHUB_EDGE_URL");
        let api_key = variable("FEATUREHUB_CLIENT_API_KEY").expect("set FEATUREHUB_CLIENT_API_KEY");
        let interval = variable("FEATUREHUB_CONNECT_INTERVAL").map(|text| duration(&text));

        let mut builder = FeatureHubProvider::builder().wait_for_ready(Duration::from_secs(30));
        let grace = Duration::from_secs(4);
        let patience = if let Some(url) = variable("FEATUREHUB_SNAPSHOT_URL") {
            let own_interval = interval.unwrap_or(Duration::from_secs(5));
            builder = builder.features_url(url).poll_interval(own_interval);
            interval.unwrap_or_default() + own_interval + grace
        } else {
            interval.map_or(Duration::from_secs(7), |interval| interval + grace)
        };
        let mut provider = builder.build().unwrap();
        provider.initialize(&EvaluationContext::default()).await;
        assert!(!provider.repository().features().is_empty(), "the tests got no features from FeatureHub");

        let todo_server = variable("APP_SERVER_URL").unwrap_or_else(|| "http://localhost:8099".into());
        Self {
            updater: FeatureUpdater::new(&host, &api_key).unwrap(),
            provider,
            http: reqwest::Client::new(),
            todo_server: todo_server.trim_end_matches('/').to_owned(),
            patience,
        }
    }

    fn feature(&self, key: &str) -> Arc<FeatureState> {
        self.provider.repository().feature(key).unwrap_or_else(|| panic!("there is no {key}"))
    }

    /// Unlocks a feature and sets its value (or clears it, for null), then waits for the change to arrive.
    async fn set(&self, key: &str, value: &Value) {
        let update =
            if value.is_null() { FeatureUpdate::clear() } else { FeatureUpdate::value(value.clone()) };
        let result = self.updater.update(key, &update.with_lock(false)).await;
        assert!(result.is_success(), "setting {key} to {value}: {result:?}");
        self.wait_until(&format!("{key} to be unlocked and {value}"), || {
            let feature = self.feature(key);
            !feature.locked && same_value(&feature, value)
        })
        .await;
    }

    /// Locks a feature. An update that races another can be lost, so it is sent again if it does not arrive.
    async fn lock(&self, key: &str) {
        for _ in 0..3 {
            let result = self.updater.update(key, &FeatureUpdate::lock()).await;
            assert!(result.is_success(), "locking {key}: {result:?}");
            if self.arrives(|| self.feature(key).locked).await {
                return;
            }
        }
        panic!("{key} was never locked");
    }

    async fn arrives(&self, condition: impl Fn() -> bool) -> bool {
        let deadline = Instant::now() + self.patience;
        while !condition() {
            if Instant::now() > deadline {
                return false;
            }
            sleep(Duration::from_millis(100)).await;
        }
        true
    }

    async fn wait_until(&self, what: &str, condition: impl Fn() -> bool) {
        assert!(self.arrives(condition).await, "waited {:?} for {what}", self.patience);
    }

    async fn wait_for_todo_server(&self) {
        let url = format!("{}/health/readiness", self.todo_server);
        for _ in 0..60 {
            if self.http.get(&url).send().await.is_ok_and(|response| response.status() == 200) {
                return;
            }
            sleep(Duration::from_secs(1)).await;
        }
        panic!("the todo server at {} did not become ready", self.todo_server);
    }

    /// Starts a new list for a user, with one todo.
    async fn add(&self, user: &str, title: &str) {
        let url = format!("{}/todo/{user}", self.todo_server);
        self.http.delete(&url).send().await.unwrap().error_for_status().unwrap();
        let todo = json!({"id": "1", "title": title}).to_string();
        let request = self.http.post(&url).header("content-type", "application/json").body(todo);
        request.send().await.unwrap().error_for_status().unwrap();
    }

    async fn list_contains(&self, user: &str, title: &str) {
        let mut titles = Vec::new();
        for _ in 0..20 {
            let response = self.http.get(format!("{}/todo/{user}", self.todo_server)).send().await.unwrap();
            let todos: Vec<Value> = serde_json::from_str(&response.text().await.unwrap()).unwrap();
            titles = todos.iter().map(|todo| todo["title"].as_str().unwrap().to_owned()).collect();
            if titles.iter().any(|found| found == title) {
                return;
            }
            sleep(Duration::from_secs(1)).await;
        }
        panic!("the list should contain \"{title}\", but has {titles:?}");
    }
}

fn same_value(feature: &FeatureState, expected: &Value) -> bool {
    let parsed = |value: &Value| value.as_str().and_then(|text| serde_json::from_str::<Value>(text).ok());
    match feature.feature_type {
        FeatureType::Json => parsed(&feature.value) == parsed(expected),
        FeatureType::Number => feature.value.as_f64() == expected.as_f64(),
        _ => feature.value == *expected,
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a FeatureHub and a todo server"]
async fn todo_api() {
    let harness = Harness::start().await;
    harness.wait_for_todo_server().await;
    let off = json!(false);
    for (id, key, value, title, expected) in [
        ("boolean-on", UPPERCASE, json!(true), "Buy eggs", "BUY EGGS"),
        ("boolean-off", UPPERCASE, json!(false), "Buy eggs", "Buy eggs"),
        ("string-milk", STRING, json!("milk"), "buy", "buy milk"),
        ("string-bread", STRING, json!("bread"), "buy", "buy bread"),
        ("string-multiple-words", STRING, json!("foo bar baz"), "buy", "buy foo bar baz"),
        ("string-empty", STRING, json!(""), "buy", "buy "),
        ("string-not-set", STRING, Value::Null, "buy", "buy"),
        ("number-one", NUMBER, json!(1), "pay", "pay 1"),
        ("number-decimal", NUMBER, json!(507598.258978), "pay", "pay 507598.258978"),
        ("number-zero", NUMBER, json!(0), "pay", "pay 0"),
        ("number-negative", NUMBER, json!(-16746.43), "pay", "pay -16746.43"),
        ("number-not-set", NUMBER, Value::Null, "pay", "pay"),
        ("json-bar", JSON, json!(r#"{"foo":"bar"}"#), "find", "find bar"),
        ("json-baz", JSON, json!(r#"{"foo":"baz"}"#), "find", "find baz"),
        ("json-not-set", JSON, Value::Null, "find", "find"),
    ] {
        println!("{id}");
        if key != UPPERCASE {
            harness.set(UPPERCASE, &off).await;
        }
        harness.set(key, &value).await;
        let user = format!("ormkorn-{id}");
        harness.add(&user, title).await;
        harness.list_contains(&user, expected).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a FeatureHub"]
async fn featurehub_only() {
    let harness = Harness::start().await;
    let off = json!(false);
    for (id, key, value, other) in [
        ("boolean-lock", UPPERCASE, json!(true), json!(false)),
        ("number-lock", NUMBER, json!(26), json!(35)),
        ("string-lock", STRING, json!("ugg-boots"), json!("run")),
    ] {
        println!("{id}");
        harness.set(UPPERCASE, &off).await;
        harness.set(key, &value).await;
        harness.lock(key).await;
        let result = harness.updater.update(key, &FeatureUpdate::value(other)).await;
        assert_eq!(result.outcome, UpdateOutcome::NotPossible, "{id}: {result:?}");
        let feature = harness.feature(key);
        assert!(feature.locked && same_value(&feature, &value), "{id}: {feature:?}");
    }
    for (id, key) in [
        ("boolean-rejects-string", UPPERCASE),
        ("number-rejects-string", NUMBER),
        ("json-rejects-non-json", JSON),
    ] {
        println!("{id}");
        harness.set(UPPERCASE, &off).await;
        let result = harness.updater.update(key, &FeatureUpdate::value("foo").with_lock(false)).await;
        assert_eq!(result.outcome, UpdateOutcome::Invalid, "{id}: {result:?}");
    }
}
