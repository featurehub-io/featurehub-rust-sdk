//! An application's logger may use the provider: the SDK holds no lock that it needs (featurehub-protocol.yaml
//! `repository.connection_events.loggers`). It is on its own, as there is one logger in a process.

use std::sync::{mpsc, Mutex, OnceLock};
use std::time::Duration;

use featurehub_openfeature::{ConnectMode, FeatureHubProvider};
use open_feature::provider::FeatureProvider;
use open_feature::EvaluationContext;

static PROVIDER: Mutex<Option<FeatureHubProvider>> = Mutex::new(None);
static LOGGED: OnceLock<Mutex<mpsc::Sender<String>>> = OnceLock::new();

struct UsesTheProvider;

impl log::Log for UsesTheProvider {
    fn enabled(&self, _: &log::Metadata) -> bool {
        true
    }

    fn log(&self, record: &log::Record) {
        if !record.target().starts_with("featurehub_openfeature") {
            return;
        }
        let provider = PROVIDER.lock().unwrap().clone();
        if let Some(provider) = provider {
            let _ = provider.repository().readiness();
            provider.track("logged", &EvaluationContext::default(), &Default::default());
            // it cannot wait here, but it gets as far as whether a poll is due
            let context = EvaluationContext::default();
            let _ = futures_util::FutureExt::now_or_never(provider.resolve_string_value("dish", &context));
            LOGGED.get().unwrap().lock().unwrap().send(record.args().to_string()).unwrap();
        }
    }

    fn flush(&self) {}
}

#[test]
fn a_logger_may_use_the_provider() {
    let (give, logged) = mpsc::channel();
    LOGGED.set(Mutex::new(give)).unwrap();
    log::set_logger(&UsesTheProvider).unwrap();
    log::set_max_level(log::LevelFilter::Trace);

    let (done, finished) = mpsc::channel();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            // nothing listens there, so the request fails, and the provider is not ready in time
            let mut provider = FeatureHubProvider::builder()
                .host("http://127.0.0.1:1")
                .api_key("default/ling/orm*kwong")
                .mode(ConnectMode::PassivePolling)
                .poll_interval(Duration::from_secs(60))
                .wait_for_ready(Duration::from_millis(300))
                .build()
                .unwrap();
            *PROVIDER.lock().unwrap() = Some(provider.clone());
            provider.initialize(&EvaluationContext::default()).await;
            provider.repository().mark_environment_stale();
        });
        done.send(()).unwrap();
    });
    let finished = finished.recv_timeout(Duration::from_secs(10));
    let logged: Vec<_> = logged.try_iter().collect();
    assert!(finished.is_ok(), "it hangs after {logged:#?}");
    for expected in ["could not fetch the features", "did not become ready", "environment is stale"] {
        assert!(logged.iter().any(|text| text.contains(expected)), "{expected}: {logged:#?}");
    }
}
