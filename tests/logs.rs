//! Nothing logged, at any level, and no error or event has a URL's query, user and password, or an API key, nor the
//! user's context (featurehub-protocol.yaml `featurehub_edge.request_url.in_logs`). In a program of its own, as there is
//! one logger for each.

use std::sync::Mutex;
use std::time::Duration;

use axum::http::{header, StatusCode};
use axum::response::IntoResponse;
use featurehub_openfeature::*;
use open_feature::provider::FeatureProvider;
use open_feature::EvaluationContext;

static HEARD: Mutex<Vec<String>> = Mutex::new(Vec::new());

struct Recorder;

impl log::Log for Recorder {
    fn enabled(&self, _: &log::Metadata) -> bool {
        true
    }

    fn log(&self, record: &log::Record) {
        hear(format!("{} {}: {}", record.level(), record.target(), record.args()));
    }

    fn flush(&self) {}
}

fn hear(text: String) {
    HEARD.lock().unwrap().push(text);
}

const USER: &str = "lingling";
const PASSWORD: &str = "always-wonder";
const QUERY: &str = "keep-silent";
const KEY: &str = "sirilak";
const CONTEXT: &str = "khon-kaen";

const FEATURE: &str = r#"{"id":"1","key":"dish","version":1,"type":"STRING","value":"tofu"}"#;

/// Answers with a status, and this in place of a feature. `URL` is the request's own, as an error page can have.
async fn serve(status: u16, feature: &'static str) -> String {
    let answer = move |request: axum::extract::Request| async move {
        let feature = feature.replace(
            "URL",
            &format!("{} {:?}", request.uri(), request.headers().get("x-featurehub")).replace('"', ""),
        );
        let status = StatusCode::from_u16(status).unwrap();
        if feature.starts_with("GET") {
            return (
                status,
                [(header::CONTENT_TYPE, "text/event-stream")],
                format!("event: features\ndata: {feature}\n\n{feature}"),
            )
                .into_response();
        }
        if request.uri().path().contains("/features/") {
            let events = format!("event: features\ndata: [{feature}]\n\nevent: bye\ndata: {{}}\n\n");
            (status, [(header::CONTENT_TYPE, "text/event-stream")], events).into_response()
        } else if request.uri().path().starts_with("/own") {
            (status, format!("[{feature}]")).into_response()
        } else {
            (status, format!(r#"[{{"id":"kwong","features":[{feature}]}}]"#)).into_response()
        }
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move { axum::serve(listener, axum::Router::new().fallback(answer)).await });
    address
}

/// Answers with a status whose text, and whose Content-Type, are the request's own URL and context: axum has its own
/// text for each status, so this writes the answer itself (conformance `errors-in-logs`).
async fn echo(status: u16) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                let (mut request, mut buffer) = (Vec::new(), [0; 4096]);
                while !request.windows(4).any(|end| end == b"\r\n\r\n") {
                    match socket.read(&mut buffer).await {
                        Ok(read) if read > 0 => request.extend_from_slice(&buffer[..read]),
                        _ => return,
                    }
                }
                let request = String::from_utf8_lossy(&request).into_owned();
                let context =
                    request.lines().find(|line| line.starts_with("x-featurehub")).unwrap_or_default();
                let said = format!("{} {context}", request.lines().next().unwrap_or_default());
                let head = format!("HTTP/1.1 {status} {said}\r\ncontent-type: {said}");
                let answer = format!("{head}\r\ncontent-length: 0\r\nconnection: close\r\n\r\n");
                let _ = socket.write_all(answer.as_bytes()).await;
            });
        }
    });
    address
}

async fn use_provider(builder: FeatureHubProviderBuilder) {
    let policy = ReconnectPolicy { max_attempts: Some(2), max_delay: Duration::ZERO, ..Default::default() };
    let builder = builder.reconnect_policy(policy).wait_for_ready(Duration::from_millis(600));
    let mut provider = match builder.build() {
        Ok(provider) => provider,
        Err(error) => return hear(format!("{error} {error:?}")),
    };
    let mut events = provider.events();
    let context = EvaluationContext::default().with_targeting_key(CONTEXT);
    provider.initialize(&context).await;
    if let Err(error) = provider.resolve_string_value("dish", &context).await {
        hear(format!("{error:?}"));
    }
    let moved = context.with_custom_field("city", CONTEXT);
    if let Err(error) = provider.set_context(&moved).await {
        hear(format!("{error:?}"));
    }
    while let Ok(event) = events.try_recv() {
        // the keys of the flags that changed are the answer's own, whatever they are, and not a message
        if !matches!(event, ProviderEvent::ConfigurationChanged { .. }) {
            hear(format!("{event:?}"));
        }
    }
}

const SECRETS: [&str; 5] = [USER, PASSWORD, QUERY, KEY, CONTEXT];
/// Set where the test runs itself, to see what libraries print.
const INNER: &str = "FEATUREHUB_LOGS_TEST_INNER";

#[tokio::test(flavor = "multi_thread")]
async fn nothing_logged_or_reported_has_a_secret() {
    if std::env::var_os(INNER).is_none() {
        let mut itself = std::process::Command::new(std::env::current_exe().unwrap());
        itself.args(["--exact", "nothing_logged_or_reported_has_a_secret", "--nocapture"]);
        let output = itself.env(INNER, "1").output().unwrap();
        let text = |bytes: &[u8]| String::from_utf8_lossy(bytes).into_owned();
        let printed = format!("{}{}", text(&output.stdout), text(&output.stderr));
        assert!(output.status.success() && printed.contains("1 passed"), "{printed}");
        let lowercase = printed.to_lowercase(); // as parsers write host names
        assert!(!SECRETS.iter().any(|secret| lowercase.contains(secret)), "printed: {printed}");
        return;
    }
    log::set_logger(&Recorder).unwrap();
    log::set_max_level(log::LevelFilter::Trace);

    let mut hosts = Vec::new();
    for status in [200, 403, 503] {
        hosts.push(serve(status, FEATURE).await);
    }
    for page in [
        "GET URL",
        r#""URL""#,
        r#"{"id":"URL","key":"dish","version":1,"type":"STRING","value":"tofu"}"#,
        r#"{"id":"1","key":"URL","version":1,"type":"STRING","value":"tofu"}"#,
        r#"{"id":"1","key":"dish","version":1,"type":"STRING","value":"URL"}"#,
        r#"{"id":"1","key":"dish","version":1,"type":"STRING","value":"tofu","l":"URL"}"#,
        r#"{"key":"URL","version":1,"type":"STRING","value":"tofu","l":false}"#,
        r#"{"id":"1","version":1,"type":"STRING","value":"URL","l":false}"#,
        r#"{"id":"1","key":"URL","type":"STRING","value":"tofu","l":false}"#,
        r#"{"id":"1","key":"URL","version":1,"value":"tofu","l":false}"#,
        r#"{"id":"1","key":"URL","version":1,"type":"STRING","l":false}"#,
        r#"{"id":"1","key":"dish","version":"URL","type":"STRING"}"#,
        r#"{"id":"1","key":"dish","version":1,"type":"URL"}"#,
        r#"{"id":"1","key":"dish","version":1,"type":"STRING","strategies":"URL"}"#,
    ] {
        hosts.push(serve(200, page).await);
    }
    for status in [200, 403, 500, 503, 599] {
        hosts.push(echo(status).await);
    }
    hosts.push("127.0.0.1:1".to_owned()); // nothing listens there
    hosts.push("[orm".to_owned()); // not a URL
    let mut hosts: Vec<_> = hosts.iter().map(|host| format!("http://{USER}:{PASSWORD}@{host}")).collect();
    // mistyped, but URLs all the same: one that answers, one that rejects and one that nothing listens at
    for host in [serve(200, "GET URL").await, serve(403, FEATURE).await, "127.0.0.1:1".to_owned()] {
        hosts.push(format!("http:/{USER}:{PASSWORD}@{host}"));
        hosts.push(format!("http:{USER}:{PASSWORD}@{host}"));
        // a password with a / in it: the user is read as the host, and the rest is the path
        for end in ["@", "?kwong@", "#kwong@", "%40"] {
            hosts.push(format!("http://{host}/{PASSWORD}{end}edge.example.com"));
        }
    }
    let api_key = format!("default/isaan/{KEY}");
    let api_key = api_key.as_str();
    let uses = hosts.iter().map(|host| async move {
        let url = |path: &str| format!("{host}{path}?token={QUERY}");
        let edge = |mode| {
            let builder = FeatureHubProvider::builder().host(url("")).api_key(api_key).mode(mode);
            if mode == ConnectMode::Streaming {
                builder
            } else {
                builder.poll_interval(Duration::ZERO)
            }
        };
        let own = FeatureHubProvider::builder().features_url(url("/own")).send_context(true);
        let update = async {
            match FeatureUpdater::new(&url(""), api_key) {
                Ok(updater) => {
                    hear(format!("{updater:?} {updater:#?}")); // as in an application's own error that holds it
                    hear(format!("{:?}", updater.update("dish", &FeatureUpdate::value("tofu")).await))
                }
                Err(error) => hear(format!("{error} {error:?}")),
            }
        };
        tokio::join!(
            use_provider(edge(ConnectMode::Streaming)),
            use_provider(edge(ConnectMode::ActivePolling)),
            use_provider(edge(ConnectMode::PassivePolling)),
            use_provider(own.poll_interval(Duration::ZERO)),
            update
        );
    });
    futures_util::future::join_all(uses).await;

    // hosts that are not URLs, or not the ones they look like (conformance `urls-in-logs`)
    for host in [
        "edge.example.com".to_owned(),
        format!("edge.example.com/{PASSWORD}?token={QUERY}"),
        format!("{USER}:{PASSWORD}@edge.example.com"),
        format!("{USER}:{PASSWORD}@edge.example.com/path?token={QUERY}"),
        format!("//{USER}:{PASSWORD}@edge.example.com"),
        // host names with a % in them, which a parser decodes: the last is a name that it takes
        format!("http://{PASSWORD}%40edge.example.com/"),
        format!("http://{PASSWORD}%2Fx/"),
        format!("http://{PASSWORD}%25x/"),
        format!("http://{PASSWORD}%C3%A9/"),
        // any number and mix of slashes
        format!("http:///{PASSWORD}%61x/"),
        format!("https:///{USER}@{PASSWORD}%C3%A9"),
        format!("http:/\\{PASSWORD}%61x/"),
        format!("http:{PASSWORD}%61x/"),
        format!("http:/{PASSWORD}%61x/"),
        format!("http://\\/{PASSWORD}%61x/"),
        format!("http:\\/{PASSWORD}%61x/"),
        format!("///{PASSWORD}%61x/"),
        format!("/\\{PASSWORD}%61x/"),
        format!("\\/{PASSWORD}%61x/"),
        format!("{PASSWORD}%40edge.example.com/"),
        format!("{PASSWORD}%2Fx/"),
        format!("{PASSWORD}%25x/"),
        format!("{PASSWORD}%C3%A9/"),
        format!("//{PASSWORD}/path"),
        format!("{USER}://{PASSWORD}/path"),
        format!("{USER}:{PASSWORD}/path"),
        format!("{USER}:{PASSWORD}"),
        format!("http://{USER}:{PASSWORD}/path?token={QUERY}"), // the password is read as the port
        format!("http://{USER}:{PASSWORD}"),
        format!("http://{USER}:{PASSWORD}@"),
    ] {
        let builder = || FeatureHubProvider::builder().wait_for_ready(Duration::from_millis(600));
        for (what, built) in [
            ("host", builder().host(&host).api_key(api_key).build()),
            ("features URL", builder().features_url(&host).send_context(true).build()),
        ] {
            let error = built.err().unwrap_or_else(|| panic!("a {what} that is not a URL was accepted"));
            hear(format!("{error} {error:?} {error:#?}"));
            let mut cause = std::error::Error::source(&error);
            while let Some(error) = cause {
                hear(format!("{error} {error:?}"));
                cause = error.source();
            }
        }
        let error = FeatureUpdater::new(&host, api_key).expect_err("the updater accepted it");
        hear(format!("{error} {error:?} {error:#?}"));
    }

    // a parser's message can quote the file
    let file = std::env::temp_dir().join(format!("featurehub-logs-{}.yaml", std::process::id()));
    for text in [
        format!("flagValues:\n  dish: *{PASSWORD}\n"),
        format!("flagValues:\n  {PASSWORD}: 1\n  {PASSWORD}: 2\n"),
        format!("flagValues:\n  dish: \"{PASSWORD}\n"),
        format!("flagValues:\n  dish: !{PASSWORD}!{QUERY} 1\n"),
        format!("flagValues: {PASSWORD}\n"),
        format!("{PASSWORD}\n"),
        format!("%{PASSWORD} 1\n---\nflagValues:\n  dish: tofu\n"),
    ] {
        std::fs::write(&file, text).unwrap();
        let yaml = FeatureHubProvider::builder().store(LocalYamlStore::with_file(&file));
        use_provider(yaml.interceptor(LocalYamlInterceptor::with_file(&file))).await;
    }
    std::fs::remove_file(&file).unwrap();

    let heard = HEARD.lock().unwrap().clone();
    for expected in [
        "could not fetch",
        "the stream failed",
        "Failed(",
        "invalid JSON",
        "invalid feature",
        "not an http or https URL",
        "not an event stream",
        "answered 503",
        "answered 500",
        "not valid YAML at line 2",
        "no flagValues map",
    ] {
        assert!(heard.iter().any(|line| line.contains(expected)), "nothing said {expected:?}");
    }
    let leaks: Vec<_> = heard
        .iter()
        .filter(|line| SECRETS.iter().any(|secret| line.to_lowercase().contains(secret)))
        .collect();
    assert!(leaks.is_empty(), "{} of {}: {leaks:#?}", leaks.len(), heard.len());
}
