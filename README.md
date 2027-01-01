FeatureHub Rust SDK
===================

A Rust SDK for [FeatureHub](https://featurehub.io), as an [OpenFeature](https://openfeature.dev) provider. Register it
with the [OpenFeature Rust SDK](https://github.com/open-feature/rust-sdk) and read features through an OpenFeature
client. OpenFeature is its only API for reading features.

* Streams features from FeatureHub, or polls for them
* Evaluates rollout strategies in your process, or has FeatureHub evaluate them
* Serves features to your own clients, and reads them from another of your servers
* Overrides values locally, from code or a YAML file
* Changes features, for tests and test tools

Getting started
---------------

```toml
[dependencies]
featurehub-openfeature = "0.1"
open-feature = "0.3"
tokio = { version = "1", features = ["full"] }
```

It needs Rust 1.88 or later, and a Tokio runtime.

```rust,no_run
use featurehub_openfeature::FeatureHubProvider;
use open_feature::{EvaluationContext, OpenFeature};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let provider = FeatureHubProvider::builder()
        .host("https://edge.example.com")
        .api_key("default/environment/key*secret")
        .build()?;

    let client = {
        let mut api = OpenFeature::singleton_mut().await;
        api.set_provider(provider.clone()).await; // connects, and waits for the first features
        api.create_client()
    };

    let user = EvaluationContext::default()
        .with_targeting_key("user-1")
        .with_custom_field("country", "new_zealand")
        .with_custom_field("plan", "gold");
    let dark = client.get_bool_value("dark-mode", Some(&user), None).await.unwrap_or(false);
    println!("dark mode: {dark}");
    Ok(())
}
```

`set_provider` waits up to 10 seconds (`wait_for_ready`) for features. OpenFeature's Rust SDK does not return an error
if they do not arrive: check `provider.repository().readiness()`, or listen to [events](#events). There are features to
use when it is `Readiness::Ready` or `Readiness::Stale`. The provider keeps trying in the background unless FeatureHub
rejected it.

The provider can be cloned, and its clones share one connection. Keep one, as above, for what OpenFeature's Rust SDK
has no API for yet: events, tracking and closing.

Which API key?
--------------

Use a **client-evaluated** key (one containing `*`) in a server that acts for many users. The provider holds the
rollout strategies and evaluates them for the context of each call, without a request.

A **server-evaluated** key is for **one user, one provider and one context, never more**. FeatureHub evaluates the
strategies, and the provider holds the features of that one context. It suits a batch process or a tool that acts for
one user. Never use it in a server that handles requests for many users: that needs a client-evaluated key, with a
context for each call.

That user's own attributes may change, such as their plan. Resolving a flag with the changed context, or calling
`provider.set_context` with it, fetches the features again, and every other call waits meanwhile, even if none had
arrived before. If they do not arrive within `wait_for_ready`, the result is a `ProviderNotReady` error.

If the attributes change again meanwhile, the second change waits for the first to end, and only then has its own
`wait_for_ready`. So reading a flag can take longer than `wait_for_ready`; initialising the provider cannot. Flags read
with the same attributes share one request and one wait. If newer attributes take over before a flag could be read, its
result is a `ProviderNotReady` error, and never the value for the newer ones.

The provider refuses any other user. **Give the user's targeting key each time you resolve a flag**: the first one is the
provider's user, and a context with a different one gets an `InvalidContext` error, without a request. A flag resolved
with no targeting key is for an anonymous user, so if that happens first, at startup say, the real user is refused
afterwards. Signing in or out is a change of user too. For another user, close the provider and create a new one.

You can give the same provider to OpenFeature again, such as under another name. OpenFeature then initialises it with
the global evaluation context, which need not have a targeting key if the provider is working: it makes no request, and
its user stays the same. Another user's key is refused with a `ProviderEvent::Error`, and flags still resolve for the
provider's own user. So is having no key if the provider never became ready but already has a user: give that user's key.

A provider that has been closed cannot be used or initialised again, by anyone: create a new one.

Reading features
----------------

| Feature type | Call                                      |
|--------------|-------------------------------------------|
| `BOOLEAN`    | `get_bool_value`                          |
| `STRING`     | `get_string_value`                        |
| `NUMBER`     | `get_int_value` or `get_float_value`      |
| `JSON`       | `get_struct_value`, for a JSON object     |

The `_details` calls also give the reason, the variant (the id of the rollout strategy that applied) and the flag
metadata: the feature's properties, `featureVersion` and `featureType`.

OpenFeature's Rust SDK returns errors, and you give your default with `unwrap_or`. The errors are:

| Error code                  | Meaning                                                                     |
|-----------------------------|-----------------------------------------------------------------------------|
| `FlagNotFound`              | FeatureHub has no such feature                                              |
| `TypeMismatch`              | The feature has another type, or its value cannot be converted              |
| `ParseError`                | A JSON feature's value is not valid JSON                                    |
| `InvalidContext`            | The context holds something other than strings, numbers, booleans, dates or lists of them |
| `InvalidContext`            | With a server-evaluated key, the context is another user's: that user needs a new provider |
| `ProviderNotReady`          | No features have arrived (for this context), or the provider is closed      |
| `General("DISABLED")`       | The feature exists, but **has no value set** (`featurehub_openfeature::DISABLED`) |
| `General("PROVIDER_FATAL")` | FeatureHub rejected the connection (`featurehub_openfeature::PROVIDER_FATAL`) |

A feature with no value is an error so that `unwrap_or` gives your default, rather than an empty string or zero.

### The evaluation context

The targeting key is FeatureHub's user key, which percentage rollouts use. `country`, `device`, `platform`, `session`
and `version` are the other well-known attributes. Any other name is a custom attribute.

OpenFeature's Rust SDK has no list type, so make a list attribute with `list`:

```rust
use featurehub_openfeature::list;
use open_feature::EvaluationContext;

let user = EvaluationContext::default()
    .with_targeting_key("user-1")
    .with_custom_field("groups", list(["beta", "staff"]));
```

Connecting
----------

The provider streams unless you choose otherwise:

```rust,no_run
use std::time::Duration;
use featurehub_openfeature::{ConnectMode, FeatureHubProvider};

# fn main() -> Result<(), featurehub_openfeature::ConfigError> {
let provider = FeatureHubProvider::builder()
    .host("https://edge.example.com")
    .api_key("default/environment/key*secret")
    .mode(ConnectMode::PassivePolling)
    .poll_interval(Duration::from_secs(30))
    .build()?;
# Ok(())
# }
```

* `Streaming` holds a connection open, and receives changes as they are made.
* `ActivePolling` asks every `poll_interval`. It is the default if you set an interval.
* `PassivePolling` asks when a flag is resolved and the features are older than `poll_interval`.

The interval must be at least 5 seconds, or zero to fetch the features once and never again. FeatureHub can set a
different interval for an environment.

With an interval of zero, nothing asks again by itself if that request fails. Initialise the provider again to
retry, or, with a server-evaluated key, call `provider.set_context` with the user's context.

`header` adds a header to every request, and `http_client` uses a `reqwest::Client` of your own, with a proxy for
instance. Do not set `x-featurehub`, `If-None-Match` or `Last-Event-ID` as default headers of that client: they belong
to the SDK, which cannot remove them from it. `reconnect_policy` sets how long streaming waits between attempts to
reconnect.

### Environment variables

These supply what you do not set in code:

| Variable                             | Setting                                                                |
|--------------------------------------|------------------------------------------------------------------------|
| `FEATUREHUB_EDGE_URL`                | The host                                                               |
| `FEATUREHUB_CLIENT_API_KEY`          | A client-evaluated API key                                             |
| `FEATUREHUB_SERVER_API_KEY`          | A server-evaluated API key (one user only), if the one above is not set |
| `FEATUREHUB_CONNECT_TYPE`            | `streaming`, `active` or `passive`                                     |
| `FEATUREHUB_CONNECT_INTERVAL`        | The poll interval                                                      |
| `FEATUREHUB_POLLING_REQ_TIMEOUT`     | How long a poll may take. No limit by default                          |
| `FEATUREHUB_SSE_CONNECT_TIMEOUT`     | How long opening a stream may take. No limit by default                |
| `FEATUREHUB_SSE_READ_TIMEOUT`        | How long a stream may be silent. `6m` by default; keep it over 5 minutes |
| `FEATUREHUB_SSE_INITIAL_RETRY_DELAY` | The first wait before reconnecting. `3s` by default                    |
| `FEATUREHUB_SSE_MAX_RETRY_DELAY`     | The longest wait before reconnecting. `5m` by default                  |
| `FEATUREHUB_SSE_BACKOFF_MULTIPLIER`  | How much each wait grows. `2` by default                               |
| `FEATUREHUB_LOCAL_YAML`              | The [YAML file](#local-values) of local values                         |

A duration is a number and a unit (`ms`, `s`, `m` or `h`), such as `30s` or `1.5m`, or `0`. With the first two or
three set, `FeatureHubProvider::builder().build()` is all you need.

Events
------

```rust,no_run
use featurehub_openfeature::{FeatureHubProvider, ProviderEvent};

# async fn example(provider: FeatureHubProvider) {
let mut events = provider.events(); // before set_provider, to receive them all
tokio::spawn(async move {
    while let Ok(event) = events.recv().await {
        match event {
            ProviderEvent::Ready => println!("features have arrived"),
            ProviderEvent::ConfigurationChanged { flags_changed } => println!("changed: {flags_changed:?}"),
            ProviderEvent::Stale => println!("no more updates will arrive"),
            ProviderEvent::Error { fatal, message } => println!("{message} (fatal: {fatal})"),
            _ => {}
        }
    }
});
# }
```

`Stale` means that FeatureHub rejected the API key after features had arrived, or that it no longer updates the
environment. Flags still resolve, from the last features. A lost connection that is being restored is not an event.

`provider.repository()` gives the features held and the state of the connection, and `subscribe` on it follows them in
more detail. Its `Readiness::Stale` means that there are features to use, though they may not be current. A subscriber can
be told `Stale` without being told `Ready` first, so code that waits for the first features must go on for either.
Subscribers are called one at a time, on a thread of their own where they may block: one may change the user's plan, say,
or resolve a flag, and wait for it.

Local values
------------

An interceptor overrides the values of features. It cannot make a flag that does not exist:

```rust
use featurehub_openfeature::{FeatureHubProvider, FeatureState};

let builder = FeatureHubProvider::builder()
    .interceptor(|feature: &FeatureState| (feature.key == "page-size").then(|| 50.into()));
```

It overrides locked features too: use `interceptor_respecting_locks` if it should not.

For development and tests, `LocalYamlStore` supplies flags from a YAML file without FeatureHub, and
`LocalYamlInterceptor` picks up edits to the file while you work:

```yaml
flagValues:
  dark-mode: true
  page-size: 20
  checkout-title: Pay now
  checkout-config: {currency: NZD}
```

```rust,no_run
use featurehub_openfeature::{FeatureHubProvider, LocalYamlInterceptor, LocalYamlStore};

# fn main() -> Result<(), featurehub_openfeature::ConfigError> {
let provider = FeatureHubProvider::builder()
    .store(LocalYamlStore::with_file("features.yaml"))
    .interceptor(LocalYamlInterceptor::with_file("features.yaml").watch_for_changes())
    .build()?;
# Ok(())
# }
```

A flag added to the file needs a restart. If FeatureHub is configured as well, its features replace the store's.

Serving features to your own clients
------------------------------------

A server with a client-evaluated key can serve its features to browsers, apps and other servers that use a FeatureHub
SDK. `serve_snapshot` answers a request, whichever web framework you use: pass it the query string, which is the
client's context, and the `If-None-Match` header, and send the status, headers and body it returns. The
[example](examples/todo-server.rs) does this with axum.

Its last argument, `include_strategies`, decides what a request **without** a query gets:

* `false`: features evaluated as for a user nothing is known about. No strategies are sent.
* `true`: features with their strategies, for clients that evaluate them themselves. This shows every rule and value,
  so only do it for clients you trust.

Another Rust server can read from yours with `features_url`. By default it evaluates strategies itself and sends no
context, so **your server must pass `true`**, or every feature will have its default value. If your server passes
`false`, set `send_context(true)`. As with a server-evaluated key, the provider is then for one user and one context,
never more.

```rust,no_run
use std::time::Duration;
use featurehub_openfeature::FeatureHubProvider;

# fn main() -> Result<(), featurehub_openfeature::ConfigError> {
let provider = FeatureHubProvider::builder()
    .features_url("https://my-server.example.com/features")
    .poll_interval(Duration::from_secs(30))
    .build()?;
# Ok(())
# }
```

Tracking
--------

`provider.track` records an event such as a purchase, and gives it to each `UsagePlugin` you add with `usage_plugin`,
to send to your analytics tool. Nothing is sent to FeatureHub.

```rust
use featurehub_openfeature::{FeatureHubProvider, UsageEvent, UsagePlugin};

struct Analytics;

impl UsagePlugin for Analytics {
    fn record(&self, event: &UsageEvent) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        println!("{} by {:?}: {:?}", event.name, event.user_key, event.additional_params);
        Ok(())
    }
}

let builder = FeatureHubProvider::builder().usage_plugin(Analytics);
```

Changing features
-----------------

`FeatureUpdater` changes a feature's value or lock, for tests and test tools. The API key's service account needs
permission to.

```rust,no_run
use featurehub_openfeature::{FeatureUpdate, FeatureUpdater, UpdateOutcome};

# async fn example() -> Result<(), featurehub_openfeature::ConfigError> {
let updater = FeatureUpdater::new("https://edge.example.com", "default/environment/key*secret")?;
let result = updater.update("page-size", &FeatureUpdate::unlock().and_value(50)).await;
if result.outcome == UpdateOutcome::Forbidden {
    println!("the service account cannot change values");
}
# Ok(())
# }
```

Extending it
------------

* `transport` replaces how features are fetched: implement `Transport` and fill the `FeatureRepository` it is given. Its
  features are FeatureHub's (`Source::FeatureHub`), and never a store's. If your source is sent the evaluation context,
  take a `receiver()` from the repository for each request, and fill it through that: it ignores features that arrive
  after the context has changed.
* `store` adds a `FeatureStore`, which supplies features from elsewhere and can keep a copy of those that arrive. If it
  keeps each context's features apart, load them through a `receiver()` too, `with_source` naming your store.

What it does not do
-------------------

* There are no Redis or Memcache stores, and so no read-only mode, which depends on them.
* It takes one API key, not several.
* It has no catch and release: updates apply as soon as they arrive.
* OpenFeature's Rust SDK has no provider events, tracking or shutdown, so these are methods of the provider. When a
  result is an error, that SDK carries no reason, variant or metadata.

Logging
-------

It logs with the [`log`](https://docs.rs/log) crate. Set up any logger, such as `env_logger`. A logger of your own may
use the provider, but must not wait for another thread that uses it. A slow one can delay a request or a retry.

The provider's own messages never have an API key, or a URL's password or query. If you give it an `http_client` of your
own, you are responsible for what that client logs, and for what an error report or trace can show of it. With reqwest's
`connection_verbose(true)`, for example, it logs everything sent and received at the `trace` level, including the API key
and the user's context.

Developing
----------

```sh
cargo test
cargo clippy --all-targets
cargo fmt --check
```

The [todo server](examples/todo-server.rs) is an example application:

```sh
FEATUREHUB_EDGE_URL=https://edge.example.com FEATUREHUB_CLIENT_API_KEY='default/environment/key*secret' \
    cargo run --example todo-server
```

The end-to-end tests that every FeatureHub SDK shares run against it and a real FeatureHub. They change features with
this SDK, and check that the todo server picks each change up:

```sh
FEATUREHUB_EDGE_URL=https://edge.example.com FEATUREHUB_CLIENT_API_KEY='default/environment/key*secret' \
    cargo test --test todo_server -- --ignored --test-threads=1 --nocapture
```

Only use an environment made for testing: they change its `FEATURE_TITLE_TO_UPPERCASE`, `FEATURE_STRING`,
`FEATURE_NUMBER` and `FEATURE_JSON` features. The API key's service account needs permission to change values, lock
and unlock. The [e2e-tests workflow](.github/workflows/e2e-tests.yaml) sets all of this up for each pull request.

To release a version, set it in `Cargo.toml` and `Cargo.lock`, add it to the [changelog](CHANGELOG.md), and push a tag
such as `v0.2.0` once that is on `main`. The [publish workflow](.github/workflows/publish.yaml) uploads it to crates.io,
and says what has to be set up first.

License
-------

MIT. See [LICENSE](LICENSE).
