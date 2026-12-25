//! A todo server whose titles depend on features, read through OpenFeature for the user in each request's path.
//!
//! ```sh
//! FEATUREHUB_EDGE_URL=https://edge.example.com FEATUREHUB_CLIENT_API_KEY='default/environment/key*secret' \
//!     cargo run --example todo-server
//! ```
//!
//! It implements the server of the todo-server end-to-end tests that every FeatureHub SDK shares.
//!
//! Its requests are for many users, so it needs a client-evaluated API key: a server-evaluated one is for one user, one
//! provider and one context, never more.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};

use axum::body::Body;
use axum::extract::{Path, RawQuery, State};
use axum::http::{header, HeaderMap, HeaderValue, Method, Response, StatusCode};
use axum::middleware::{self, Next};
use axum::response::IntoResponse;
use axum::routing::{delete, get, put};
use axum::{Json, Router};
use featurehub_openfeature::FeatureHubProvider;
use open_feature::{Client, EvaluationContext, OpenFeature, Value};
use serde::{Deserialize, Serialize};

/// Whether `/features` answers a request without a query with the features and their rollout strategies, for clients
/// that evaluate them themselves. When false, it gets the features evaluated for an empty context, which would give
/// those clients every feature's default value. Strategies show every rule and value: only trust clients with them.
const SERVE_STRATEGIES_WITHOUT_CONTEXT: bool = false;

#[derive(Clone, Deserialize, Serialize)]
struct Todo {
    id: String,
    title: String,
    #[serde(default)]
    resolved: bool,
}

struct App {
    features: Client,
    provider: FeatureHubProvider,
    todos: Mutex<HashMap<String, Vec<Todo>>>,
}

type Shared = State<Arc<App>>;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    env_logger::init();

    // the URL and how to connect come from the FEATUREHUB_ environment variables too
    let api_key = std::env::var("FEATUREHUB_CLIENT_API_KEY").unwrap_or_default();
    if !api_key.contains('*') {
        return Err(
            "set FEATUREHUB_CLIENT_API_KEY to a client-evaluated API key (one containing *): this server \
                    has many users, and a server-evaluated key is for one"
                .into(),
        );
    }
    let provider = FeatureHubProvider::builder().api_key(api_key).build()?;
    let mut api = OpenFeature::singleton_mut().await;
    api.set_provider(provider.clone()).await;
    let app = App { features: api.create_client(), provider, todos: Mutex::default() };
    drop(api);

    let router = Router::new()
        .route("/health/readiness", get(readiness))
        .route("/features", get(features))
        .route("/todo/{user}", get(list).post(add).delete(clear))
        .route("/todo/{user}/{id}", delete(remove))
        .route("/todo/{user}/{id}/resolve", put(resolve))
        .layer(middleware::from_fn(cors))
        .with_state(Arc::new(app));
    let port = std::env::var("PORT").unwrap_or_else(|_| "8099".into());
    let listener = tokio::net::TcpListener::bind(format!("0.0.0.0:{port}")).await?;
    println!("Listening on port {port}");
    axum::serve(listener, router).await?;
    Ok(())
}

impl App {
    fn change<T>(&self, user: &str, change: impl FnOnce(&mut Vec<Todo>) -> T) -> T {
        let mut todos = self.todos.lock().unwrap_or_else(PoisonError::into_inner);
        change(todos.entry(user.to_owned()).or_default())
    }

    async fn list(&self, user: &str) -> Json<Vec<Todo>> {
        let context = EvaluationContext::default().with_targeting_key(user);
        let mut todos = self.change(user, |todos| todos.clone());
        for todo in &mut todos {
            todo.title = self.process_title(&todo.title, &context).await;
        }
        Json(todos)
    }

    /// A feature with no value is an error, so changes nothing.
    async fn process_title(&self, title: &str, context: &EvaluationContext) -> String {
        let (features, context) = (&self.features, Some(context));
        let addition = match title {
            "buy" => features.get_string_value("FEATURE_STRING", context, None).await.ok(),
            "pay" => {
                features.get_float_value("FEATURE_NUMBER", context, None).await.ok().map(|n| n.to_string())
            }
            "find" => features
                .get_struct_value::<open_feature::StructValue>("FEATURE_JSON", context, None)
                .await
                .ok()
                .and_then(|value| match value.fields.get("foo")? {
                    Value::String(text) => Some(text.clone()),
                    other => Some(format!("{other:?}")),
                }),
            _ => None,
        };
        let title = addition.map_or(title.to_owned(), |addition| format!("{title} {addition}"));
        if features.get_bool_value("FEATURE_TITLE_TO_UPPERCASE", context, None).await.unwrap_or(false) {
            title.to_uppercase()
        } else {
            title
        }
    }
}

async fn readiness(State(app): Shared) -> StatusCode {
    use featurehub_openfeature::Readiness::{Ready, Stale};
    match app.provider.repository().readiness() {
        Ready | Stale => StatusCode::OK,
        _ => StatusCode::SERVICE_UNAVAILABLE,
    }
}

/// The features for this server's own clients, evaluated for the context in the query.
async fn features(State(app): Shared, RawQuery(query): RawQuery, headers: HeaderMap) -> impl IntoResponse {
    let if_none_match = headers.get(header::IF_NONE_MATCH).and_then(|tags| tags.to_str().ok());
    let snapshot =
        app.provider.serve_snapshot(query.as_deref(), if_none_match, SERVE_STRATEGIES_WITHOUT_CONTEXT);
    let mut response = Response::builder().status(snapshot.status);
    for (name, value) in snapshot.headers {
        response = response.header(name, value);
    }
    response.body(Body::from(snapshot.body)).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
}

async fn list(State(app): Shared, Path(user): Path<String>) -> Json<Vec<Todo>> {
    app.list(&user).await
}

async fn add(State(app): Shared, Path(user): Path<String>, Json(todo): Json<Todo>) -> impl IntoResponse {
    app.change(&user, |todos| todos.push(todo));
    (StatusCode::CREATED, app.list(&user).await)
}

async fn clear(State(app): Shared, Path(user): Path<String>) -> StatusCode {
    app.change(&user, Vec::clear);
    StatusCode::NO_CONTENT
}

async fn remove(
    State(app): Shared,
    Path((user, id)): Path<(String, String)>,
) -> Result<Json<Vec<Todo>>, StatusCode> {
    let removed = app.change(&user, |todos| {
        let index = todos.iter().position(|todo| todo.id == id)?;
        Some(todos.remove(index))
    });
    removed.ok_or(StatusCode::NOT_FOUND)?;
    Ok(app.list(&user).await)
}

async fn resolve(
    State(app): Shared,
    Path((user, id)): Path<(String, String)>,
) -> Result<Json<Vec<Todo>>, StatusCode> {
    let resolved = app.change(&user, |todos| {
        todos.iter_mut().find(|todo| todo.id == id)?.resolved = true;
        Some(())
    });
    resolved.ok_or(StatusCode::NOT_FOUND)?;
    Ok(app.list(&user).await)
}

/// Lets browsers call this server from anywhere, and read the ETag of `/features`.
async fn cors(method: Method, request: axum::extract::Request, next: Next) -> impl IntoResponse {
    let mut response =
        if method == Method::OPTIONS { StatusCode::OK.into_response() } else { next.run(request).await };
    for (name, value) in [
        (header::ACCESS_CONTROL_ALLOW_ORIGIN, "*"),
        (header::ACCESS_CONTROL_ALLOW_METHODS, "GET, POST, PUT, DELETE, OPTIONS"),
        (header::ACCESS_CONTROL_ALLOW_HEADERS, "Content-Type, If-None-Match"),
        (header::ACCESS_CONTROL_EXPOSE_HEADERS, "ETag"),
    ] {
        response.headers_mut().insert(name, HeaderValue::from_static(value));
    }
    response
}
