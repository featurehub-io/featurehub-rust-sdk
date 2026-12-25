//! The [FeatureHub](https://featurehub.io) provider for [OpenFeature](https://openfeature.dev).
//!
//! Build a [`FeatureHubProvider`], give it to OpenFeature, and read features through an OpenFeature client. The README
//! has a guide.

#![warn(missing_docs)]
#![forbid(unsafe_code)]

mod config;
mod context;
mod interceptor;
mod js;
mod model;
mod provider;
mod repository;
mod resolution;
mod snapshot;
mod store;
mod strategy;
#[cfg(test)]
mod tests;
mod transport;
mod updater;
mod usage;
mod yaml;

pub use async_trait::async_trait;
pub use reqwest;

pub use config::{ConfigError, FeatureHubProviderBuilder};
pub use context::{list, InvalidContext};
pub use interceptor::ValueInterceptor;
pub use model::{FeatureState, FeatureType, RolloutStrategy, StrategyAttribute};
pub use provider::{FeatureHubProvider, ProviderEvent};
pub use repository::{
    ContextReceiver, FeatureRepository, Readiness, RepositoryEvent, RepositorySubscription, Source,
};
pub use resolution::{DISABLED, PROVIDER_FATAL};
pub use snapshot::{FeatureSnapshot, SnapshotError, SnapshotResponse};
pub use store::{FeatureStore, StoreTarget};
pub use transport::{ConnectMode, ReconnectPolicy, Transport, TransportTarget};
pub use updater::{FeatureUpdate, FeatureUpdater, UpdateOutcome, UpdateResult};
pub use usage::{UsageEvent, UsagePlugin};
pub use yaml::{LocalYamlInterceptor, LocalYamlStore};

/// The README's examples are compiled with the documentation's.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct Readme;
