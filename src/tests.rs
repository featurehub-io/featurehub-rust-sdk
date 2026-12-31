//! The providers against servers: featurehub-protocol.yaml's conformance checks, through real HTTP.
//!
//! They are inside the crate to lower the limits an application cannot, so that they take seconds.

mod contexts;
mod listeners;
mod one_user;
mod provider;
mod renames;
mod server;
mod snapshots;
mod transports;
mod urls;
mod waits;
