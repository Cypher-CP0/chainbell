//! chainbell: self-hosted on-chain events delivered as signed webhooks.
//!
//! The crate is split so that everything chain-specific sits behind
//! [`adapter::ChainAdapter`]; the rest is shared by every chain.

pub mod adapter;
pub mod api;
pub mod config;
pub mod db;
pub mod delivery;
pub mod engine;
mod metrics;
mod migrations;
pub mod model;
pub mod rpc;
mod secrets;
mod webhook;
