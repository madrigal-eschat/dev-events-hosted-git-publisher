//! Library for the hosted Git publisher.

pub mod config;
pub mod domain;
pub mod events;
pub mod reconcile;

#[cfg(test)]
mod contract_tests;

#[cfg(test)]
mod reconcile_tests;
