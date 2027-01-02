//! Curie CLI library: everything behind the `curie` binary.
//!
//! The CLI speaks only the frozen contracts: ACI frames over HTTP/NDJSON to a
//! local runner container (via the generated `curie-aci-protocol` crate) and
//! the platform API's committed OpenAPI surface. Task I1.

pub mod agent_skills;
pub mod api;
pub mod api_requests;
pub mod approval_wording;
pub mod artifacts;
pub mod bundle;
pub mod channel;
pub mod channel_token;
pub mod chat;
pub mod cluster_secrets;
pub mod commands;
pub mod comms;
pub mod completion_outbox;
pub mod config_migrate;
pub mod connector_build;
pub mod connector_caller;
pub mod connectors;
pub mod credcheck;
pub mod delivery;
pub mod discover;
pub mod docker;
pub mod doctor;
pub mod eval_init;
pub mod eval_sampling;
pub mod evals;
pub mod examples;
pub mod exit;
pub mod factory_app;
pub mod factory_config_migrate;
pub mod factory_intake;
pub mod factory_quickstart;
pub mod factory_toolchain;
pub mod forge_expiry;
pub mod github_app;
pub mod guide;
pub mod installation;
pub mod interactive;
pub mod kube_context;
pub mod local;
pub mod local_bundle_store;
pub mod local_factory;
pub mod local_stack_keys;
pub mod mail_channel;
pub mod message;
pub mod migrate_store;
pub mod modelpin;
pub mod ndjson;
pub mod observability;
pub mod oci_registry;
pub mod openrouter_credit;
pub mod ops;
pub mod personal_mode;
pub mod process_migrate;
pub mod queue;
pub mod recipes;
pub mod release_accept;
pub mod remediation;
pub mod remediation_policy;
pub mod render;
pub mod repo_runner;
pub mod retired;
pub mod runner;
pub mod scaffold;
pub mod schema;
pub mod schema_compat;
pub mod schema_window;
pub mod schemas;
pub mod seal;
pub mod sealing;
pub mod sealing_key;
pub mod secrets;
pub mod slack;
pub mod spec;
pub mod state;
pub mod ui;
pub(crate) mod worker_claims;

#[cfg(test)]
#[path = "../tests/support/executable.rs"]
pub(crate) mod test_executable;

pub use retired::retired_hint;

#[cfg(test)]
pub(crate) static PROCESS_ENV_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
