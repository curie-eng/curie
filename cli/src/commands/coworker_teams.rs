//! `curie <local|cluster> coworker-teams backfill`: run one-shot legacy
//! reconciliation and Phase 2 work-item backfill in batches until
//! `remaining == 0` (ADR 0307).

use anyhow::Result;
use serde::Serialize;

use crate::api::ApiClient;
use crate::api_requests::CoworkerTeamBackfillIn;
use crate::exit::CliError;

pub const DEFAULT_BACKFILL_BATCH_SIZE: u32 = 500;
pub const MAX_BACKFILL_BATCH_SIZE: u32 = 2000;

/// Options for `curie <local|cluster> coworker-teams backfill`.
pub struct CoworkerTeamsBackfillOpts {
    pub api_url: String,
    pub api_key: String,
    pub tier: &'static str,
    pub batch_size: u32,
    pub dry_run: bool,
}

/// Aggregated result across all `POST /coworker-teams/backfill` batches.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CoworkerTeamsBackfillSummary {
    pub batches: u64,
    pub teams_created: u64,
    pub work_types_created: u64,
    pub legacy_policies_reconciled: u64,
    pub work_items_updated: u64,
    pub work_items_untyped: u64,
    pub skipped_no_team: u64,
    pub skipped_deleted_work_type: u64,
    pub remaining: u64,
}

/// Structured output for `curie <local|cluster> coworker-teams backfill`.
pub enum CoworkerTeamsBackfillOutput {
    DryRun(crate::ui::DryRunPlan),
    Done(CoworkerTeamsBackfillSummary),
}

impl crate::ui::CliOutput for CoworkerTeamsBackfillOutput {
    fn to_json(&self) -> serde_json::Value {
        match self {
            Self::DryRun(plan) => plan.to_json(),
            Self::Done(summary) => {
                serde_json::to_value(summary).expect("CoworkerTeamsBackfillSummary serializes")
            }
        }
    }

    fn render(&self, ui: &crate::ui::Ui) {
        match self {
            Self::DryRun(plan) => plan.render(ui),
            Self::Done(summary) => {
                ui.payload_plain(&format!(
                    "co-worker teams backfill complete in {} batch(es)",
                    summary.batches
                ));
                ui.payload_plain(&format!(
                    "  teams created:              {}",
                    summary.teams_created
                ));
                ui.payload_plain(&format!(
                    "  work types created:         {}",
                    summary.work_types_created
                ));
                ui.payload_plain(&format!(
                    "  legacy policies reconciled: {}",
                    summary.legacy_policies_reconciled
                ));
                ui.payload_plain(&format!(
                    "  work items updated:         {}",
                    summary.work_items_updated
                ));
                ui.payload_plain(&format!(
                    "  work items untyped:         {}",
                    summary.work_items_untyped
                ));
                ui.payload_plain(&format!(
                    "  skipped (no team):          {}",
                    summary.skipped_no_team
                ));
                ui.payload_plain(&format!(
                    "  skipped (deleted type):     {}",
                    summary.skipped_deleted_work_type
                ));
                ui.payload_plain(&format!(
                    "  remaining:                  {}",
                    summary.remaining
                ));
            }
        }
    }
}

/// Loop `POST /coworker-teams/backfill` until `remaining == 0`.
pub async fn coworker_teams_backfill(
    opts: CoworkerTeamsBackfillOpts,
) -> Result<CoworkerTeamsBackfillOutput> {
    if !(1..=MAX_BACKFILL_BATCH_SIZE).contains(&opts.batch_size) {
        return Err(CliError::usage(format!(
            "--batch-size must be between 1 and {MAX_BACKFILL_BATCH_SIZE}, got {}",
            opts.batch_size
        ))
        .with_fix(format!(
            "pass a --batch-size from 1 to {MAX_BACKFILL_BATCH_SIZE}"
        ))
        .into());
    }

    if opts.dry_run {
        return Ok(CoworkerTeamsBackfillOutput::DryRun(crate::ui::DryRunPlan {
            lines: vec![format!(
                "POST {}/coworker-teams/backfill (batch_size={}, looping until remaining == 0)",
                opts.api_url, opts.batch_size
            )],
        }));
    }

    let client = if opts.tier == "cluster" {
        ApiClient::with_resolved_key(&opts.api_url, &opts.api_key)?
    } else {
        ApiClient::new(&opts.api_url, &opts.api_key)?
    };
    let request = CoworkerTeamBackfillIn {
        batch_size: Some(opts.batch_size),
    };

    let mut summary = CoworkerTeamsBackfillSummary {
        batches: 0,
        teams_created: 0,
        work_types_created: 0,
        legacy_policies_reconciled: 0,
        work_items_updated: 0,
        work_items_untyped: 0,
        skipped_no_team: 0,
        skipped_deleted_work_type: 0,
        remaining: 0,
    };
    let mut prev_remaining: Option<u64> = None;
    let mut stalled_rounds: u32 = 0;

    loop {
        let batch = client.backfill_coworker_teams(&request).await?;
        summary.batches += 1;
        summary.teams_created += batch.teams_created;
        summary.work_types_created += batch.work_types_created;
        summary.legacy_policies_reconciled += batch.legacy_policies_reconciled;
        summary.work_items_updated += batch.work_items_updated;
        summary.work_items_untyped += batch.work_items_untyped;
        summary.skipped_no_team = batch.skipped_no_team;
        summary.skipped_deleted_work_type = batch.skipped_deleted_work_type;
        summary.remaining = batch.remaining;

        if batch.remaining == 0 {
            return Ok(CoworkerTeamsBackfillOutput::Done(summary));
        }

        let made_progress = batch.teams_created > 0
            || batch.work_types_created > 0
            || batch.legacy_policies_reconciled > 0
            || batch.work_items_updated > 0
            || batch.work_items_untyped > 0
            || prev_remaining.is_some_and(|prev| batch.remaining < prev);

        if made_progress {
            stalled_rounds = 0;
        } else {
            stalled_rounds += 1;
            if stalled_rounds >= 2 {
                return Err(CliError::failure(format!(
                    "co-worker teams backfill made no progress across {} consecutive batches with {} remaining",
                    stalled_rounds, batch.remaining
                ))
                .with_fix("check the platform API logs and rerun the backfill command")
                .into());
            }
        }
        prev_remaining = Some(batch.remaining);
    }
}
