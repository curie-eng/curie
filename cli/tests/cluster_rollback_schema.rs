//! Schema compatibility gate for `curie cluster rollback` (#2296).
//!
//! The v0.8.5 -> v0.8.4 incident: Helm marked 0.8.4 `superseded` (status-safe
//! under #1899) while the live database sat at Alembic revision 0039, which
//! 0.8.4's migrate init container does not know. This file pins the additional
//! pre-mutation gate. Status filtering stays in `cluster_rollback.rs`.

use crate::support::executable as test_executable;

use std::fs;
use std::path::Path;
use std::process::Output;

use curie::exit::classify;
use curie::ops::{
    parse_helm_history, rollback, select_rollback_revision, ClusterRollbackOutput, CommonOpts,
    HelmRevision, RollbackOpts,
};
use curie::schema_compat::{pending_revisions, plan_upgrade, TargetMetadata};
use curie::schema_window::{live_in_window, newest_fail_forward, window_for};

fn catalog_marks_artifact_identity_ambiguous(version: &str) -> bool {
    let catalog: serde_json::Value =
        serde_json::from_str(include_str!("../src/application_schema_windows.json"))
            .expect("application schema catalog parses");
    catalog["windows"][version]["artifact_identity_ambiguous"]
        .as_bool()
        .unwrap_or(false)
}

/// Keep each release's catalog window and accepted boundaries in one table.
#[test]
fn release_catalog_windows_match_their_revision_boundaries() {
    let catalog: serde_json::Value =
        serde_json::from_str(include_str!("../src/application_schema_windows.json"))
            .expect("application schema catalog parses");

    type ReleaseCase<'a> = (
        &'a str,
        &'a str,
        &'a str,
        &'a [&'a str],
        &'a [&'a str],
        bool,
        bool,
    );
    let cases: &[ReleaseCase<'_>] = &[
        ("0.8.7", "0001", "0039", &["0039"], &["0040"], false, false),
        ("0.8.8", "0001", "0039", &["0039"], &["0044"], true, false),
        ("0.8.9", "0001", "0039", &["0039"], &["0044"], true, false),
        (
            "0.9.0",
            "0001",
            "0044",
            &["0039", "0044"],
            &["0045"],
            false,
            false,
        ),
        (
            "0.9.1",
            "0001",
            "0044",
            &["0039", "0044"],
            &["0045"],
            false,
            false,
        ),
        (
            "0.9.2",
            "0045",
            "0045",
            &["0045"],
            &["0044", "0046"],
            false,
            false,
        ),
        (
            "0.10.0-rc.1",
            "0045",
            "0057",
            &["0045", "0056", "0057"],
            &["0044"],
            false,
            true,
        ),
        (
            "0.10.0-rc.2",
            "0045",
            "0057",
            &["0045", "0056", "0057"],
            &["0044"],
            false,
            true,
        ),
        (
            "0.12.3",
            "0076",
            "0093",
            &["0076", "0081", "0091", "0092", "0093"],
            &["0082", "0091a", "0098", "0099"],
            false,
            false,
        ),
        (
            "0.13.0",
            "0108",
            "0108",
            &["0108"],
            &[
                "0081", "0091", "0092", "0093", "0082", "0091a", "0092a", "0093a", "0098", "0099",
                "0100",
            ],
            false,
            false,
        ),
    ];

    for (version, schema_min, schema_head, accepted, refused, ambiguous, prefixed_alias) in cases {
        let window = window_for(version).unwrap_or_else(|| panic!("{version} is catalogued"));
        assert_eq!(window.schema_min, *schema_min, "{version}");
        assert_eq!(window.schema_head, *schema_head, "{version}");
        for revision in *accepted {
            assert!(
                live_in_window(revision, &window),
                "{version} accepts {revision}"
            );
        }
        for revision in *refused {
            assert!(
                !live_in_window(revision, &window),
                "{version} refuses {revision}"
            );
        }
        assert_eq!(
            catalog_marks_artifact_identity_ambiguous(version),
            *ambiguous,
            "{version} artifact identity ambiguity"
        );
        if *prefixed_alias {
            assert!(catalog["windows"].get(*version).is_some());
            assert_eq!(
                window_for(&format!("v{version}"))
                    .expect("prefixed release candidate is catalogued")
                    .schema_head,
                window.schema_head,
                "{version} prefixed alias"
            );
        }
    }
}

#[test]
fn stable_v0100_sorts_after_its_release_candidate_for_fail_forward() {
    assert_eq!(
        newest_fail_forward(["0.10.0-rc.1"], "0057").as_deref(),
        Some("0.10.0-rc.1")
    );
    assert_eq!(
        newest_fail_forward(["0.10.0-rc.1", "0.10.0"], "0057").as_deref(),
        Some("0.10.0")
    );
    assert_eq!(
        newest_fail_forward(["0.10.0-rc.1", "0.10.0-rc.2"], "0057").as_deref(),
        Some("0.10.0-rc.2")
    );
}

/// @spec PROTECTED-HOOK-SOURCE-1
// @spec PROTECTED-HOOK-SOURCE-10
// @spec DEPLOY-NOTICE-RELEASE-1.
/// Released 0.9.1 reports catalog head 0044. The packaged chart applies
/// expansions through 0059, contracts 0060 and 0063, feature-train expansions
/// through 0069, route-identity contract 0070, then memory-writes expansion
/// 0071, work item base expansion 0072, polling cursor expansion 0073, hook
/// source policy/operation expansions 0075/0076, deploy notice expansion
/// 0082, provider-installations/channel-identities expansion 0083, channel
/// canvas edits expansion 0084, action executions expansion 0085, OIDC login
/// expansion 0100, tenant-scope expansion 0101, reply target expansion 0102, the
/// tracker identity contract 0103, trigger label expansion 0105, and identity
/// links expansion 0107 and train join 0108, then team sync state 0120 and
/// agent access policies 0121, directory identity 0122 and the attachment
/// catalog 0130, so the upgrade is forward-only.
#[test]
fn v091_source_upgrades_through_the_packaged_chart_graph() {
    // @spec HTTP-PRINCIPAL-ADOPTION-V1-13: candidate graph keeps published windows unchanged.
    // @spec AGENT-ROLE-PERSISTENCE-V1-9: role configuration 0133 precedes the head.
    // @spec HTTP-APPROVAL-CONTINUITY-5: approval provenance 0137 precedes the head.
    // @spec AUTOMATED-REMEDIATION-15: 0138 only widens a CHECK.
    // @spec HTTP-INVOCATION-EXECUTION-21: Grid namespaces 0139 precedes factory base expansion 0143.
    let source = window_for("0.9.1").expect("0.9.1 is catalogued");
    let target: TargetMetadata =
        serde_json::from_str(include_str!("../../charts/curie/files/schema-compat.json"))
            .expect("packaged chart schema compatibility metadata parses");

    assert_eq!(source.schema_head, "0044");
    assert_eq!(target.schema_min, "0222");
    assert_eq!(target.schema_head, "0222");
    let workspace_recovery = target
        .revisions
        .iter()
        .find(|node| node.revision == "0141")
        .expect("workspace recovery expansion is packaged");
    assert_eq!(workspace_recovery.parents, vec![String::from("0139")]);
    assert_eq!(workspace_recovery.kind, "expand");
    let factory_base = target
        .revisions
        .iter()
        .find(|node| node.revision == "0143")
        .expect("factory base expansion is packaged");
    assert_eq!(factory_base.parents, vec![String::from("0141")]);
    assert_eq!(factory_base.kind, "expand");
    let transition = target
        .revisions
        .iter()
        .find(|node| node.revision == "0144")
        .expect("factory base transitions are packaged");
    assert_eq!(transition.parents, vec![String::from("0143")]);
    assert_eq!(transition.kind, "expand");
    let backport = target
        .revisions
        .iter()
        .find(|node| node.revision == "0140")
        .expect("the stable deadline backport is packaged");
    assert_eq!(backport.parents, vec![String::from("0123")]);
    assert_eq!(backport.kind, "expand");
    let join = target
        .revisions
        .iter()
        .find(|node| node.revision == "0145")
        .expect("the train join is packaged");
    assert_eq!(
        join.parents,
        vec![String::from("0140"), String::from("0144")]
    );
    assert_eq!(join.kind, "expand");
    let evidence = target
        .revisions
        .iter()
        .find(|node| node.revision == "0146")
        .expect("the publication UI evidence tables are packaged");
    assert_eq!(evidence.parents, vec![String::from("0145")]);
    assert_eq!(evidence.kind, "expand");
    let factory_slack = target
        .revisions
        .iter()
        .find(|node| node.revision == "0157")
        .expect("the factory Slack thread tables are packaged");
    assert_eq!(factory_slack.parents, vec![String::from("0156")]);
    assert_eq!(factory_slack.kind, "expand");
    let github_host = target
        .revisions
        .iter()
        .find(|node| node.revision == "0158")
        .expect("the github host namespace expand is packaged");
    assert_eq!(github_host.parents, vec![String::from("0157")]);
    assert_eq!(github_host.kind, "expand");
    let owner = target
        .revisions
        .iter()
        .find(|node| node.revision == "0159")
        .expect("the personal execution owner revision is packaged");
    assert_eq!(owner.parents, vec![String::from("0158")]);
    assert_eq!(owner.kind, "expand");
    let custody = target
        .revisions
        .iter()
        .find(|node| node.revision == "0160")
        .expect("the personal custody revision is packaged");
    assert_eq!(custody.parents, vec![String::from("0159")]);
    assert_eq!(custody.kind, "expand");
    let revision_0162 = target
        .revisions
        .iter()
        .find(|node| node.revision == "0162")
        .expect("revision 0162 is packaged");
    assert_eq!(revision_0162.parents, vec![String::from("0160")]);
    assert_eq!(revision_0162.kind, "expand");
    let ci_observation = target
        .revisions
        .iter()
        .find(|node| node.revision == "0163")
        .expect("the work item CI observation revision is packaged");
    assert_eq!(ci_observation.parents, vec![String::from("0162")]);
    assert_eq!(ci_observation.kind, "expand");
    let facts = target
        .revisions
        .iter()
        .find(|node| node.revision == "0164")
        .expect("the factory facts revision is packaged");
    assert_eq!(facts.parents, vec![String::from("0163")]);
    assert_eq!(facts.kind, "expand");
    let coding_instructions = target
        .revisions
        .iter()
        .find(|node| node.revision == "0165")
        .expect("the owner coding instructions revision is packaged");
    assert_eq!(coding_instructions.parents, vec![String::from("0164")]);
    assert_eq!(coding_instructions.kind, "expand");
    let origin = target
        .revisions
        .iter()
        .find(|node| node.revision == "0166")
        .expect("the factory Slack thread origin revision is packaged");
    assert_eq!(origin.parents, vec![String::from("0165")]);
    assert_eq!(origin.kind, "expand");
    let revision_0167 = target
        .revisions
        .iter()
        .find(|node| node.revision == "0167")
        .expect("revision 0167 is packaged");
    assert_eq!(revision_0167.parents, vec![String::from("0166")]);
    assert_eq!(revision_0167.kind, "expand");
    let intake_notices = target
        .revisions
        .iter()
        .find(|node| node.revision == "0168")
        .expect("the intake notice revision is packaged");
    assert_eq!(intake_notices.parents, vec![String::from("0167")]);
    assert_eq!(intake_notices.kind, "expand");
    let requester_selection = target
        .revisions
        .iter()
        .find(|node| node.revision == "0169")
        .expect("the requester instruction revision is packaged");
    assert_eq!(requester_selection.parents, vec![String::from("0168")]);
    assert_eq!(requester_selection.kind, "expand");
    let revision_0171 = target
        .revisions
        .iter()
        .find(|node| node.revision == "0171")
        .expect("revision 0171 is packaged");
    assert_eq!(revision_0171.parents, vec![String::from("0170")]);
    assert_eq!(revision_0171.kind, "expand");
    let retry_allowance = target
        .revisions
        .iter()
        .find(|node| node.revision == "0172")
        .expect("the factory retry allowance revision is packaged");
    assert_eq!(retry_allowance.parents, vec![String::from("0171")]);
    assert_eq!(retry_allowance.kind, "expand");
    let publication_candidates = target
        .revisions
        .iter()
        .find(|node| node.revision == "0173")
        .expect("the publication candidate revision is packaged");
    assert_eq!(publication_candidates.parents, vec![String::from("0172")]);
    assert_eq!(publication_candidates.kind, "expand");
    let resource_gate = target
        .revisions
        .iter()
        .find(|node| node.revision == "0174")
        .expect("the factory resource gate revision is packaged");
    assert_eq!(resource_gate.parents, vec![String::from("0173")]);
    assert_eq!(resource_gate.kind, "expand");
    let publication_recovery = target
        .revisions
        .iter()
        .find(|node| node.revision == "0175")
        .expect("the publication recovery revision is packaged");
    assert_eq!(publication_recovery.parents, vec![String::from("0174")]);
    assert_eq!(publication_recovery.kind, "expand");
    let operator_retries = target
        .revisions
        .iter()
        .find(|node| node.revision == "0176")
        .expect("the operator retry revision is packaged");
    assert_eq!(operator_retries.parents, vec![String::from("0175")]);
    assert_eq!(operator_retries.kind, "expand");
    let enrollment_inactive = target
        .revisions
        .iter()
        .find(|node| node.revision == "0177")
        .expect("the enrollment inactive notice revision is packaged");
    assert_eq!(enrollment_inactive.parents, vec![String::from("0176")]);
    assert_eq!(enrollment_inactive.kind, "expand");
    let progress_card = target
        .revisions
        .iter()
        .find(|node| node.revision == "0178")
        .expect("the factory Slack progress card revision is packaged");
    assert_eq!(progress_card.parents, vec![String::from("0177")]);
    assert_eq!(progress_card.kind, "expand");
    let github_link = target
        .revisions
        .iter()
        .find(|node| node.revision == "0179")
        .expect("the self-service GitHub link revision is packaged");
    assert_eq!(github_link.parents, vec![String::from("0178")]);
    assert_eq!(github_link.kind, "expand");
    let connect_plan_names = target
        .revisions
        .iter()
        .find(|node| node.revision == "0180")
        .expect("the connect plan display names revision is packaged");
    assert_eq!(connect_plan_names.parents, vec![String::from("0179")]);
    assert_eq!(connect_plan_names.kind, "expand");
    let guarded_dispatch = target
        .revisions
        .iter()
        .find(|node| node.revision == "0182")
        .expect("the guarded dispatch due revision is packaged");
    assert_eq!(guarded_dispatch.parents, vec![String::from("0180")]);
    assert_eq!(guarded_dispatch.kind, "expand");
    let grant_notice = target
        .revisions
        .iter()
        .find(|node| node.revision == "0183")
        .expect("the grant notice revision is packaged");
    assert_eq!(grant_notice.parents, vec![String::from("0182")]);
    assert_eq!(grant_notice.kind, "expand");
    let question_rounds = target
        .revisions
        .iter()
        .find(|node| node.revision == "0184")
        .expect("the factory question rounds revision is packaged");
    assert_eq!(question_rounds.parents, vec![String::from("0183")]);
    assert_eq!(question_rounds.kind, "expand");
    let memory_rules = target
        .revisions
        .iter()
        .find(|node| node.revision == "0185")
        .expect("the memory rules revision is packaged");
    assert_eq!(memory_rules.parents, vec![String::from("0184")]);
    assert_eq!(memory_rules.kind, "expand");
    let plain_feedback_cap = target
        .revisions
        .iter()
        .find(|node| node.revision == "0186")
        .expect("the plain feedback cap revision is packaged");
    assert_eq!(plain_feedback_cap.parents, vec![String::from("0185")]);
    assert_eq!(plain_feedback_cap.kind, "expand");
    let triage_removal = target
        .revisions
        .iter()
        .find(|node| node.revision == "0188")
        .expect("the triage schema removal revision is packaged");
    assert_eq!(triage_removal.parents, vec![String::from("0186")]);
    assert_eq!(triage_removal.kind, "contract");
    let run_handoff = target
        .revisions
        .iter()
        .find(|node| node.revision == "0189")
        .expect("the factory run handoff revision is packaged");
    assert_eq!(run_handoff.parents, vec![String::from("0188")]);
    assert_eq!(run_handoff.kind, "expand");

    let pending =
        pending_revisions(Some("0044"), &target).expect("0044 reaches the packaged chart head");
    assert_eq!(
        pending
            .iter()
            .find(|step| step.revision == "0103")
            .expect("candidate contract is pending")
            .kind,
        "contract"
    );
    let revisions: Vec<&str> = pending.iter().map(|step| step.revision.as_str()).collect();
    assert_eq!(
        revisions,
        [
            "0045", "0046", "0047", "0048", "0049", "0050", "0051", "0052", "0053", "0054", "0055",
            "0056", "0057", "0058", "0059", "0060", "0061", "0062", "0063", "0064", "0065", "0066",
            "0067", "0068", "0069", "0070", "0071", "0072", "0073", "0075", "0076", "0079", "0080",
            "0081", "0082", "0083", "0084", "0085", "0086", "0087", "0088", "0089", "0090",
            "0091a", "0092a", "0093a", "0094", "0095", "0096", "0097", "0098", "0091", "0092",
            "0093", "0099", "0100", "0101", "0102", "0103", "0105", "0107", "0106", "0108", "0120",
            "0121", "0122", "0123", "0140", "0130", "0131", "0136", "0132", "0133", "0137", "0138",
            "0139", "0141", "0143", "0144", "0145", "0146", "0147", "0148", "0149", "0151", "0152",
            "0153", "0154", "0156", "0157", "0158", "0159", "0160", "0162", "0163", "0164", "0165",
            "0166", "0167", "0168", "0169", "0170", "0171", "0172", "0173", "0174", "0175", "0176",
            "0177", "0178", "0179", "0180", "0182", "0183", "0184", "0185", "0186", "0188", "0189",
            "0196", "0191", "0194", "0195", "0193", "0197", "0198", "0199", "0200", "0201", "0202",
            "0203", "0204", "0205", "0206", "0207", "0208", "0209", "0210", "0211", "0212", "0213",
            "0214", "0215", "0216", "0217", "0219", "0220", "0221", "0222"
        ]
    );
    let contracts: Vec<&str> = pending
        .iter()
        .filter(|step| step.kind == "contract")
        .map(|step| step.revision.as_str())
        .collect();
    assert_eq!(contracts, ["0060", "0063", "0070", "0103", "0188"]);
    assert!(pending
        .iter()
        .all(|step| step.kind == "expand" || contracts.contains(&step.revision.as_str())));

    let refused = plan_upgrade(
        Some("0044"),
        &target,
        &pending,
        false,
        Some(&source.schema_head),
    );
    assert_eq!(refused.action, "refuse");

    let decision = plan_upgrade(
        Some("0044"),
        &target,
        &pending,
        true,
        Some(&source.schema_head),
    );
    assert_eq!(decision.action, "apply");
    assert_eq!(decision.source_head.as_deref(), Some("0044"));
    assert_eq!(decision.target_min, "0222");
}

// @spec PROTECTED-HOOK-SOURCE-10
#[test]
fn released_v0101_upgrades_through_the_new_feature_train_revision() {
    // @spec HTTP-PRINCIPAL-ADOPTION-V1-13: candidate graph keeps published windows unchanged.
    // @spec AGENT-ROLE-PERSISTENCE-V1-9: role configuration 0133 precedes the head.
    // @spec HTTP-APPROVAL-CONTINUITY-5: approval provenance 0137 precedes the head.
    // @spec AUTOMATED-REMEDIATION-15: 0138 only widens a CHECK.
    // @spec HTTP-INVOCATION-EXECUTION-21: Grid namespaces 0139 precedes factory base expansion 0143.
    // @spec DEPLOY-NOTICE-RELEASE-1.
    let source = window_for("0.10.1").expect("released 0.10.1 is catalogued");
    let target: TargetMetadata =
        serde_json::from_str(include_str!("../../charts/curie/files/schema-compat.json"))
            .expect("packaged chart schema compatibility metadata parses");

    assert_eq!(source.schema_head, "0058");
    assert_eq!(target.schema_min, "0222");
    assert_eq!(target.schema_head, "0222");
    let pending = pending_revisions(Some(&source.schema_head), &target)
        .expect("released 0.10.1 reaches the new head");
    assert_eq!(
        pending
            .iter()
            .find(|step| step.revision == "0103")
            .expect("candidate contract is pending")
            .kind,
        "contract"
    );
    let revisions: Vec<&str> = pending.iter().map(|step| step.revision.as_str()).collect();
    assert_eq!(
        revisions,
        [
            "0059", "0060", "0061", "0062", "0063", "0064", "0065", "0066", "0067", "0068", "0069",
            "0070", "0071", "0072", "0073", "0075", "0076", "0079", "0080", "0081", "0082", "0083",
            "0084", "0085", "0086", "0087", "0088", "0089", "0090", "0091a", "0092a", "0093a",
            "0094", "0095", "0096", "0097", "0098", "0091", "0092", "0093", "0099", "0100", "0101",
            "0102", "0103", "0105", "0107", "0106", "0108", "0120", "0121", "0122", "0123", "0140",
            "0130", "0131", "0136", "0132", "0133", "0137", "0138", "0139", "0141", "0143", "0144",
            "0145", "0146", "0147", "0148", "0149", "0151", "0152", "0153", "0154", "0156", "0157",
            "0158", "0159", "0160", "0162", "0163", "0164", "0165", "0166", "0167", "0168", "0169",
            "0170", "0171", "0172", "0173", "0174", "0175", "0176", "0177", "0178", "0179", "0180",
            "0182", "0183", "0184", "0185", "0186", "0188", "0189", "0196", "0191", "0194", "0195",
            "0193", "0197", "0198", "0199", "0200", "0201", "0202", "0203", "0204", "0205", "0206",
            "0207", "0208", "0209", "0210", "0211", "0212", "0213", "0214", "0215", "0216", "0217",
            "0219", "0220", "0221", "0222"
        ]
    );

    // Contracts 0060, 0063, 0070, 0090 and 0188 are pending, so 0.10.1 needs the forward flag.
    let refused = plan_upgrade(
        Some(&source.schema_head),
        &target,
        &pending,
        false,
        Some(&source.schema_head),
    );
    assert_eq!(refused.action, "refuse");
    let decision = plan_upgrade(
        Some(&source.schema_head),
        &target,
        &pending,
        true,
        Some(&source.schema_head),
    );
    assert_eq!(decision.action, "apply");
    assert_eq!(decision.target_min, "0222");
}

/// @spec PROTECTED-HOOK-SOURCE-1
// @spec PROTECTED-HOOK-SOURCE-10
/// Released 0.10.2 stamps 0062. Stable 0.10.3 follows with contract 0063,
/// the feature train continues with expansions through 0069, contract
/// 0070 establishes route identity, then expansions 0071 through 0099 add
/// memory writes, work item bases, polling cursors, hook source
/// policies/operations, deploy notices, provider installations/channel
/// identities, and remediation tables, plus OIDC login expansion 0100 and
/// tenant-scope expansion 0101, reply target expansion 0102, the tracker
/// identity contract 0103, trigger label expansion 0105 and identity links
/// expansion 0107 and train join 0108, then team sync state 0120 and agent
/// access policies 0121, directory identity 0122 and the attachment catalog 0130.
#[test]
fn released_v0102_upgrades_through_the_feature_train_revisions() {
    // @spec HTTP-PRINCIPAL-ADOPTION-V1-13: candidate graph keeps published windows unchanged.
    // @spec AGENT-ROLE-PERSISTENCE-V1-9: role configuration 0133 precedes the head.
    // @spec HTTP-APPROVAL-CONTINUITY-5: approval provenance 0137 precedes the head.
    // @spec AUTOMATED-REMEDIATION-15: 0138 only widens a CHECK.
    // @spec HTTP-INVOCATION-EXECUTION-21: Grid namespaces 0139 precedes factory base expansion 0143.
    // @spec DEPLOY-NOTICE-RELEASE-1.
    let source = window_for("0.10.2").expect("released 0.10.2 is catalogued");
    let target: TargetMetadata =
        serde_json::from_str(include_str!("../../charts/curie/files/schema-compat.json"))
            .expect("packaged chart schema compatibility metadata parses");

    assert_eq!(source.schema_head, "0062");
    assert_eq!(target.schema_min, "0222");
    assert_eq!(target.schema_head, "0222");
    let pending = pending_revisions(Some(&source.schema_head), &target)
        .expect("released 0.10.2 reaches the new head");
    assert_eq!(
        pending
            .iter()
            .find(|step| step.revision == "0103")
            .expect("candidate contract is pending")
            .kind,
        "contract"
    );
    let revisions: Vec<&str> = pending.iter().map(|step| step.revision.as_str()).collect();
    assert_eq!(
        revisions,
        [
            "0063", "0064", "0065", "0066", "0067", "0068", "0069", "0070", "0071", "0072", "0073",
            "0075", "0076", "0079", "0080", "0081", "0082", "0083", "0084", "0085", "0086", "0087",
            "0088", "0089", "0090", "0091a", "0092a", "0093a", "0094", "0095", "0096", "0097",
            "0098", "0091", "0092", "0093", "0099", "0100", "0101", "0102", "0103", "0105", "0107",
            "0106", "0108", "0120", "0121", "0122", "0123", "0140", "0130", "0131", "0136", "0132",
            "0133", "0137", "0138", "0139", "0141", "0143", "0144", "0145", "0146", "0147", "0148",
            "0149", "0151", "0152", "0153", "0154", "0156", "0157", "0158", "0159", "0160", "0162",
            "0163", "0164", "0165", "0166", "0167", "0168", "0169", "0170", "0171", "0172", "0173",
            "0174", "0175", "0176", "0177", "0178", "0179", "0180", "0182", "0183", "0184", "0185",
            "0186", "0188", "0189", "0196", "0191", "0194", "0195", "0193", "0197", "0198", "0199",
            "0200", "0201", "0202", "0203", "0204", "0205", "0206", "0207", "0208", "0209", "0210",
            "0211", "0212", "0213", "0214", "0215", "0216", "0217", "0219", "0220", "0221", "0222"
        ]
    );
    let contracts: Vec<&str> = pending
        .iter()
        .filter(|step| step.kind == "contract")
        .map(|step| step.revision.as_str())
        .collect();
    assert_eq!(contracts, ["0063", "0070", "0103", "0188"]);

    let refused = plan_upgrade(
        Some(&source.schema_head),
        &target,
        &pending,
        false,
        Some(&source.schema_head),
    );
    assert_eq!(refused.action, "refuse");
    let decision = plan_upgrade(
        Some(&source.schema_head),
        &target,
        &pending,
        true,
        Some(&source.schema_head),
    );
    assert_eq!(decision.action, "apply");
}

/// @spec PROTECTED-HOOK-SOURCE-1
// @spec PROTECTED-HOOK-SOURCE-10
/// Released 0.10.3 owns revision 0063. The feature train must start after it,
/// so an upgrade applies every unreleased expansion without mistaking the
/// released factory queue migration for runner resources. Route identity 0070
/// is a contract step; expansions 0071 through 0102 follow it, then the
/// tracker identity contract 0103, the trigger label expansion 0105, and the
/// identity links expansion 0107 and train join 0108, then team sync state
/// expansion 0120, agent access policies 0121, directory identity 0122 and the
/// attachment catalog 0130.
#[test]
fn released_v0103_upgrades_through_the_renumbered_feature_train() {
    // @spec HTTP-PRINCIPAL-ADOPTION-V1-13: candidate graph keeps published windows unchanged.
    // @spec AGENT-ROLE-PERSISTENCE-V1-9: role configuration 0133 precedes the head.
    // @spec HTTP-APPROVAL-CONTINUITY-5: approval provenance 0137 precedes the head.
    // @spec AUTOMATED-REMEDIATION-15: 0138 only widens a CHECK.
    // @spec HTTP-INVOCATION-EXECUTION-21: Grid namespaces 0139 precedes factory base expansion 0143.
    // @spec DEPLOY-NOTICE-RELEASE-1.
    let source = window_for("0.10.3").expect("released 0.10.3 is catalogued");
    let target: TargetMetadata =
        serde_json::from_str(include_str!("../../charts/curie/files/schema-compat.json"))
            .expect("packaged chart schema compatibility metadata parses");

    assert_eq!(source.schema_head, "0063");
    assert_eq!(target.schema_min, "0222");
    assert_eq!(target.schema_head, "0222");
    let pending = pending_revisions(Some(&source.schema_head), &target)
        .expect("released 0.10.3 reaches the new head");
    assert_eq!(
        pending
            .iter()
            .find(|step| step.revision == "0103")
            .expect("candidate contract is pending")
            .kind,
        "contract"
    );
    let revisions: Vec<&str> = pending.iter().map(|step| step.revision.as_str()).collect();
    assert_eq!(
        revisions,
        [
            "0064", "0065", "0066", "0067", "0068", "0069", "0070", "0071", "0072", "0073", "0075",
            "0076", "0079", "0080", "0081", "0082", "0083", "0084", "0085", "0086", "0087", "0088",
            "0089", "0090", "0091a", "0092a", "0093a", "0094", "0095", "0096", "0097", "0098",
            "0091", "0092", "0093", "0099", "0100", "0101", "0102", "0103", "0105", "0107", "0106",
            "0108", "0120", "0121", "0122", "0123", "0140", "0130", "0131", "0136", "0132", "0133",
            "0137", "0138", "0139", "0141", "0143", "0144", "0145", "0146", "0147", "0148", "0149",
            "0151", "0152", "0153", "0154", "0156", "0157", "0158", "0159", "0160", "0162", "0163",
            "0164", "0165", "0166", "0167", "0168", "0169", "0170", "0171", "0172", "0173", "0174",
            "0175", "0176", "0177", "0178", "0179", "0180", "0182", "0183", "0184", "0185", "0186",
            "0188", "0189", "0196", "0191", "0194", "0195", "0193", "0197", "0198", "0199", "0200",
            "0201", "0202", "0203", "0204", "0205", "0206", "0207", "0208", "0209", "0210", "0211",
            "0212", "0213", "0214", "0215", "0216", "0217", "0219", "0220", "0221", "0222"
        ]
    );
    let contracts: Vec<&str> = pending
        .iter()
        .filter(|step| step.kind == "contract")
        .map(|step| step.revision.as_str())
        .collect();
    assert_eq!(contracts, ["0070", "0103", "0188"]);

    let refused = plan_upgrade(
        Some(&source.schema_head),
        &target,
        &pending,
        false,
        Some(&source.schema_head),
    );
    assert_eq!(refused.action, "refuse");
    let decision = plan_upgrade(
        Some(&source.schema_head),
        &target,
        &pending,
        true,
        Some(&source.schema_head),
    );
    assert_eq!(decision.action, "apply");
}

fn rollback_opts() -> RollbackOpts {
    RollbackOpts {
        common: CommonOpts {
            namespace: "agent-ns".into(),
            release: "prod-release".into(),
            dry_run: false,
        },
        revision: None,
        allow_failed_revision: false,
        yes: true,
        disable_schema_gate: false,
        live_schema_revision: None,
    }
}

fn two_revision_history(target: &str, current: &str) -> String {
    format!(
        r#"[
          {{"revision":1,"status":"superseded","chart":"curie-{target}","app_version":"{target}","description":"Upgrade complete"}},
          {{"revision":2,"status":"deployed","chart":"curie-{current}","app_version":"{current}","description":"Upgrade complete"}}
        ]"#
    )
}

fn compatibility_manifest(name: &str, app: &str, schema_min: &str, schema_head: &str) -> String {
    format!(
        r#"apiVersion: v1
kind: ConfigMap
metadata:
  name: {name}
  labels:
    app.kubernetes.io/component: schema-compat
data:
  application-version: "{app}"
  compatibility.json: |
    {{"schema_min":"{schema_min}","schema_head":"{schema_head}","revisions":[]}}
"#
    )
}

/// PATH for a spawned `curie` whose helm and kubectl are the fakes in `dir`.
/// The system directories are fixed rather than copied from this process:
/// `cluster_rollback.rs` narrows the process PATH to one directory while it
/// holds `ENV_LOCK`, and a spawn reading it then finds no `cat` for the fakes.
fn fake_tool_path(dir: &Path) -> std::ffi::OsString {
    let mut paths = vec![dir.to_path_buf()];
    paths.extend(["/usr/local/bin", "/usr/bin", "/bin"].map(std::path::PathBuf::from));
    std::env::join_paths(paths).expect("join PATH")
}

struct RollbackFixture {
    dir: tempfile::TempDir,
}

impl RollbackFixture {
    fn new(history: &str, live: &str, manifest: Result<&str, &str>) -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let history_path = dir.path().join("history.json");
        let manifest_path = dir.path().join("manifest.yaml");
        let manifest_error_path = dir.path().join("manifest.err");
        let helm_log = dir.path().join("helm-argv.log");
        let kubectl_log = dir.path().join("kubectl-argv.log");
        fs::write(&history_path, history).expect("write history");
        let manifest_action = match manifest {
            Ok(rendered) => {
                fs::write(&manifest_path, rendered).expect("write manifest");
                format!("cat '{}'", manifest_path.display())
            }
            Err(error) => {
                fs::write(&manifest_error_path, error).expect("write manifest error");
                format!("cat '{}' >&2; exit 1", manifest_error_path.display())
            }
        };
        test_executable::install_in(
            dir.path(),
            "helm",
            &format!(
                "#!/bin/sh\n\
                 echo \"$*\" >> '{helm_log}'\n\
                 case \"$1:$2\" in\n\
                 history:*) cat '{history}' ;;\n\
                 get:values) echo '{{\"agentSandbox\":{{\"deploy\":false}}}}' ;;\n\
                 get:manifest) if [ -f '{dir}/manifest-'\"$7\"'.yaml' ]; then cat '{dir}/manifest-'\"$7\"'.yaml'; else {manifest_action}; fi ;;\n\
                 rollback:*) echo 'Rollback was a success.' ;;\n\
                 *) echo \"unexpected helm invocation: $*\" >&2; exit 1 ;;\n\
                 esac\n",
                helm_log = helm_log.display(),
                history = history_path.display(),
                dir = dir.path().display(),
            ),
        );
        test_executable::install_in(
            dir.path(),
            "kubectl",
            &format!(
                "#!/bin/sh\n\
                 echo \"$*\" >> '{kubectl_log}'\n\
                 echo '{live} (head)'\n",
                kubectl_log = kubectl_log.display(),
            ),
        );
        Self { dir }
    }

    /// Serve `rendered` for `helm get manifest --revision <revision>` only; other
    /// revisions keep the shared manifest.
    fn with_revision_manifest(self, revision: u32, rendered: &str) -> Self {
        fs::write(
            self.dir.path().join(format!("manifest-{revision}.yaml")),
            rendered,
        )
        .expect("write revision manifest");
        self
    }

    fn run(&self, extra: &[&str]) -> Output {
        let home = self.dir.path().join("home");
        let kubeconfig = home.join(".kube").join("config");
        fs::create_dir_all(home.join(".kube")).expect("create private kubeconfig directory");
        fs::write(&kubeconfig, "").expect("write empty kubeconfig");
        let mut cmd = std::process::Command::new(env!("CARGO_BIN_EXE_curie"));
        cmd.args(["cluster", "rollback"])
            .args(["--namespace", "agent-ns", "--release", "prod-release"])
            .args(["--yes", "--json"])
            .args(extra)
            .env("PATH", fake_tool_path(self.dir.path()))
            .env("HOME", &home)
            .env("KUBECONFIG", &kubeconfig)
            .env("TMPDIR", self.dir.path())
            .env("NO_COLOR", "1");
        cmd.output().expect("run curie cluster rollback")
    }

    /// Same command as `run` but without `--json`, so the human error
    /// presenter (stderr `Error: <message>`) is what the caller observes.
    fn run_human(&self, extra: &[&str]) -> Output {
        let home = self.dir.path().join("home");
        let kubeconfig = home.join(".kube").join("config");
        fs::create_dir_all(home.join(".kube")).expect("create private kubeconfig directory");
        fs::write(&kubeconfig, "").expect("write empty kubeconfig");
        let mut cmd = std::process::Command::new(env!("CARGO_BIN_EXE_curie"));
        cmd.args(["cluster", "rollback"])
            .args(["--namespace", "agent-ns", "--release", "prod-release"])
            .args(["--yes"])
            .args(extra)
            .env("PATH", fake_tool_path(self.dir.path()))
            .env("HOME", &home)
            .env("KUBECONFIG", &kubeconfig)
            .env("TMPDIR", self.dir.path())
            .env("NO_COLOR", "1");
        cmd.output().expect("run curie cluster rollback")
    }

    fn helm_log(&self) -> String {
        fs::read_to_string(self.dir.path().join("helm-argv.log")).unwrap_or_default()
    }

    fn kubectl_log(&self) -> String {
        fs::read_to_string(self.dir.path().join("kubectl-argv.log")).unwrap_or_default()
    }

    fn assert_no_mutation(&self) {
        let helm = self.helm_log();
        assert!(
            !helm.lines().any(|line| line.starts_with("rollback ")),
            "refusal must not invoke helm rollback: {helm}"
        );
        let kubectl = self.kubectl_log();
        for verb in ["rollout", "scale", "patch", "delete", "apply", "replace"] {
            assert!(
                !kubectl.split_whitespace().any(|token| token == verb),
                "refusal must not mutate workloads with {verb}: {kubectl}"
            );
        }
    }
}

fn json_payload(output: &Output) -> serde_json::Value {
    let stdout = String::from_utf8_lossy(&output.stdout);
    serde_json::from_str(stdout.trim()).unwrap_or_else(|error| {
        panic!(
            "expected JSON output, got stdout={stdout:?} stderr={:?}: {error}",
            String::from_utf8_lossy(&output.stderr)
        )
    })
}

/// Issue #2296 history: a failed Helm revision sits between 0.8.4 and 0.8.5,
/// so the status filter still has something to skip, and 0.8.4 is the status-
/// eligible target.
fn issue_2296_history_json() -> &'static str {
    r#"[
      {"revision":1,"status":"superseded","chart":"curie-0.8.4","app_version":"0.8.4","description":"Upgrade complete"},
      {"revision":2,"status":"failed","chart":"curie-0.8.5","app_version":"0.8.5","description":"RuntimeClass \"gvisor\" not found"},
      {"revision":3,"status":"deployed","chart":"curie-0.8.5","app_version":"0.8.5","description":"Upgrade complete"}
    ]"#
}

fn revision(revision: u32, status: &str, chart: &str) -> HelmRevision {
    HelmRevision {
        revision,
        status: status.to_string(),
        chart: chart.to_string(),
        app_version: String::new(),
        description: "Upgrade complete".to_string(),
    }
}

/// THE REGRESSION TEST for the status half of #2296: schema compatibility is
/// an additional gate, not a replacement. On the incident history the #1899
/// selector still lands on Helm revision 1 (0.8.4) and reports that it skipped
/// the failed 2.
#[test]
fn status_filter_still_selects_the_superseded_v084_revision() {
    let history = parse_helm_history(issue_2296_history_json()).expect("history parses");
    let choice = select_rollback_revision(&history)
        .expect("selectable")
        .require_eligible()
        .expect("0.8.4 is deployed/superseded");
    assert_eq!(choice.to_revision, 1, "status-safe target is 0.8.4");
    assert_eq!(choice.from_revision, 3);
    assert_eq!(
        choice.skipped,
        vec![2],
        "failed Helm revision 2 is still skipped"
    );
    assert!(!choice.forced);
}

/// Same selector with no schema gate would still pick 0.8.4 when a failed
/// revision is the one bare helm would target. Pins that we did not fold
/// schema checks into eligibility status.
#[test]
fn a_failed_helm_revision_is_still_not_a_schema_question() {
    let history = vec![
        revision(1, "superseded", "curie-0.8.4"),
        revision(2, "failed", "curie-0.8.5"),
        revision(3, "deployed", "curie-0.8.5"),
    ];
    let choice = select_rollback_revision(&history)
        .expect("selectable")
        .require_eligible()
        .expect("eligible");
    assert_eq!(choice.to_revision, 1);
    assert_eq!(choice.skipped, vec![2]);
}

/// THE REGRESSION TEST for #2296 plus the negative control. It holds
/// `support::ENV_LOCK` while it mutates PATH and the fake-tool env (same
/// discipline as `cluster_rollback.rs`).
#[tokio::test]
async fn v085_revision_0039_to_v084_is_refused_before_helm_mutates() {
    let _env = crate::support::ENV_LOCK.lock().await;
    let dir = tempfile::tempdir().expect("tempdir");
    let history_json = dir.path().join("history.json");
    fs::write(&history_json, issue_2296_history_json()).expect("write history");
    let rollback_log = dir.path().join("rollback-argv.log");
    let kubectl_log = dir.path().join("kubectl-argv.log");
    std::env::set_var("FAKE_HELM_HISTORY", &history_json);
    std::env::set_var("FAKE_HELM_ROLLBACK_LOG", &rollback_log);
    std::env::set_var("FAKE_KUBECTL_LOG", &kubectl_log);

    test_executable::install_in(
        dir.path(),
        "helm",
        "#!/bin/sh\n\
         echo \"$*\" >> \"$FAKE_HELM_ROLLBACK_LOG\"\n\
         case \"$1\" in\n\
         history) cat \"$FAKE_HELM_HISTORY\" ;;\n\
         get) if [ \"$2\" = values ]; then echo '{\"agentSandbox\":{\"deploy\":false}}'; else echo 'schema gate read must be disabled' >&2; exit 1; fi ;;\n\
         rollback) echo 'Rollback was a success.' ;;\n\
         *) echo \"unexpected helm verb: $1\" >&2; exit 1 ;;\n\
         esac\n",
    );
    // Probe stdout is only the alembic current line. Stderr plants a DSN so a
    // leak in the refusal would fail the redaction assertion below.
    test_executable::install_in(
        dir.path(),
        "kubectl",
        "#!/bin/sh\n\
         echo \"$*\" >> \"$FAKE_KUBECTL_LOG\"\n\
         echo 'postgresql://curie:secret-password@postgres:5432/curie' >&2\n\
         echo '0039 (head)'\n",
    );

    let existing = std::env::var_os("PATH").unwrap_or_default();
    let mut paths = vec![dir.path().to_path_buf()];
    paths.extend(std::env::split_paths(&existing));
    std::env::set_var("PATH", std::env::join_paths(paths).expect("join PATH"));

    let err = rollback(rollback_opts())
        .await
        .expect_err("0.8.4 cannot start against live revision 0039");
    let shown = err.to_string();
    assert!(
        shown.contains("0039") && shown.contains("0.8.4"),
        "the refusal must name the live revision and the incompatible target: {shown}"
    );
    assert!(
        shown.contains("0038") || shown.contains("schema"),
        "the refusal must name the compatibility boundary: {shown}"
    );
    let (_class, fix) = classify(&err);
    let fix = fix.unwrap_or_default();
    assert!(
        fix.contains("0.8.5"),
        "the newest safe fail-forward application version is 0.8.5: {fix}"
    );
    assert!(
        !shown.contains("secret-password")
            && !shown.contains("postgresql://")
            && !fix.contains("secret-password"),
        "the refusal must not leak the probe DSN: shown={shown} fix={fix}"
    );
    let first_helm_log = fs::read_to_string(&rollback_log).unwrap_or_default();
    assert!(
        !first_helm_log
            .lines()
            .any(|line| line.starts_with("rollback ")),
        "helm rollback must not have been invoked: {first_helm_log}"
    );
    let kubectl = fs::read_to_string(&kubectl_log).unwrap_or_default();
    assert!(
        kubectl.contains("exec"),
        "the gate must have probed the live revision: {kubectl}"
    );
    for verb in ["rollout", "scale", "patch", "delete", "apply", "replace"] {
        assert!(
            !kubectl.split_whitespace().any(|token| token == verb),
            "refused rollback must not mutate workloads ({verb}): {kubectl}"
        );
    }

    // Negative control: an ambiguous target still performs no retained
    // manifest read when the whole schema gate is disabled. The refused run
    // above may read the manifest after its catalog refusal (#4230), so the
    // log starts empty here.
    fs::write(&rollback_log, "").expect("reset helm log");
    fs::write(&history_json, two_revision_history("0.8.9", "0.9.0"))
        .expect("write ambiguous history");
    let mut opts = rollback_opts();
    opts.disable_schema_gate = true;
    let out = rollback(opts)
        .await
        .expect("without the schema gate the status filter admits 0.8.9");
    match out {
        ClusterRollbackOutput::RolledBack {
            to_revision,
            skipped,
            ..
        } => {
            assert_eq!(to_revision, 1, "status eligible target is v0.8.9");
            assert!(skipped.is_empty());
        }
        other => panic!("expected a completed rollback, got {other:?}"),
    }
    let logged = fs::read_to_string(&rollback_log).expect("helm rollback ran");
    assert!(
        logged
            .lines()
            .any(|line| line == "rollback prod-release 1 -n agent-ns"),
        "removing the schema gate must allow the unsafe helm rollback: {logged}"
    );
    assert!(
        !logged.lines().any(|line| line.starts_with("get manifest ")),
        "the disabled schema gate must not inspect retained manifests: {logged}"
    );

    match std::env::var_os("PATH") {
        Some(_) => std::env::set_var("PATH", existing),
        None => std::env::remove_var("PATH"),
    }
}

#[test]
fn published_v089_without_labeled_metadata_refuses_live_0044_before_mutation() {
    let history = two_revision_history("v0.8.9", "0.9.0");
    let manifest = "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: byo-config\n  labels:\n    app.kubernetes.io/component: api\ndata:\n  note: no schema metadata\n";
    let fixture = RollbackFixture::new(&history, "0044", Ok(manifest));
    let output = fixture.run(&[]);
    assert!(!output.status.success(), "published 0.8.9 must be refused");
    let payload = json_payload(&output);
    let error = payload["error"].as_str().unwrap_or_default();
    assert!(
        error.contains("0.8.9") && error.contains("0039") && error.contains("0044"),
        "refusal must name 0.8.9, published head 0039, and live head 0044: {payload}"
    );
    let fix = payload["fix"].as_str().unwrap_or_default();
    assert!(
        fix.contains("fail forward to application 0.9.0"),
        "published refusal must lead with the safe fail forward path: {payload}"
    );
    assert!(
        !fix.contains("repair") && !fix.contains("retry"),
        "successfully classified published metadata must not suggest repair or retry: {payload}"
    );
    assert!(
        fix.contains("helm get manifest prod-release -n agent-ns --revision 1"),
        "published classification must explain how to inspect the retained manifest: {payload}"
    );
    assert!(
        fix.contains("absent") && fix.contains("published") && fix.contains("0039"),
        "published classification must explain that absent labeled metadata selects the catalog head: {payload}"
    );
    assert!(
        fix.contains("helm rollback prod-release 1 -n agent-ns")
            && fix.contains("operator")
            && fix.contains("risk"),
        "refusal must preserve the explicit operator owned raw Helm escape: {payload}"
    );
    assert!(
        fixture
            .helm_log()
            .contains("get manifest prod-release -n agent-ns --revision 1"),
        "selected retained manifest was not inspected: {}",
        fixture.helm_log()
    );
    fixture.assert_no_mutation();
}

#[test]
fn historical_v089_candidate_enforces_its_complete_window() {
    let history = two_revision_history("v0.8.9", "0.9.0");
    let manifest = compatibility_manifest("candidate", "0.8.9", "0044", "0044");
    let compatible = RollbackFixture::new(&history, "0044", Ok(&manifest));
    let output = compatible.run(&[]);
    assert!(
        output.status.success(),
        "known candidate window should roll back: {}",
        String::from_utf8_lossy(&output.stdout)
    );
    assert_eq!(json_payload(&output)["rolled_back"], true);
    assert!(compatible
        .helm_log()
        .lines()
        .any(|line| line == "rollback prod-release 1 -n agent-ns"));

    let below_floor = RollbackFixture::new(&history, "0039", Ok(&manifest));
    let output = below_floor.run(&[]);
    assert!(
        !output.status.success(),
        "candidate floor 0044 must refuse 0039"
    );
    let payload = json_payload(&output);
    let error = payload["error"].as_str().unwrap_or_default();
    assert!(
        error.contains("0044") && error.contains("0039"),
        "{payload}"
    );
    below_floor.assert_no_mutation();
}

#[test]
fn ambiguous_v089_metadata_failures_refuse_without_mutation() {
    let history = two_revision_history("0.8.9", "0.9.0");
    let first = compatibility_manifest("first", "0.8.9", "0044", "0044");
    let conflicting = format!(
        "{first}\n---\n{}",
        compatibility_manifest("second", "0.8.9", "0039", "0044")
    );
    let cases = vec![
        ("invalid yaml", "apiVersion: [".to_string()),
        (
            "labeled missing payload",
            "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: missing\n  labels:\n    app.kubernetes.io/component: schema-compat\ndata: {}\n".to_string(),
        ),
        (
            "malformed payload",
            "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: malformed\n  labels:\n    app.kubernetes.io/component: schema-compat\ndata:\n  application-version: \"0.8.9\"\n  compatibility.json: \"not json\"\n".to_string(),
        ),
        (
            "application version mismatch",
            compatibility_manifest("mismatch", "0.8.8", "0044", "0044"),
        ),
        ("conflicting metadata", conflicting),
        (
            "unknown minimum",
            compatibility_manifest("unknown-min", "0.8.9", "9998", "0044"),
        ),
        (
            "unknown head",
            compatibility_manifest("unknown-head", "0.8.9", "0044", "9999"),
        ),
    ];
    for (name, manifest) in cases {
        let fixture = RollbackFixture::new(&history, "0044", Ok(&manifest));
        let output = fixture.run(&[]);
        assert!(
            !output.status.success(),
            "{name} must fail closed: stdout={} stderr={}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        fixture.assert_no_mutation();
    }

    let read_failure = RollbackFixture::new(
        &history,
        "0044",
        Err("postgresql://curie:secret-password@postgres:5432/curie"),
    );
    let output = read_failure.run(&[]);
    assert!(
        !output.status.success(),
        "manifest read failure must refuse"
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    let payload = json_payload(&output);
    let fix = payload["fix"].as_str().unwrap_or_default();
    assert!(fix.contains("helm get manifest prod-release -n agent-ns --revision 1"));
    assert!(fix.contains("0039") && fix.contains("absent") && fix.contains("published"));
    assert!(fix.contains("repair") && fix.contains("retry"));
    assert!(fix.contains("helm rollback prod-release 1 -n agent-ns") && fix.contains("risk"));
    assert!(!stdout.contains("secret-password") && !stderr.contains("secret-password"));
    assert!(!stdout.contains("postgresql://") && !stderr.contains("postgresql://"));
    read_failure.assert_no_mutation();
}

#[test]
fn identical_candidate_metadata_is_accepted() {
    let history = two_revision_history("0.8.9", "0.9.0");
    let manifest = format!(
        "{}\n---\n{}",
        compatibility_manifest("first", "v0.8.9", "0044", "0044"),
        compatibility_manifest("second", "0.8.9", "0044", "0044")
    );
    let fixture = RollbackFixture::new(&history, "0044", Ok(&manifest));
    let output = fixture.run(&[]);
    assert!(output.status.success(), "identical metadata must agree");
    assert_eq!(json_payload(&output)["rolled_back"], true);
}

#[test]
fn unambiguous_v090_does_not_read_retained_manifest() {
    let history = two_revision_history("0.9.0", "0.9.1");
    let fixture = RollbackFixture::new(&history, "0044", Err("must not read manifest"));
    let output = fixture.run(&[]);
    assert!(
        output.status.success(),
        "unambiguous 0.9.0 must remain supported"
    );
    let log = fixture.helm_log();
    assert!(!log.lines().any(|line| line.starts_with("get manifest ")));
    assert!(log
        .lines()
        .any(|line| line == "rollback prod-release 1 -n agent-ns"));
}

fn run_rollback_json(dir: &Path) -> std::process::Output {
    let home = dir.join("home");
    let kubeconfig = home.join(".kube").join("config");
    fs::create_dir_all(home.join(".kube")).expect("create private kubeconfig directory");
    fs::write(&kubeconfig, "").expect("write empty kubeconfig");
    std::process::Command::new(env!("CARGO_BIN_EXE_curie"))
        .args(["cluster", "rollback"])
        .args(["--namespace", "agent-ns", "--release", "prod-release"])
        .args(["--yes", "--json"])
        .env("PATH", fake_tool_path(dir))
        .env("HOME", &home)
        .env("KUBECONFIG", &kubeconfig)
        .env("TMPDIR", dir)
        .env("NO_COLOR", "1")
        .output()
        .expect("run curie cluster rollback --json")
}

/// Agent-facing `--json` refusal is nonzero, names the fail-forward version,
/// and stays inside the generic error schema (no DSN).
#[test]
fn json_refusal_is_nonzero_actionable_and_redacted() {
    let dir = tempfile::tempdir().expect("tempdir");
    let history = dir.path().join("history.json");
    fs::write(&history, issue_2296_history_json()).expect("write history");
    test_executable::install_in(
        dir.path(),
        "helm",
        &format!(
            "#!/bin/sh\n\
             echo \"$*\" >> '{log}'\n\
             case \"$1\" in\n\
             history) cat '{history}' ;;\n\
             rollback) echo rollback-ran >> '{log}'; echo 'Rollback was a success.' ;;\n\
             *) echo \"unexpected helm verb: $1\" >&2; exit 1 ;;\n\
             esac\n",
            log = dir.path().join("helm-argv.log").display(),
            history = history.display(),
        ),
    );
    test_executable::install_in(
        dir.path(),
        "kubectl",
        "#!/bin/sh\necho 'postgresql://curie:secret-password@postgres:5432/curie' >&2\necho '0039 (head)'\n",
    );
    let out = run_rollback_json(dir.path());
    assert!(
        !out.status.success(),
        "incompatible rollback must be nonzero"
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    let payload: serde_json::Value = serde_json::from_str(stdout.trim()).expect("error json");
    let error = payload["error"].as_str().unwrap_or_default();
    let fix = payload["fix"].as_str().unwrap_or_default();
    assert!(
        error.contains("0039") && error.contains("0.8.4"),
        "{payload}"
    );
    assert!(fix.contains("0.8.5"), "{payload}");
    assert!(
        !stdout.contains("secret-password") && !stdout.contains("postgresql://"),
        "json refusal leaked a DSN: {stdout}"
    );
    let helm_log = fs::read_to_string(dir.path().join("helm-argv.log")).unwrap_or_default();
    assert!(
        !helm_log.contains("rollback-ran") && !helm_log.contains("rollback prod-release"),
        "json refusal must not invoke helm rollback: {helm_log}"
    );
}

/// Unlabeled retained manifest: no schema-compat ConfigMap is declared.
const UNLABELED_MANIFEST: &str = "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: byo-config\n  labels:\n    app.kubernetes.io/component: api\ndata:\n  note: no schema metadata\n";

/// A refused rollback whose target's catalog window is not ambiguous must
/// return the plain catalog refusal: the original message, the fail forward
/// fix with no retained-manifest guidance, and no mutation.
fn assert_original_catalog_refusal(
    fixture: &RollbackFixture,
    output: &Output,
    target: &str,
    live: &str,
    catalog_head: &str,
    expected_fix: &str,
) {
    assert!(
        !output.status.success(),
        "rollback to {target} with live {live} must be refused: stdout={} stderr={}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let payload = json_payload(output);
    let error = payload["error"].as_str().unwrap_or_default();
    assert!(
        error.contains(&format!(
            "refusing rollback to application {target}: live database revision {live} is outside its declared schema range (head {catalog_head})"
        )),
        "refusal must be the original catalog message: {payload}"
    );
    let fix = payload["fix"].as_str().unwrap_or_default();
    assert_eq!(
        fix, expected_fix,
        "refusal fix must be the plain catalog fail forward fix: {payload}"
    );
    fixture.assert_no_mutation();
}

/// #4230 AC7(a): a main-built 0.12.1 revision whose own schema-compat metadata
/// declares 0076..0081 can start against live 0081, so rollback proceeds even
/// though the released 0.12.1 catalog window ends at 0076.
#[test]
fn main_built_v0121_ahead_of_its_release_rolls_back_by_declared_window() {
    let history = two_revision_history("0.12.1", "0.12.2");
    let manifest = compatibility_manifest("prod-release-schema-compat", "0.12.1", "0076", "0081");
    let fixture = RollbackFixture::new(&history, "0081", Ok(&manifest));
    let output = fixture.run(&[]);
    assert!(
        output.status.success(),
        "declared 0076..0081 window admits live 0081: stdout={} stderr={}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(json_payload(&output)["rolled_back"], true);
    let log = fixture.helm_log();
    assert!(
        log.lines()
            .any(|line| line == "get manifest prod-release -n agent-ns --revision 1"),
        "the refused catalog window must trigger a retained manifest read: {log}"
    );
    assert!(
        log.lines()
            .any(|line| line == "rollback prod-release 1 -n agent-ns"),
        "the admitted target must be rolled back: {log}"
    );
}

/// #4230 AC7(b): without a labeled schema-compat ConfigMap the release build
/// is judged by its catalog window and refused.
#[test]
fn v0121_without_labeled_metadata_keeps_the_catalog_refusal() {
    let history = two_revision_history("0.12.1", "0.12.2");
    let fixture = RollbackFixture::new(&history, "0081", Ok(UNLABELED_MANIFEST));
    let output = fixture.run(&[]);
    assert_original_catalog_refusal(
        &fixture,
        &output,
        "0.12.1",
        "0081",
        "0076",
        "fail forward to application 0.12.2, which can start against revision 0081",
    );
}

/// #4230 AC7(c): the published v0.10.2 chart declares head 0061, earlier than
/// its catalog head 0062, so the declared window never replaces the catalog
/// window and the original refusal stands.
#[test]
fn published_v0102_declared_head_earlier_than_catalog_keeps_the_catalog_refusal() {
    let history = two_revision_history("0.10.2", "0.10.3");
    let manifest = compatibility_manifest("prod-release-schema-compat", "0.10.2", "0060", "0061");
    let fixture = RollbackFixture::new(&history, "0063", Ok(&manifest));
    let output = fixture.run(&[]);
    assert_original_catalog_refusal(
        &fixture,
        &output,
        "0.10.2",
        "0063",
        "0062",
        "fail forward to application 0.10.3, which can start against revision 0063",
    );
}

/// #4230 AC7(d): a failed retained manifest read returns the original catalog
/// refusal, not a manifest read error.
#[test]
fn v0121_manifest_read_failure_keeps_the_catalog_refusal() {
    let history = two_revision_history("0.12.1", "0.12.2");
    let fixture = RollbackFixture::new(&history, "0081", Err("boom"));
    let output = fixture.run(&[]);
    assert_original_catalog_refusal(
        &fixture,
        &output,
        "0.12.1",
        "0081",
        "0076",
        "fail forward to application 0.12.2, which can start against revision 0081",
    );
    let payload = json_payload(&output);
    assert!(
        !payload["error"]
            .as_str()
            .unwrap_or_default()
            .contains("boom"),
        "the manifest read error must not replace the catalog refusal: {payload}"
    );
}

/// #4230 Decision 12: a later declared head that still excludes the live
/// revision returns the original catalog refusal.
#[test]
fn v0121_declared_window_that_still_excludes_live_keeps_the_catalog_refusal() {
    let history = two_revision_history("0.12.1", "0.12.2");
    let manifest = compatibility_manifest("prod-release-schema-compat", "0.12.1", "0076", "0080");
    let fixture = RollbackFixture::new(&history, "0081", Ok(&manifest));
    let output = fixture.run(&[]);
    assert_original_catalog_refusal(
        &fixture,
        &output,
        "0.12.1",
        "0081",
        "0076",
        "fail forward to application 0.12.2, which can start against revision 0081",
    );
}

/// A chart packaged from this tree under the released 0.10.0 version declares
/// the candidate head, which no build cut before 0.10.1 could carry. The
/// declared window is past the next release's head, so the catalog refusal
/// stands. This is the shape the cluster upgrade matrix's guarded rollback
/// drives on kind.
#[test]
fn chart_packaged_from_a_newer_tree_under_v0100_keeps_the_catalog_refusal() {
    let history = two_revision_history("0.10.0", "0.10.1");
    let manifest = compatibility_manifest("prod-release-schema-compat", "0.10.0", "0076", "0081");
    let fixture = RollbackFixture::new(&history, "0081", Ok(&manifest));
    let output = fixture.run(&[]);
    assert_original_catalog_refusal(
        &fixture,
        &output,
        "0.10.0",
        "0081",
        "0058",
        "no catalogued application version in this release history can start against revision 0081; stay on the current revision",
    );
    let log = fixture.helm_log();
    assert!(
        log.lines()
            .any(|line| line == "get manifest prod-release -n agent-ns --revision 1"),
        "the refusal must come from the declared window bound, not a skipped manifest read: {log}"
    );
}

/// A build cut between 0.10.1 and 0.10.2 declares a head up to 0.10.2's
/// catalog head 0062, so an older release line is admitted the same way as
/// the newest one.
#[test]
fn main_built_v0101_before_the_next_release_rolls_back_by_declared_window() {
    let history = two_revision_history("0.10.1", "0.10.2");
    let manifest = compatibility_manifest("prod-release-schema-compat", "0.10.1", "0045", "0060");
    let fixture = RollbackFixture::new(&history, "0060", Ok(&manifest));
    let output = fixture.run(&[]);
    assert!(
        output.status.success(),
        "declared 0045..0060 window admits live 0060: stdout={} stderr={}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        fixture
            .helm_log()
            .lines()
            .any(|line| line == "rollback prod-release 1 -n agent-ns"),
        "the admitted target must be rolled back: {}",
        fixture.helm_log()
    );
}

const UNCATALOGUED_REFUSAL: &str =
    "refusing rollback to application sha-9249ff4: no declared schema range for that version";
const FORWARD_0093: &str =
    "fail forward to application 0.12.4, which can start against revision 0093";
const DRY_RUN_FIX: &str = "the newest safe fail-forward version depends on the live database revision; pass --live-schema-revision <id> to name it";
const NO_APP_VERSION: &str = "no application version on that revision";
const NO_APP_VERSION_FIX: &str = "fail forward to a revision whose app_version is catalogued";

/// Target revision 1 carries an uncatalogued sha build; revision 2 is 0.12.4.
fn uncatalogued_target_history() -> String {
    r#"[
      {"revision":1,"status":"superseded","chart":"curie-sha-9249ff4","app_version":"sha-9249ff4","description":"Upgrade complete"},
      {"revision":2,"status":"deployed","chart":"curie-0.12.4","app_version":"0.12.4","description":"Upgrade complete"}
    ]"#
    .to_string()
}

/// Target revision 1 has no app_version and a chart that is not `curie-<digit>`.
fn no_app_version_history() -> String {
    r#"[
      {"revision":1,"status":"superseded","chart":"custom-chart","app_version":"","description":"Upgrade complete"},
      {"revision":2,"status":"deployed","chart":"curie-0.12.4","app_version":"0.12.4","description":"Upgrade complete"}
    ]"#
    .to_string()
}

fn stderr_of(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

fn assert_only_history_reads(fixture: &RollbackFixture) {
    assert_eq!(fixture.kubectl_log(), "", "dry run must never run kubectl");
    let helm = fixture.helm_log();
    assert!(
        helm.lines().all(|line| line.starts_with("history ")),
        "dry run must only read helm history: {helm}"
    );
}

/// AC1: the human presenter prints only the message, so the message itself
/// must carry the fail-forward fix. The `--json` fix stays unchanged.
#[test]
fn human_schema_refusal_names_the_fail_forward_version() {
    let fixture = RollbackFixture::new(
        &uncatalogued_target_history(),
        "0093",
        Ok(UNLABELED_MANIFEST),
    );
    let output = fixture.run_human(&[]);
    assert_eq!(output.status.code(), Some(1), "{}", stderr_of(&output));
    let stderr = stderr_of(&output);
    assert!(stderr.contains(UNCATALOGUED_REFUSAL), "{stderr}");
    assert!(stderr.contains(FORWARD_0093), "{stderr}");
    fixture.assert_no_mutation();

    let json = fixture.run(&[]);
    assert_eq!(json.status.code(), Some(1));
    let payload = json_payload(&json);
    assert!(
        payload["error"]
            .as_str()
            .unwrap_or_default()
            .contains(UNCATALOGUED_REFUSAL),
        "{payload}"
    );
    assert_eq!(payload["fix"].as_str(), Some(FORWARD_0093), "{payload}");
    fixture.assert_no_mutation();
}

/// AC2: the live-outside-window refusal also carries its fix for humans.
#[test]
fn human_outside_window_refusal_names_the_fail_forward_version() {
    let history = two_revision_history("0.12.1", "0.12.2");
    let fixture = RollbackFixture::new(&history, "0081", Ok(UNLABELED_MANIFEST));
    let output = fixture.run_human(&[]);
    assert_eq!(output.status.code(), Some(1), "{}", stderr_of(&output));
    let stderr = stderr_of(&output);
    assert!(
        stderr.contains(
            "live database revision 0081 is outside its declared schema range (head 0076)"
        ),
        "{stderr}"
    );
    let forward = "fail forward to application 0.12.2, which can start against revision 0081";
    assert!(stderr.contains(forward), "{stderr}");
    fixture.assert_no_mutation();

    let json = fixture.run(&[]);
    assert_eq!(json.status.code(), Some(1));
    assert_eq!(json_payload(&json)["fix"].as_str(), Some(forward));
}

/// AC2: a target revision without an application version names the next step
/// in the human message, and keeps it in the `--json` fix.
#[test]
fn human_no_application_version_refusal_names_the_next_step() {
    let fixture = RollbackFixture::new(&no_app_version_history(), "0093", Ok(UNLABELED_MANIFEST));
    let output = fixture.run_human(&[]);
    assert_eq!(output.status.code(), Some(1), "{}", stderr_of(&output));
    let stderr = stderr_of(&output);
    assert!(stderr.contains(NO_APP_VERSION), "{stderr}");
    assert!(stderr.contains(NO_APP_VERSION_FIX), "{stderr}");
    fixture.assert_no_mutation();

    let json = fixture.run(&[]);
    assert_eq!(json.status.code(), Some(1));
    let payload = json_payload(&json);
    assert!(
        payload["fix"]
            .as_str()
            .unwrap_or_default()
            .contains(NO_APP_VERSION_FIX),
        "{payload}"
    );
}

/// AC3: the offline half of the gate runs under `--dry-run`: an uncatalogued
/// target is refused with no plan and no cluster access.
#[test]
fn dry_run_refuses_an_uncatalogued_target_without_cluster_access() {
    let fixture = RollbackFixture::new(
        &uncatalogued_target_history(),
        "0093",
        Ok(UNLABELED_MANIFEST),
    );
    let output = fixture.run_human(&["--dry-run"]);
    assert_eq!(output.status.code(), Some(1), "{}", stderr_of(&output));
    let stderr = stderr_of(&output);
    assert!(stderr.contains(UNCATALOGUED_REFUSAL), "{stderr}");
    assert!(
        stderr.contains("pass --live-schema-revision <id> to name it"),
        "{stderr}"
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        !stdout.contains("helm rollback"),
        "refused dry run must print no plan: {stdout}"
    );
    assert_only_history_reads(&fixture);

    let json = fixture.run(&["--dry-run"]);
    assert_eq!(json.status.code(), Some(1));
    let payload = json_payload(&json);
    assert_eq!(payload["fix"].as_str(), Some(DRY_RUN_FIX), "{payload}");
    assert!(payload.get("plan").is_none(), "{payload}");
    assert_only_history_reads(&fixture);
}

/// AC3: naming the live revision makes the dry-run fix the same fail-forward
/// version the real run computes, still without touching the cluster.
#[test]
fn dry_run_with_live_schema_revision_names_the_fail_forward_version() {
    let fixture = RollbackFixture::new(
        &uncatalogued_target_history(),
        "0093",
        Ok(UNLABELED_MANIFEST),
    );
    let output = fixture.run(&["--dry-run", "--live-schema-revision", "0093"]);
    assert_eq!(output.status.code(), Some(1));
    let payload = json_payload(&output);
    assert_eq!(payload["fix"].as_str(), Some(FORWARD_0093), "{payload}");
    assert_only_history_reads(&fixture);
    fixture.assert_no_mutation();
}

/// AC3: a target with no application version is refused by the dry run too.
#[test]
fn dry_run_refuses_a_target_with_no_application_version() {
    let fixture = RollbackFixture::new(&no_app_version_history(), "0093", Ok(UNLABELED_MANIFEST));
    let output = fixture.run(&["--dry-run"]);
    assert_eq!(output.status.code(), Some(1));
    let payload = json_payload(&output);
    assert!(
        payload["error"]
            .as_str()
            .unwrap_or_default()
            .contains(NO_APP_VERSION),
        "{payload}"
    );
    assert_eq!(fixture.kubectl_log(), "", "dry run must never run kubectl");
}

/// AC3 liveness: a dry run to a catalogued target still prints its plan, and
/// the live window check stays real-run only (0040 is below 0.12.3's 0076..0093).
#[test]
fn dry_run_to_a_catalogued_target_still_prints_its_plan() {
    let history = two_revision_history("0.12.3", "0.12.4");
    for extra in [
        &["--dry-run"][..],
        &["--dry-run", "--live-schema-revision", "0040"][..],
    ] {
        let fixture = RollbackFixture::new(&history, "0093", Ok(UNLABELED_MANIFEST));
        let output = fixture.run(extra);
        assert!(
            output.status.success(),
            "catalogued dry run must succeed ({extra:?}): stdout={} stderr={}",
            String::from_utf8_lossy(&output.stdout),
            stderr_of(&output)
        );
        let payload = json_payload(&output);
        assert_eq!(payload["dry_run"], true, "{payload}");
        let plan = payload["plan"].to_string();
        assert!(plan.contains("helm rollback prod-release 1"), "{payload}");
        assert_eq!(fixture.kubectl_log(), "", "dry run must never run kubectl");
        assert!(
            !fixture
                .helm_log()
                .lines()
                .any(|line| line.starts_with("rollback ")),
            "dry run must not roll back: {}",
            fixture.helm_log()
        );
    }
}

/// A malformed `--live-schema-revision` refuses a dry run even to a catalogued
/// target, as it refuses the real run, and still contacts no cluster.
#[test]
fn dry_run_refuses_a_malformed_live_schema_revision() {
    let history = two_revision_history("0.12.3", "0.12.4");
    let fixture = RollbackFixture::new(&history, "0093", Err("must not read manifest"));
    let output = fixture.run(&["--dry-run", "--live-schema-revision", "   "]);
    assert_eq!(output.status.code(), Some(1), "{}", stderr_of(&output));
    let payload = json_payload(&output);
    assert!(
        payload["error"]
            .as_str()
            .unwrap_or_default()
            .contains("--live-schema-revision did not contain a database revision"),
        "{payload}"
    );
    assert_eq!(
        payload["fix"], "pass a revision id such as 0039",
        "{payload}"
    );
    assert!(payload.get("plan").is_none(), "{payload}");
    assert_eq!(fixture.kubectl_log(), "", "dry run must never run kubectl");
    fixture.assert_no_mutation();
}

const NO_FORWARD_PREFIX: &str = "no catalogued application version in this release history";

/// The upgrade matrix `rollback-uncatalogued` history: a catalogued version,
/// an uncatalogued sha build the selector targets, then the catalogued version
/// again as the deployed revision.
fn build_between_history(app: &str, target_status: &str) -> String {
    format!(
        r#"[
          {{"revision":1,"status":"superseded","chart":"curie-{app}","app_version":"{app}","description":"Upgrade complete"}},
          {{"revision":2,"status":"{target_status}","chart":"curie-sha-4498fa0","app_version":"sha-4498fa0","description":"Upgrade complete"}},
          {{"revision":3,"status":"deployed","chart":"curie-{app}","app_version":"{app}","description":"Upgrade complete"}}
        ]"#
    )
}

fn manifest_reads(fixture: &RollbackFixture) -> Vec<String> {
    fixture
        .helm_log()
        .lines()
        .filter(|line| line.starts_with("get manifest "))
        .map(str::to_string)
        .collect()
}

/// Refused with exit 1 under `--json` and the human presenter, both carrying
/// `expected_fix`, and nothing mutated.
fn assert_refused_with_fix(fixture: &RollbackFixture, expected_fix: &str) {
    let json = fixture.run(&[]);
    assert_eq!(json.status.code(), Some(1), "{}", stderr_of(&json));
    let payload = json_payload(&json);
    assert!(
        payload["error"]
            .as_str()
            .unwrap_or_default()
            .contains("refusing rollback to application sha-4498fa0"),
        "{payload}"
    );
    assert_eq!(payload["fix"].as_str(), Some(expected_fix), "{payload}");
    fixture.assert_no_mutation();

    let human = fixture.run_human(&[]);
    assert_eq!(human.status.code(), Some(1), "{}", stderr_of(&human));
    let stderr = stderr_of(&human);
    assert!(stderr.contains(expected_fix), "{stderr}");
    fixture.assert_no_mutation();
}

/// The matrix scenario (rollback-uncatalogued): a chart packaged from this
/// checkout installs the checkout chart version with the packaged schema-compat
/// metadata, and the live database sits at that metadata's head. The deployed
/// build must be named as the fail-forward target, whether the catalog already
/// covers that head or only the build's own declared window does. Before the
/// fix, a head past the catalogued window (0109 against 0.13.1's 0108) named no
/// version at all.
#[test]
fn uncatalogued_target_names_the_checkout_build_at_its_own_head() {
    let chart_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../charts/curie");
    let chart = fs::read_to_string(chart_dir.join("Chart.yaml")).expect("read Chart.yaml");
    let version = chart
        .lines()
        .find_map(|line| line.strip_prefix("version:"))
        .map(str::trim)
        .expect("chart version");
    let packaged: serde_json::Value = serde_json::from_str(
        &fs::read_to_string(chart_dir.join("files/schema-compat.json"))
            .expect("read packaged schema-compat.json"),
    )
    .expect("packaged schema-compat.json parses");
    let schema_min = packaged["schema_min"].as_str().expect("schema_min");
    let schema_head = packaged["schema_head"].as_str().expect("schema_head");
    let manifest = compatibility_manifest(
        "prod-release-schema-compat",
        version,
        schema_min,
        schema_head,
    );
    let fixture = RollbackFixture::new(
        &build_between_history(version, "superseded"),
        schema_head,
        Ok(&manifest),
    );
    let catalog_covers_head =
        window_for(version).is_some_and(|window| live_in_window(schema_head, &window));
    let expected = if catalog_covers_head {
        format!(
            "fail forward to application {version}, which can start against revision {schema_head}"
        )
    } else {
        format!(
            "fail forward to application {version} using the build Helm revision 3 installed, which can start against revision {schema_head}"
        )
    };
    assert_refused_with_fix(&fixture, &expected);
    if !catalog_covers_head {
        assert_eq!(
            manifest_reads(&fixture),
            vec!["get manifest prod-release -n agent-ns --revision 3"; 2],
            "the newest revision of a version is read first and ends the search for it"
        );
    }
}

/// The same shape on a line whose next release is catalogued: a 0.10.2 build
/// declaring 0063 (0.10.3's head) is named, and an unlabeled newer revision of
/// the same version falls through to the older revision's build.
#[test]
fn uncatalogued_target_names_an_older_line_build_within_its_release() {
    let declared = compatibility_manifest("prod-release-schema-compat", "0.10.2", "0060", "0063");
    let fixture = RollbackFixture::new(
        &build_between_history("0.10.2", "superseded"),
        "0063",
        Ok(&declared),
    );
    assert_refused_with_fix(
        &fixture,
        "fail forward to application 0.10.2 using the build Helm revision 3 installed, which can start against revision 0063",
    );

    let fixture = RollbackFixture::new(
        &build_between_history("0.10.2", "superseded"),
        "0063",
        Ok(&declared),
    )
    .with_revision_manifest(3, UNLABELED_MANIFEST);
    assert_refused_with_fix(
        &fixture,
        "fail forward to application 0.10.2 using the build Helm revision 1 installed, which can start against revision 0063",
    );
}

/// Declared windows outside ADR 0142 bounds, or that do not contain live, are
/// never named; the refusal keeps the no-match text.
#[test]
fn history_builds_outside_their_bounds_are_not_named() {
    let cases = [
        // Head past 0.10.2's head 0062, the next release after 0.10.1.
        ("past next release head", "0.10.1", "0045", "0063", "0060"),
        // Declared window that ends before live.
        ("excludes live", "0.10.1", "0045", "0060", "0062"),
        // Head equal to 0.10.2's catalog head: a published artifact's own metadata.
        ("published head", "0.10.2", "0045", "0062", "0058"),
    ];
    for (name, app, min, head, live) in cases {
        let manifest = compatibility_manifest("prod-release-schema-compat", app, min, head);
        let fixture = RollbackFixture::new(
            &build_between_history(app, "superseded"),
            live,
            Ok(&manifest),
        );
        let output = fixture.run(&[]);
        assert_eq!(
            output.status.code(),
            Some(1),
            "{name}: {}",
            stderr_of(&output)
        );
        let payload = json_payload(&output);
        assert_eq!(
            payload["fix"].as_str(),
            Some(
                format!(
                    "{NO_FORWARD_PREFIX} can start against revision {live}; stay on the current revision"
                )
                .as_str()
            ),
            "{name}: {payload}"
        );
        assert!(
            manifest_reads(&fixture)
                .iter()
                .any(|line| line == "get manifest prod-release -n agent-ns --revision 3"),
            "{name}: the refusal must come from the declared window, not a skipped read: {}",
            fixture.helm_log()
        );
        fixture.assert_no_mutation();
    }
}

/// A revision Helm never finished applying is no evidence its build ran, so
/// its retained manifest is not read and it is never named.
#[test]
fn failed_history_build_is_not_named() {
    let history = r#"[
      {"revision":1,"status":"superseded","chart":"curie-sha-4498fa0","app_version":"sha-4498fa0","description":"Upgrade complete"},
      {"revision":2,"status":"failed","chart":"curie-0.10.2","app_version":"0.10.2","description":"Upgrade failed"},
      {"revision":3,"status":"deployed","chart":"curie-sha-5509fb1","app_version":"sha-5509fb1","description":"Upgrade complete"}
    ]"#;
    let manifest = compatibility_manifest("prod-release-schema-compat", "0.10.2", "0060", "0063");
    let fixture = RollbackFixture::new(history, "0063", Ok(&manifest));
    let output = fixture.run(&[]);
    assert_eq!(output.status.code(), Some(1), "{}", stderr_of(&output));
    let payload = json_payload(&output);
    assert_eq!(
        payload["fix"].as_str(),
        Some("no catalogued application version in this release history can start against revision 0063; stay on the current revision"),
        "{payload}"
    );
    assert!(
        manifest_reads(&fixture).is_empty(),
        "a failed revision's manifest must not be read: {}",
        fixture.helm_log()
    );
    fixture.assert_no_mutation();
}

/// Liveness: a catalogued version whose catalog window contains live keeps the
/// unchanged catalog wording, and its retained manifest is never read.
#[test]
fn catalog_fail_forward_reads_no_history_manifest() {
    let declared = compatibility_manifest("prod-release-schema-compat", "0.12.4", "0076", "0099");
    let fixture = RollbackFixture::new(&uncatalogued_target_history(), "0093", Ok(&declared));
    let output = fixture.run(&[]);
    assert_eq!(output.status.code(), Some(1), "{}", stderr_of(&output));
    assert_eq!(json_payload(&output)["fix"].as_str(), Some(FORWARD_0093));
    assert!(
        manifest_reads(&fixture).is_empty(),
        "a catalog match must not read retained manifests: {}",
        fixture.helm_log()
    );
    fixture.assert_no_mutation();

    // Outside-window path: only the target's own admission read happens.
    let fixture = RollbackFixture::new(
        &two_revision_history("0.12.1", "0.12.2"),
        "0081",
        Ok(UNLABELED_MANIFEST),
    );
    let output = fixture.run(&[]);
    assert_eq!(output.status.code(), Some(1), "{}", stderr_of(&output));
    assert_eq!(
        json_payload(&output)["fix"].as_str(),
        Some("fail forward to application 0.12.2, which can start against revision 0081")
    );
    assert_eq!(
        manifest_reads(&fixture),
        vec!["get manifest prod-release -n agent-ns --revision 1"],
        "{}",
        fixture.helm_log()
    );
    fixture.assert_no_mutation();
}
