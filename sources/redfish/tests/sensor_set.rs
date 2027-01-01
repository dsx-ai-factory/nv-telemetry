// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Sensors read as one acquisition: one round, one batch per domain, each
//! target's faults at its own position.

mod support;

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use nv_redfish_bmc_mock::Bmc;
use nv_redfish_bmc_mock::Error;
use nv_redfish_bmc_mock::Expect;
use nv_redfish_bmc_mock::ExpectedRequest;
use nv_telemetry_model::EndpointContext;
use nv_telemetry_model::NumericValue;
use nv_telemetry_model::Payload;
use nv_telemetry_model::Timestamp;
use nv_telemetry_redfish::SensorReadSet;
use nv_telemetry_redfish::WalkBudget;
use nv_telemetry_redfish::TRUNCATED_WALK_LOCATOR;
use nv_telemetry_source::acquire as run_acquisition;
use nv_telemetry_source::Acquired;
use nv_telemetry_source::AcquisitionFailure;
use nv_telemetry_source::AcquisitionFailureClass;
use nv_telemetry_source::ProjectionIssue;
use nv_telemetry_source::ProjectionIssueKind;

const CPU1: &str = "/redfish/v1/Chassis/1U/Sensors/CPU1Temp";
const CPU2: &str = "/redfish/v1/Chassis/1U/Sensors/CPU2Temp";
const NOMINAL: &str = include_str!("fixtures/sensor/nominal.json");
const NOMINAL_CPU2: &str = include_str!("fixtures/sensor/nominal-cpu2.json");

fn endpoint() -> EndpointContext {
    EndpointContext::builder()
        .endpoint_id("bmc-lab-07")
        .build()
        .expect("a valid endpoint")
}

fn at() -> Timestamp {
    Timestamp::new(1_785_621_243, 0).expect("a valid instant")
}

fn refused(uri: &str, status: u16) -> Expect<Error> {
    Expect {
        request: ExpectedRequest::Get {
            id: uri.to_owned().into(),
        },
        response: Err(Error::HttpStatus(status)),
    }
}

async fn run(
    answers: Vec<Expect<Error>>,
    set: impl FnOnce(SensorReadSet<support::MockTransport>) -> SensorReadSet<support::MockTransport>,
    targets: &[&str],
) -> Result<Acquired, AcquisitionFailure> {
    let bmc = Arc::new(Bmc::<Error>::default());
    for answer in answers {
        bmc.expect(answer);
    }
    let read = set(SensorReadSet::new(
        endpoint(),
        targets.iter().copied(),
        support::service(&bmc),
    ));
    run_acquisition(&read, at()).await
}

fn readings_count(acquired: &Acquired) -> (usize, usize) {
    acquired
        .batches()
        .iter()
        .find_map(|batch| match batch.payload() {
            Payload::Readings(readings) => {
                Some((readings.descriptors().len(), readings.samples().len()))
            }
            _ => None,
        })
        .unwrap_or_default()
}

#[tokio::test]
async fn a_set_is_one_acquisition_with_one_batch_per_domain() {
    let acquired = run(
        vec![Expect::get(CPU1, NOMINAL), Expect::get(CPU2, NOMINAL_CPU2)],
        |set| set,
        &[CPU1, CPU2, CPU1],
    )
    .await
    .expect("the device answered");

    assert_eq!(acquired.batches().len(), 3);
    assert!(acquired
        .batches()
        .iter()
        .all(|batch| batch.origin().request_class() == "sensor-set-read"
            && batch.origin().provider() == "redfish.sensor.odata"));
    assert_eq!(readings_count(&acquired), (2, 2));
    assert_eq!(acquired.issues(), &[]);
}

#[tokio::test]
async fn a_target_the_device_will_not_serve_is_recorded_and_the_rest_ship() {
    let acquired = run(
        vec![refused(CPU1, 404), Expect::get(CPU2, NOMINAL_CPU2)],
        |set| set,
        &[CPU1, CPU2],
    )
    .await
    .expect("the device answered");

    assert_eq!(readings_count(&acquired), (1, 1));
    let [issue] = acquired.issues() else {
        panic!("one issue, got {:?}", acquired.issues());
    };
    assert_eq!(issue.path(), "Targets[0]");
}

#[tokio::test]
async fn a_target_that_does_not_decode_names_the_property() {
    let mut malformed: serde_json::Value = serde_json::from_str(NOMINAL).expect("a sensor fixture");
    malformed["Reading"] = serde_json::Value::String("secret-ish".into());
    let acquired = run(
        vec![
            Expect::get(CPU1, malformed),
            Expect::get(CPU2, NOMINAL_CPU2),
        ],
        |set| set,
        &[CPU1, CPU2],
    )
    .await
    .expect("the device answered");

    assert_eq!(readings_count(&acquired), (1, 1));
    let [issue] = acquired.issues() else {
        panic!("one issue, got {:?}", acquired.issues());
    };
    assert_eq!(issue.path(), "Targets[0]");
    let ProjectionIssueKind::Invalid { detail } = issue.kind() else {
        panic!("an invalid target, got {issue:?}");
    };

    assert_eq!(
        detail,
        "target not read (Protocol): Redfish response did not match its schema at Reading"
    );
    assert!(!detail.contains("secret-ish"), "{detail}");
}

#[tokio::test]
async fn a_forbidden_target_is_recorded_and_the_rest_ship() {
    let acquired = run(
        vec![refused(CPU1, 403), Expect::get(CPU2, NOMINAL_CPU2)],
        |set| set.with_fan_out(NonZeroUsize::MIN),
        &[CPU1, CPU2],
    )
    .await
    .expect("a license or privilege refusal is the resource's, not the endpoint's");

    assert_eq!(readings_count(&acquired), (1, 1));
    let [issue] = acquired.issues() else {
        panic!("one issue, got {:?}", acquired.issues());
    };
    assert_eq!(issue.path(), "Targets[0]");
}

#[tokio::test]
async fn a_target_claiming_an_earlier_identity_is_dropped() {
    let acquired = run(
        vec![Expect::get(CPU1, NOMINAL), Expect::get(CPU2, NOMINAL)],
        |set| set,
        &[CPU1, CPU2],
    )
    .await
    .expect("the device answered");

    assert_eq!(readings_count(&acquired), (1, 1));
    assert_eq!(
        acquired.issues(),
        &[ProjectionIssue::invalid(
            "Targets[1]",
            "claims the identity of Targets[0]"
        )]
    );
}

#[tokio::test]
async fn a_target_that_times_out_is_recorded_and_the_rest_ship() {
    let acquired = run(
        vec![refused(CPU1, 408), Expect::get(CPU2, NOMINAL_CPU2)],
        |set| set.with_fan_out(NonZeroUsize::MIN),
        &[CPU1, CPU2],
    )
    .await
    .expect("the device answered the other target");

    assert_eq!(readings_count(&acquired), (1, 1));
    let [issue] = acquired.issues() else {
        panic!("one issue, got {:?}", acquired.issues());
    };
    assert_eq!(issue.path(), "Targets[0]");
}

#[tokio::test]
async fn a_set_where_no_target_answers_before_timing_out_fails() {
    let failure = run(
        vec![refused(CPU1, 408), refused(CPU2, 408)],
        |set| set,
        &[CPU1, CPU2],
    )
    .await
    .expect_err("no target answered");

    assert_eq!(failure.class(), AcquisitionFailureClass::Timeout);
}

#[tokio::test]
async fn an_endpoint_fault_fails_the_set() {
    let failure = run(
        vec![refused(CPU1, 401)],
        |set| set.with_fan_out(NonZeroUsize::MIN),
        &[CPU1, CPU2],
    )
    .await
    .expect_err("the endpoint refused the credentials");

    assert_eq!(failure.class(), AcquisitionFailureClass::Authentication);
}

#[tokio::test]
async fn a_spent_budget_ships_what_was_read_and_says_so() {
    let acquired = run(
        vec![Expect::get(CPU1, NOMINAL)],
        |set| set.with_budget(WalkBudget::new(1, Duration::from_secs(30))),
        &[CPU1, CPU2],
    )
    .await
    .expect("the device answered");

    assert_eq!(readings_count(&acquired), (1, 1));
    assert_eq!(
        acquired.issues(),
        &[ProjectionIssue::invalid(
            TRUNCATED_WALK_LOCATOR,
            "set read the first 1 of 2 targets: member budget spent"
        )]
    );
}

#[tokio::test]
async fn a_target_missing_its_required_id_does_not_discard_its_sibling() {
    let mut missing: serde_json::Value = serde_json::from_str(NOMINAL).expect("a sensor fixture");
    missing
        .as_object_mut()
        .expect("a sensor object")
        .remove("Id");

    let acquired = run(
        vec![Expect::get(CPU1, missing), Expect::get(CPU2, NOMINAL_CPU2)],
        |set| set.with_fan_out(NonZeroUsize::MIN),
        &[CPU1, CPU2],
    )
    .await
    .expect("the other target answered");

    assert_eq!(readings_count(&acquired), (1, 1));

    let samples: Vec<_> = acquired
        .batches()
        .iter()
        .flat_map(|batch| {
            if let Payload::Readings(readings) = batch.payload() {
                readings.samples()
            } else {
                &[]
            }
        })
        .map(|sample| (sample.key().subject().id(), sample.value()))
        .collect();

    assert_eq!(
        samples,
        [("CPU2Temp", &NumericValue::double(51.0).expect("finite"))]
    );

    let [issue] = acquired.issues() else {
        panic!("one issue, got {:?}", acquired.issues());
    };

    assert_eq!(issue.path(), "Targets[0]");

    let ProjectionIssueKind::Invalid { detail } = issue.kind() else {
        panic!("an invalid target, got {issue:?}");
    };

    assert_eq!(
        detail,
        "target not read (Protocol): Redfish response did not match its schema"
    );

    assert!(acquired
        .batches()
        .iter()
        .all(|batch| batch.coverage().completeness() == nv_telemetry_model::Completeness::Partial));
}

#[tokio::test]
async fn rejected_targets_and_an_unstarted_set_never_report_complete_empty_coverage() {
    for (answers, members, expected_paths) in [
        (
            vec![refused(CPU1, 403), refused(CPU2, 404)],
            2,
            vec!["Targets[0]", "Targets[1]"],
        ),
        (vec![], 0, vec![TRUNCATED_WALK_LOCATOR]),
    ] {
        let acquired = run(
            answers,
            |set| {
                set.with_fan_out(NonZeroUsize::MIN)
                    .with_budget(WalkBudget::new(members, Duration::from_secs(30)))
            },
            &[CPU1, CPU2],
        )
        .await
        .expect("device refusals and budget cuts are projection issues");

        assert!(acquired.batches().is_empty());

        assert_eq!(
            acquired
                .issues()
                .iter()
                .map(ProjectionIssue::path)
                .collect::<Vec<_>>(),
            expected_paths,
        );
    }
}
