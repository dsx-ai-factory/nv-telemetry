// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Sensor fixtures exercise both the source document and normalized observations.
//! The fixtures pass through the provider's transport, platform repairs, and
//! schema decoding. Projection tests check the batches and the exact issue list.

mod support;

use std::sync::Arc;
use std::sync::Mutex;

use nv_redfish_bmc_mock::Bmc;
use nv_redfish_bmc_mock::Expect;
use nv_redfish_bmc_mock::ExpectedRequest;
use nv_telemetry_model::Accumulation;
use nv_telemetry_model::Completeness;
use nv_telemetry_model::Coverage;
use nv_telemetry_model::EndpointContext;
use nv_telemetry_model::Inventory;
use nv_telemetry_model::InventoryItem;
use nv_telemetry_model::NumericValue;
use nv_telemetry_model::ObservationBatch;
use nv_telemetry_model::ObservationWindow;
use nv_telemetry_model::Origin;
use nv_telemetry_model::Payload;
use nv_telemetry_model::Reading;
use nv_telemetry_model::Readings;
use nv_telemetry_model::SignalDescriptor;
use nv_telemetry_model::SignalKey;
use nv_telemetry_model::StateObservation;
use nv_telemetry_model::States;
use nv_telemetry_model::Subject;
use nv_telemetry_model::Timestamp;
use nv_telemetry_model::Value;
use nv_telemetry_model::ValueRange;
use nv_telemetry_redfish::EventFrames;
use nv_telemetry_redfish::RedfishService;
use nv_telemetry_redfish::RedfishTransport;
use nv_telemetry_redfish::SensorRead;
use nv_telemetry_redfish::TransportFault;
use nv_telemetry_source::acquire as run_acquisition;
use nv_telemetry_source::Acquired;
use nv_telemetry_source::AcquisitionFailureClass;
use nv_telemetry_source::ProjectionIssue;
use serde_json::Value as Json;

const URI: &str = "/redfish/v1/Chassis/1U/Sensors/CPU1Temp";

fn at() -> Timestamp {
    Timestamp::new(1_785_621_243, 0).expect("a valid instant")
}

fn endpoint() -> EndpointContext {
    EndpointContext::builder()
        .endpoint_id("bmc-lab-07")
        .build()
        .expect("a valid endpoint")
}

/// Replays one fixture through the full provider and returns what it
/// acquired.
async fn acquire(uri: &str, fixture: &str) -> Acquired {
    let bmc = Arc::new(Bmc::<nv_redfish_bmc_mock::Error>::default());
    bmc.expect(Expect::get(uri, fixture));
    let read = SensorRead::new(endpoint(), uri, support::service(&bmc));
    run_acquisition(&read, at())
        .await
        .expect("the device answered")
}

struct RecordingTransport {
    inner: support::MockTransport,
    gets: Arc<Mutex<Vec<String>>>,
}

impl RedfishTransport for RecordingTransport {
    async fn get(&self, uri: &str) -> Result<Json, TransportFault> {
        self.gets.lock().expect("not poisoned").push(uri.to_owned());
        self.inner.get(uri).await
    }

    async fn events(
        &self,
        uri: &str,
        last_event_id: Option<&str>,
    ) -> Result<EventFrames, TransportFault> {
        self.inner.events(uri, last_event_id).await
    }
}

#[tokio::test]
async fn source_reads_preserve_response_fields_and_make_one_sensor_get_each() {
    let request_uri = "/redfish/v1/Chassis/1U/Sensors/Alias?$select=*";
    let root_uri = "/redfish/v1";
    let bmc = Arc::new(Bmc::<nv_redfish_bmc_mock::Error>::default());

    bmc.expect(Expect::get(
        root_uri,
        include_str!("fixtures/logs/service-root.json"),
    ));

    let gets = Arc::new(Mutex::new(Vec::new()));

    let service = Arc::new(RedfishService::new(RecordingTransport {
        inner: support::MockTransport::scripted(&bmc),
        gets: Arc::clone(&gets),
    }));

    let mut expected_gets = vec![root_uri];

    for fixture in [
        include_str!("fixtures/sensor/nominal.json"),
        include_str!("fixtures/sensor/energy-with-reset.json"),
        include_str!("fixtures/sensor/unknown-reading-type.json"),
        include_str!("fixtures/sensor/bare-minimum.json"),
    ] {
        bmc.expect(Expect::get(request_uri, fixture));
        let expected: Json = serde_json::from_str(fixture).expect("a sensor fixture");

        let source = service
            .read_sensor_source(request_uri)
            .await
            .expect("a decoded sensor");

        assert_eq!(source, expected);

        expected_gets.push(request_uri);
        assert_eq!(*gets.lock().expect("not poisoned"), expected_gets);
    }

    bmc.expect(Expect::get(
        URI,
        include_str!("fixtures/sensor/nominal.json"),
    ));

    let acquisition = SensorRead::new(endpoint(), URI, service);

    let acquired = run_acquisition(&acquisition, at())
        .await
        .expect("a normalized sensor observation");

    expected_gets.push(URI);

    assert_eq!(*gets.lock().expect("not poisoned"), expected_gets);

    assert_eq!(
        acquired.batches(),
        [
            readings_batch(nominal_descriptor(), Some(nominal_sample())),
            inventory_batch(NOMINAL_ITEM),
            states_batch(nominal_states()),
        ]
    );

    assert!(acquired.issues().is_empty());
}

#[tokio::test]
async fn source_read_returns_the_platform_repaired_document() {
    let bmc = Arc::new(Bmc::<nv_redfish_bmc_mock::Error>::default());

    let mut sensor: Json = serde_json::from_str(include_str!("fixtures/sensor/bare-minimum.json"))
        .expect("a sensor fixture");

    let inventory: Json = serde_json::from_str(include_str!(
        "fixtures/firmware/item-dell-release-date.json"
    ))
    .expect("a firmware inventory fixture");

    sensor["Oem"]["Dell"] = inventory;
    bmc.expect(Expect::get(URI, &sensor));

    let service = support::platform(
        &bmc,
        include_str!("fixtures/firmware/service-root-dell.json"),
    );

    // The Dell repair removes the invalid date from the typed OEM object.
    sensor["Oem"]["Dell"]
        .as_object_mut()
        .expect("an inventory resource")
        .remove("ReleaseDate");

    let source = service
        .read_sensor_source(URI)
        .await
        .expect("a decoded sensor");

    assert_eq!(source, sensor);
}

#[tokio::test]
async fn source_read_classifies_a_sensor_get_rejected_by_the_bmc() {
    let bmc = Arc::new(Bmc::<nv_redfish_bmc_mock::Error>::default());
    let service = support::service(&bmc);

    bmc.expect(Expect {
        request: ExpectedRequest::Get {
            id: URI.to_owned().into(),
        },
        response: Err(nv_redfish_bmc_mock::Error::HttpStatus(401)),
    });

    let failure = service
        .read_sensor_source(URI)
        .await
        .expect_err("the BMC rejected the sensor request");

    assert_eq!(failure.class(), AcquisitionFailureClass::Authentication);
    assert_eq!(failure.retryable(), Some(false));
    assert_eq!(failure.detail(), Some("HTTP 401"));
}

#[tokio::test]
async fn source_read_classifies_a_sensor_with_an_invalid_reading() {
    let bmc = Arc::new(Bmc::<nv_redfish_bmc_mock::Error>::default());

    let mut sensor: Json = serde_json::from_str(include_str!("fixtures/sensor/nominal.json"))
        .expect("a sensor fixture");

    sensor["Reading"] = Json::String("invalid".into());

    bmc.expect(Expect::get(URI, sensor));
    let service = support::service(&bmc);

    let failure = service
        .read_sensor_source(URI)
        .await
        .expect_err("Reading is not a number");

    assert_eq!(failure.class(), AcquisitionFailureClass::Protocol);
    assert_eq!(failure.retryable(), Some(false));

    assert_eq!(
        failure.detail(),
        Some("Redfish response did not match its schema")
    );
}

#[tokio::test]
async fn source_read_rejects_a_chassis_at_the_sensor_uri() {
    let bmc = Arc::new(Bmc::<nv_redfish_bmc_mock::Error>::default());

    bmc.expect(Expect::get(
        URI,
        include_str!("fixtures/chassis/bare-minimum.json"),
    ));

    let service = support::service(&bmc);

    let failure = service
        .read_sensor_source(URI)
        .await
        .expect_err("a Chassis is not a Sensor");

    assert_eq!(failure.class(), AcquisitionFailureClass::Protocol);
}

#[tokio::test]
async fn source_read_requires_a_versioned_sensor_type() {
    let bmc = Arc::new(Bmc::<nv_redfish_bmc_mock::Error>::default());
    let service = support::service(&bmc);

    for annotation in [
        Some("#Sensor.Other.Sensor"),
        Some("#Sensor.v1_2.Sensor"),
        Some("#Sensor.v1_a_0.Sensor"),
        None,
    ] {
        let mut sensor: Json =
            serde_json::from_str(include_str!("fixtures/sensor/bare-minimum.json"))
                .expect("a sensor fixture");

        let fields = sensor.as_object_mut().expect("a sensor object");

        if let Some(annotation) = annotation {
            fields.insert("@odata.type".to_owned(), Json::from(annotation));
        } else {
            fields.remove("@odata.type");
        }

        bmc.expect(Expect::get(URI, sensor));

        let failure = service
            .read_sensor_source(URI)
            .await
            .expect_err("the reply must identify a versioned Sensor type");

        assert_eq!(failure.class(), AcquisitionFailureClass::Protocol);
    }
}

fn subject() -> Subject {
    Subject::builder()
        .kind("sensor")
        .scope(vec!["1U".into()])
        .id("CPU1Temp")
        .build()
        .expect("a valid subject")
}

fn key() -> SignalKey {
    SignalKey::builder()
        .subject(subject())
        .build()
        .expect("a valid key")
}

fn double(value: f64) -> NumericValue {
    NumericValue::double(value).expect("finite")
}

fn batch(payload: Payload) -> ObservationBatch {
    ObservationBatch::builder()
        .endpoint(endpoint())
        .origin(
            Origin::builder()
                .provider("redfish.sensor.odata")
                .request_class("sensor-read")
                .build()
                .expect("a valid origin"),
        )
        .window(
            ObservationWindow::builder()
                .start(at())
                .build()
                .expect("a valid window"),
        )
        .coverage(
            Coverage::builder()
                .completeness(Completeness::Partial)
                .build()
                .expect("valid coverage"),
        )
        .payload(payload)
        .build()
        .expect("a valid batch")
}

/// The readings batch around one descriptor and its optional sample.
fn readings_batch(descriptor: SignalDescriptor, sample: Option<Reading>) -> ObservationBatch {
    batch(Payload::Readings(
        Readings::builder()
            .descriptors(vec![descriptor])
            .samples(sample.into_iter().collect())
            .build()
            .expect("a valid readings payload"),
    ))
}

fn states_batch(observations: Vec<StateObservation>) -> ObservationBatch {
    batch(Payload::States(
        States::builder()
            .observations(observations)
            .build()
            .expect("a valid states payload"),
    ))
}

/// The inventory batch around the sensor's one item, `attributes` as text.
fn inventory_batch(attributes: &[(&str, &str)]) -> ObservationBatch {
    let item = InventoryItem::builder()
        .subject(subject())
        .source_key(URI)
        .attributes(
            attributes
                .iter()
                .map(|(key, value)| {
                    (
                        (*key).to_owned(),
                        Value::string(*value).expect("a short value"),
                    )
                })
                .collect(),
        )
        .build()
        .expect("a valid item");
    batch(Payload::Inventory(
        Inventory::builder()
            .items(vec![item])
            .build()
            .expect("a valid inventory payload"),
    ))
}

/// What the nominal fixture's item carries.
const NOMINAL_ITEM: &[(&str, &str)] = &[
    ("name", "CPU 1 Temperature"),
    ("physical-context", "CPU"),
    ("reading-type", "Temperature"),
];

/// The nominal fixture's descriptor: temperature, Celsius, 0..=105.
fn nominal_descriptor() -> SignalDescriptor {
    SignalDescriptor::builder()
        .key(key())
        .kind("temperature")
        .accumulation(Accumulation::Instant)
        .unit("Cel")
        .range(
            ValueRange::builder()
                .min(double(0.0))
                .max(double(105.0))
                .build()
                .expect("a valid range"),
        )
        .build()
        .expect("a valid descriptor")
}

fn nominal_sample() -> Reading {
    Reading::builder()
        .key(key())
        .value(double(47.5))
        .build()
        .expect("a valid reading")
}

fn state(name: &str, value: &str) -> StateObservation {
    StateObservation::builder()
        .subject(subject())
        .name(name)
        .value(Value::string(value).expect("a short value"))
        .build()
        .expect("a valid observation")
}

fn threshold(name: &str, activation: Option<&str>, reading: Option<f64>) -> StateObservation {
    let mut entries: Vec<(String, Value)> = Vec::new();
    if let Some(activation) = activation {
        entries.push((
            "activation".to_owned(),
            Value::string(activation).expect("a short value"),
        ));
    }
    if let Some(reading) = reading {
        entries.push((
            "reading".to_owned(),
            Value::double(reading).expect("finite"),
        ));
    }
    StateObservation::builder()
        .subject(subject())
        .name(name)
        .value(Value::map(entries).expect("a valid map"))
        .build()
        .expect("a valid observation")
}

fn nominal_states() -> Vec<StateObservation> {
    vec![
        state("state", "Enabled"),
        state("health", "OK"),
        threshold("threshold.upper-critical", Some("Increasing"), Some(95.0)),
    ]
}

#[tokio::test]
async fn the_worked_example_produces_its_two_batches() {
    let acquired = acquire(URI, include_str!("fixtures/sensor/nominal.json")).await;

    let expected = [
        readings_batch(nominal_descriptor(), Some(nominal_sample())),
        inventory_batch(NOMINAL_ITEM),
        states_batch(nominal_states()),
    ];
    assert_eq!(acquired.batches(), expected);
    assert_eq!(acquired.issues(), &[]);

    // One byte-level pin: equal validated values must be equal canonical
    // bytes, and this is the corpus's anchor case.
    assert_eq!(
        acquired.batches()[0].encode_to_vec(),
        expected[0].encode_to_vec()
    );
}

#[tokio::test]
async fn query_options_do_not_change_resource_identity() {
    let uri = format!("{URI}?$select=Id,Reading");
    let acquired = acquire(&uri, include_str!("fixtures/sensor/nominal.json")).await;

    assert_eq!(
        acquired.batches(),
        [
            readings_batch(nominal_descriptor(), Some(nominal_sample())),
            inventory_batch(NOMINAL_ITEM),
            states_batch(nominal_states()),
        ]
    );
    assert_eq!(acquired.issues(), &[]);
}

#[tokio::test]
async fn a_threshold_selects_the_sensors_exact_signal_key() {
    let acquired = acquire(URI, include_str!("fixtures/sensor/nominal.json")).await;
    let Payload::Readings(readings) = acquired.batches()[0].payload() else {
        panic!("expected readings");
    };
    let Payload::States(states) = acquired.batches()[2].payload() else {
        panic!("expected states");
    };
    let threshold = states
        .observations()
        .iter()
        .find(|state| state.name() == "threshold.upper-critical")
        .expect("threshold projected");
    let descriptor = readings
        .descriptors()
        .iter()
        .find(|descriptor| {
            descriptor.key().subject() == threshold.subject()
                && descriptor.key().facet() == threshold.facet()
        })
        .expect("threshold resolves to its exact signal key");
    assert_eq!(threshold.facet(), None);
    assert_eq!(descriptor.unit(), Some("Cel"));
}

#[tokio::test]
async fn a_null_reading_is_a_quiet_device_not_an_issue() {
    let acquired = acquire(URI, include_str!("fixtures/sensor/reading-null.json")).await;

    // No sample and no issue; the descriptor still says the signal exists,
    // and the condition is visible in the states domain.
    let expected = [
        readings_batch(nominal_descriptor(), None),
        inventory_batch(NOMINAL_ITEM),
        states_batch(nominal_states()),
    ];
    assert_eq!(acquired.batches(), expected);
    assert_eq!(acquired.issues(), &[]);
}

#[tokio::test]
async fn an_absent_reading_reads_exactly_like_a_null_one() {
    let acquired = acquire(URI, include_str!("fixtures/sensor/reading-absent.json")).await;
    assert_eq!(
        acquired.batches(),
        [
            readings_batch(nominal_descriptor(), None),
            inventory_batch(NOMINAL_ITEM),
            states_batch(nominal_states()),
        ]
    );
    assert_eq!(acquired.issues(), &[]);
}

#[tokio::test]
async fn a_sensor_outside_a_chassis_yields_issues_and_nothing_else() {
    let uri = "/redfish/v1/Systems/1/Sensors/CPU1Temp";
    let acquired = acquire(uri, include_str!("fixtures/sensor/no-chassis-uri.json")).await;

    // Identity is all-or-nothing: no scope, no batch items — a guessed
    // subject would join to the wrong resource.
    assert_eq!(acquired.batches(), &[]);
    assert_eq!(
        acquired.issues(),
        &[ProjectionIssue::invalid(
            "@location.chassis",
            "requested location has no chassis segment"
        )]
    );
}

#[tokio::test]
async fn an_identity_failure_never_copies_query_secrets_into_an_issue() {
    let uri = "/redfish/v1/Systems/1/Sensors/CPU1Temp?token=do-not-copy";
    let acquired = acquire(uri, include_str!("fixtures/sensor/no-chassis-uri.json")).await;

    assert_eq!(acquired.batches(), &[]);
    assert_eq!(
        acquired.issues(),
        &[ProjectionIssue::invalid(
            "@location.chassis",
            "requested location has no chassis segment"
        )]
    );
    assert!(
        acquired
            .issues()
            .iter()
            .all(|issue| !issue.to_string().contains("do-not-copy")),
        "the requested URI escaped into projection diagnostics"
    );
}

#[tokio::test]
async fn an_empty_id_fails_identity_with_everything_else_still_evaluated() {
    let acquired = acquire(URI, include_str!("fixtures/sensor/id-empty.json")).await;

    assert_eq!(acquired.batches(), &[]);
    // The body is otherwise valid, so the identity fault is the whole list —
    // pinning that evaluation continued past it.
    assert_eq!(
        acquired.issues(),
        &[ProjectionIssue::invalid(
            "Sensor.Id",
            "`id`: present but empty"
        )]
    );
}

#[tokio::test]
async fn every_identity_fault_is_reported_before_output_is_suppressed() {
    let uri = "/redfish/v1/Systems/1/Sensors/CPU1Temp";
    let acquired = acquire(uri, include_str!("fixtures/sensor/id-empty.json")).await;

    assert_eq!(acquired.batches(), &[]);
    assert_eq!(
        acquired.issues(),
        &[
            ProjectionIssue::invalid("Sensor.Id", "`id`: present but empty"),
            ProjectionIssue::invalid(
                "@location.chassis",
                "requested location has no chassis segment"
            ),
        ]
    );
}

#[tokio::test]
async fn an_inverted_range_costs_the_range_and_nothing_else() {
    let acquired = acquire(URI, include_str!("fixtures/sensor/range-inverted.json")).await;

    let descriptor = SignalDescriptor::builder()
        .key(key())
        .kind("temperature")
        .accumulation(Accumulation::Instant)
        .unit("Cel")
        .build()
        .expect("a valid descriptor");
    assert_eq!(
        acquired.batches(),
        [
            readings_batch(descriptor, Some(nominal_sample())),
            inventory_batch(NOMINAL_ITEM),
            states_batch(nominal_states()),
        ]
    );
    assert_eq!(
        acquired.issues(),
        &[ProjectionIssue::invalid(
            "Sensor.ReadingRangeMax",
            "`max`: the minimum must not exceed the maximum"
        )]
    );
}

#[tokio::test]
async fn one_bound_is_a_legal_range() {
    let acquired = acquire(URI, include_str!("fixtures/sensor/range-min-only.json")).await;

    let descriptor = SignalDescriptor::builder()
        .key(key())
        .kind("temperature")
        .accumulation(Accumulation::Instant)
        .unit("Cel")
        .range(
            ValueRange::builder()
                .min(double(0.0))
                .build()
                .expect("one bound is legal"),
        )
        .build()
        .expect("a valid descriptor");
    assert_eq!(
        acquired.batches(),
        [
            readings_batch(descriptor, Some(nominal_sample())),
            inventory_batch(NOMINAL_ITEM),
            states_batch(nominal_states()),
        ]
    );
    assert_eq!(acquired.issues(), &[]);
}

#[tokio::test]
async fn an_empty_unit_is_not_dimensionless() {
    let acquired = acquire(URI, include_str!("fixtures/sensor/unit-empty.json")).await;

    let descriptor = SignalDescriptor::builder()
        .key(key())
        .kind("temperature")
        .accumulation(Accumulation::Instant)
        .range(
            ValueRange::builder()
                .min(double(0.0))
                .max(double(105.0))
                .build()
                .expect("a valid range"),
        )
        .build()
        .expect("a valid descriptor");
    assert_eq!(
        acquired.batches(),
        [
            readings_batch(descriptor, Some(nominal_sample())),
            inventory_batch(NOMINAL_ITEM),
            states_batch(nominal_states()),
        ]
    );
    // The detail quotes the contract's own violation — the same spelling
    // the id-empty and range-inverted pins carry — because the compiler
    // derives checks from the schema's bounds and never invents prose.
    assert_eq!(
        acquired.issues(),
        &[ProjectionIssue::invalid(
            "Sensor.ReadingUnits",
            "`unit`: present but empty"
        )]
    );
}

#[tokio::test]
async fn an_unknown_reading_type_never_fabricates_a_kind() {
    let acquired = acquire(
        URI,
        include_str!("fixtures/sensor/unknown-reading-type.json"),
    )
    .await;

    let descriptor = SignalDescriptor::builder()
        .key(key())
        .unit("Cel")
        .range(
            ValueRange::builder()
                .min(double(0.0))
                .max(double(105.0))
                .build()
                .expect("a valid range"),
        )
        .build()
        .expect("a valid descriptor");
    assert_eq!(
        acquired.batches(),
        [
            readings_batch(descriptor, Some(nominal_sample())),
            inventory_batch(&[("name", "CPU 1 Temperature"), ("physical-context", "CPU")]),
            states_batch(nominal_states()),
        ]
    );
    assert_eq!(
        acquired.issues(),
        &[ProjectionIssue::invalid(
            "Sensor.ReadingType",
            "outside the known value set"
        )]
    );
}

#[tokio::test]
async fn an_unknown_state_is_reported_and_health_survives() {
    let acquired = acquire(URI, include_str!("fixtures/sensor/unknown-state.json")).await;

    let states = vec![
        state("health", "OK"),
        threshold("threshold.upper-critical", Some("Increasing"), Some(95.0)),
    ];
    assert_eq!(
        acquired.batches(),
        [
            readings_batch(nominal_descriptor(), Some(nominal_sample())),
            inventory_batch(NOMINAL_ITEM),
            states_batch(states),
        ]
    );
    assert_eq!(
        acquired.issues(),
        &[ProjectionIssue::invalid(
            "Sensor.Status.State",
            "outside the known value set"
        )]
    );
}

#[tokio::test]
async fn a_partial_threshold_carries_what_it_has() {
    let acquired = acquire(URI, include_str!("fixtures/sensor/threshold-partial.json")).await;

    let states = vec![
        state("state", "Enabled"),
        state("health", "OK"),
        threshold("threshold.upper-critical", None, Some(95.0)),
    ];
    assert_eq!(
        acquired.batches(),
        [
            readings_batch(nominal_descriptor(), Some(nominal_sample())),
            inventory_batch(NOMINAL_ITEM),
            states_batch(states),
        ]
    );
    assert_eq!(acquired.issues(), &[]);
}

#[tokio::test]
async fn a_disabled_threshold_is_still_observed_configuration() {
    let acquired = acquire(URI, include_str!("fixtures/sensor/threshold-disabled.json")).await;

    let states = vec![
        state("state", "Enabled"),
        state("health", "OK"),
        threshold("threshold.lower-caution", Some("Disabled"), Some(5.0)),
    ];
    assert_eq!(
        acquired.batches(),
        [
            readings_batch(nominal_descriptor(), Some(nominal_sample())),
            inventory_batch(NOMINAL_ITEM),
            states_batch(states),
        ]
    );
    assert_eq!(acquired.issues(), &[]);
}

#[tokio::test]
async fn a_bare_sensor_is_a_signal_that_exists_and_nothing_more() {
    let acquired = acquire(URI, include_str!("fixtures/sensor/bare-minimum.json")).await;

    let descriptor = SignalDescriptor::builder()
        .key(key())
        .build()
        .expect("a valid descriptor");
    // No states batch: nothing observed no facet.
    assert_eq!(
        acquired.batches(),
        [
            readings_batch(descriptor, None),
            inventory_batch(&[("name", "CPU 1 Temperature")]),
        ]
    );
    assert_eq!(acquired.issues(), &[]);
}

#[tokio::test]
async fn a_transport_failure_is_classified_never_a_batch() {
    let bmc = Arc::new(Bmc::<nv_redfish_bmc_mock::Error>::default());
    // No expectation queued: the mock fails the GET, standing in for any
    // transport failure. A mock error is a harness fault, hence Internal.
    let read = SensorRead::new(endpoint(), URI, support::service(&bmc));
    let failure = run_acquisition(&read, at())
        .await
        .expect_err("the transport failed");

    assert_eq!(failure.class(), AcquisitionFailureClass::Internal);
    assert_eq!(failure.retryable(), Some(false));
}

#[tokio::test]
async fn an_energy_total_is_cumulative_and_dates_its_start() {
    let acquired = acquire(URI, include_str!("fixtures/sensor/energy-with-reset.json")).await;

    let descriptor = SignalDescriptor::builder()
        .key(key())
        .kind("energy")
        .accumulation(Accumulation::Cumulative)
        .unit("kW.h")
        .build()
        .expect("a valid descriptor");
    let sample = Reading::builder()
        .key(key())
        .value(double(1200.5))
        .accumulation_start(Timestamp::new(1_785_446_043, 0).expect("a valid instant"))
        .build()
        .expect("a valid reading");
    assert_eq!(
        acquired.batches(),
        [
            readings_batch(descriptor, Some(sample)),
            inventory_batch(&[
                ("name", "Energy since reset"),
                ("reading-type", "EnergykWh")
            ]),
        ]
    );
    assert_eq!(acquired.issues(), &[]);
}

#[tokio::test]
async fn a_reset_time_on_an_instant_reading_is_not_its_start() {
    // `SensorResetTime` dates the peak here, not a running total.
    let acquired = acquire(
        URI,
        include_str!("fixtures/sensor/temperature-with-reset.json"),
    )
    .await;

    let descriptor = SignalDescriptor::builder()
        .key(key())
        .kind("temperature")
        .accumulation(Accumulation::Instant)
        .unit("Cel")
        .build()
        .expect("a valid descriptor");
    assert_eq!(
        acquired.batches(),
        [
            readings_batch(descriptor, Some(nominal_sample())),
            inventory_batch(&[
                ("name", "CPU 1 Temperature"),
                ("reading-type", "Temperature")
            ]),
        ]
    );
    assert_eq!(acquired.issues(), &[]);
}
