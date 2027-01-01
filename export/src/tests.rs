// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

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

use crate::acquisition_signals;
use crate::signals;
use crate::AcquisitionSignal;
use crate::Unit;

fn key(id: &str, facet: Option<&str>) -> SignalKey {
    let subject = Subject::builder()
        .kind("sensor")
        .id(id)
        .build()
        .expect("a valid subject");
    let builder = SignalKey::builder().subject(subject);
    match facet {
        Some(facet) => builder.facet(facet),
        None => builder,
    }
    .build()
    .expect("a valid signal key")
}

fn descriptor(key: SignalKey, unit: Option<&str>) -> SignalDescriptor {
    let builder = SignalDescriptor::builder().key(key).kind("temperature");
    match unit {
        Some(unit) => builder.unit(unit),
        None => builder,
    }
    .build()
    .expect("a valid descriptor")
}

fn sample(key: SignalKey, value: i64) -> Reading {
    Reading::builder()
        .key(key)
        .value(NumericValue::Int(value))
        .build()
        .expect("a valid reading")
}

fn readings(descriptors: Vec<SignalDescriptor>, samples: Vec<Reading>) -> Readings {
    Readings::builder()
        .descriptors(descriptors)
        .samples(samples)
        .build()
        .expect("valid readings")
}

/// The signals as (subject id, facet, sample values), for comparison.
fn summary(readings: &Readings) -> Vec<(String, Option<String>, Vec<NumericValue>)> {
    signals(readings)
        .map(|signal| {
            let key = signal.descriptor().key();
            (
                key.subject().id().to_owned(),
                key.facet().map(str::to_owned),
                signal
                    .samples()
                    .iter()
                    .map(|sample| {
                        assert_eq!(sample.key(), key, "a sample under another key");
                        *sample.value()
                    })
                    .collect(),
            )
        })
        .collect()
}

#[test]
fn each_descriptor_gets_exactly_the_samples_under_its_key() {
    // Supplied out of order and interleaved: the builder canonicalizes.
    let batch = readings(
        vec![
            descriptor(key("c", None), Some("Cel")),
            descriptor(key("a", None), Some("Cel")),
            descriptor(key("b", None), Some("Cel")),
        ],
        vec![
            sample(key("c", None), 3),
            sample(key("a", None), 12),
            sample(key("b", None), 20),
            sample(key("a", None), 11),
            sample(key("c", None), 31),
            sample(key("a", None), 10),
        ],
    );

    let int = |values: &[i64]| values.iter().copied().map(NumericValue::Int).collect();
    assert_eq!(
        summary(&batch),
        vec![
            ("a".to_owned(), None, int(&[10, 11, 12])),
            ("b".to_owned(), None, int(&[20])),
            ("c".to_owned(), None, int(&[3, 31])),
        ]
    );
}

#[test]
fn a_descriptor_without_samples_is_still_a_signal() {
    let batch = readings(
        vec![
            descriptor(key("a", None), Some("Cel")),
            descriptor(key("b", None), Some("Cel")),
            descriptor(key("c", None), Some("Cel")),
        ],
        vec![sample(key("b", None), 1)],
    );

    // `len` counts descriptors, so sample-less ones are included.
    assert_eq!(signals(&batch).len(), 3);
    let counts: Vec<usize> = signals(&batch)
        .map(|signal| signal.samples().len())
        .collect();
    assert_eq!(counts, vec![0, 1, 0]);
}

#[test]
fn a_facet_names_a_different_signal_of_the_same_subject() {
    let batch = readings(
        vec![
            descriptor(key("psu", Some("energy")), Some("kW.h")),
            descriptor(key("psu", None), Some("W")),
            descriptor(key("psu", Some("power")), Some("W")),
        ],
        vec![
            sample(key("psu", Some("power")), 400),
            sample(key("psu", None), 410),
            sample(key("psu", Some("energy")), 7),
        ],
    );

    let psu = |facet: Option<&str>, value: i64| {
        (
            "psu".to_owned(),
            facet.map(str::to_owned),
            vec![NumericValue::Int(value)],
        )
    };
    assert_eq!(
        summary(&batch),
        vec![
            psu(None, 410),
            psu(Some("energy"), 7),
            psu(Some("power"), 400),
        ]
    );
}

#[test]
fn samples_keep_canonical_order_not_time_order() {
    let at = |seconds| Timestamp::new(seconds, 0).expect("a valid timestamp");
    let reading = |value, seconds| {
        Reading::builder()
            .key(key("a", None))
            .value(NumericValue::Int(value))
            .observed_at(at(seconds))
            .build()
            .expect("a valid reading")
    };
    let batch = readings(
        vec![descriptor(key("a", None), Some("Cel"))],
        vec![reading(50, 100), reading(40, 200)],
    );

    let signal = signals(&batch).next().expect("one signal");
    let times: Vec<_> = signal
        .samples()
        .iter()
        .map(|sample| sample.observed_at().copied())
        .collect();
    assert_eq!(times, vec![Some(at(200)), Some(at(100))]);
}

#[test]
fn units_sort_into_unknown_unity_and_ucum() {
    let classified = |unit: Option<&str>, expected: Unit<'_>| {
        let descriptor = descriptor(key("a", None), unit);
        assert_eq!(Unit::of(&descriptor), expected, "unit {unit:?}");
    };
    classified(None, Unit::Unknown);
    classified(Some("1"), Unit::Unity);
    classified(Some("Cel"), Unit::Ucum("Cel"));
    classified(Some("kW.h"), Unit::Ucum("kW.h"));
    // Dimensionless in UCUM, but not the schema's way of writing a count.
    classified(Some("{packet}"), Unit::Ucum("{packet}"));
    classified(Some("10"), Unit::Ucum("10"));
}

fn test_batch(payload: Payload) -> ObservationBatch {
    let endpoint = EndpointContext::builder().endpoint_id("bmc");
    let origin = Origin::builder().provider("test").request_class("read");
    let window = ObservationWindow::builder().start(Timestamp::new(100, 0).unwrap());
    let coverage = Coverage::builder().completeness(Completeness::Partial);

    ObservationBatch::builder()
        .endpoint(endpoint.build().unwrap())
        .origin(origin.build().unwrap())
        .window(window.build().unwrap())
        .coverage(coverage.build().unwrap())
        .payload(payload)
        .build()
        .unwrap()
}

fn state(key: &SignalKey, name: &str, value: Value, time: i64) -> StateObservation {
    let builder = StateObservation::builder()
        .subject(key.subject().clone())
        .name(name)
        .value(value)
        .observed_at(Timestamp::new(time, 0).unwrap());

    match key.facet() {
        Some(facet) => builder.facet(facet),
        None => builder,
    }
    .build()
    .unwrap()
}

fn acquisition_row_fields(row: AcquisitionSignal<'_>) -> impl Eq + std::fmt::Debug + '_ {
    let signal = row.signal();

    (
        signal.descriptor(),
        signal.samples(),
        row.states(),
        row.unfaceted_states(),
        row.inventory(),
    )
}

#[test]
fn acquisition_keeps_samples_and_joined_metadata_when_batches_are_reordered() {
    let plain = key("psu", None);
    let power = key("psu", Some("power"));
    let energy = key("psu", Some("energy"));

    let threshold = "threshold.upper-critical";

    let raw = [
        state(&plain, "health", Value::string("Warning").unwrap(), 101),
        state(&plain, "status", Value::string("Enabled").unwrap(), 101),
        state(&plain, threshold, Value::int(0), 101),
    ];

    let watts = [
        state(&power, threshold, Value::int(100), 101),
        state(&power, threshold, Value::int(110), 102),
    ];

    let watt_hours = state(&energy, threshold, Value::int(7), 101);
    let states = |facts| Payload::States(States::builder().observations(facts).build().unwrap());

    let mut first_states = raw.to_vec();
    first_states.extend([watts[0].clone(), watt_hours.clone()]);

    let items = ["/first", "/second"].map(|uri| {
        let item = InventoryItem::builder()
            .subject(plain.subject().clone())
            .source_key(uri);

        item.build().unwrap()
    });

    let inventory =
        |item| Payload::Inventory(Inventory::builder().items(vec![item]).build().unwrap());

    let zero = sample(plain.clone(), 0);
    let low = sample(power.clone(), 1);
    let high = sample(power.clone(), 60);

    let batches = [
        Payload::Readings(readings(
            vec![
                descriptor(plain.clone(), None),
                descriptor(power.clone(), Some("W")),
                descriptor(energy.clone(), Some("kW.h")),
                descriptor(key("other", None), None),
            ],
            vec![zero.clone(), high.clone()],
        )),
        states(first_states),
        inventory(items[0].clone()),
        Payload::Readings(readings(
            vec![descriptor(power.clone(), Some("kW"))],
            vec![low.clone()],
        )),
        states(vec![watts[1].clone()]),
        inventory(items[1].clone()),
    ]
    .map(test_batch);

    let mut reversed = batches.clone();
    reversed.reverse();

    let view = acquisition_signals(&batches);
    let reverse_view = acquisition_signals(&reversed);
    let rows: Vec<_> = view.signals().collect();

    let ordered = rows.iter().copied().map(acquisition_row_fields);
    let reordered = reverse_view.signals().map(acquisition_row_fields);

    assert_eq!(ordered.collect::<Vec<_>>(), reordered.collect::<Vec<_>>());
    assert_eq!(rows.len(), 5);

    let row = rows.iter().find(|row| row.inventory().is_empty()).unwrap();

    assert_eq!(row.signal().descriptor().key().subject().id(), "other");

    let same_states = |actual: &[&StateObservation], expected: &[StateObservation]| {
        actual.len() == expected.len() && expected.iter().all(|state| actual.contains(&state))
    };

    let cases: [(_, _, &[_], &[_]); 4] = [
        (&plain, None, &[zero], &raw),
        (&power, Some("W"), &[high], &watts),
        (&power, Some("kW"), &[low], &watts),
        (&energy, Some("kW.h"), &[], &[watt_hours]),
    ];

    for (key, unit, samples, states) in cases {
        let row = rows
            .iter()
            .find(|row| {
                let signal = row.signal();
                let descriptor = signal.descriptor();

                descriptor.key() == key && descriptor.unit() == unit && signal.samples() == samples
            })
            .expect("each descriptor occurrence keeps its samples");

        assert!(same_states(row.states(), states));
        assert!(same_states(row.unfaceted_states(), &raw));
        assert_eq!(row.inventory().len(), items.len());
        assert!(items.iter().all(|item| row.inventory().contains(&item)));
    }
}
