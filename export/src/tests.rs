// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

use nv_telemetry_model::Accumulation;
use nv_telemetry_model::NumericValue;
use nv_telemetry_model::Reading;
use nv_telemetry_model::Readings;
use nv_telemetry_model::SignalDescriptor;
use nv_telemetry_model::SignalKey;
use nv_telemetry_model::Subject;
use nv_telemetry_model::Timestamp;

use crate::signals;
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
fn the_walk_is_exact_sized_and_fused() {
    let batch = readings(
        vec![
            descriptor(key("a", None), None),
            descriptor(key("b", None), None),
        ],
        vec![sample(key("a", None), 1)],
    );

    let mut walk = signals(&batch);
    assert_eq!(walk.len(), 2);
    walk.next();
    assert_eq!(walk.len(), 1);
    walk.next();
    assert_eq!(walk.len(), 0);
    assert!(walk.next().is_none());
    assert!(walk.next().is_none());

    assert_eq!(signals(&readings(vec![], vec![])).count(), 0);
}

#[test]
fn a_cumulative_signal_keeps_its_accumulation_start() {
    let counter = key("errors", None);
    let batch = readings(
        vec![SignalDescriptor::builder()
            .key(counter.clone())
            .kind("counter")
            .unit("1")
            .accumulation(Accumulation::Cumulative)
            .build()
            .expect("a valid descriptor")],
        vec![Reading::builder()
            .key(counter)
            .value(NumericValue::Uint(u64::MAX))
            .accumulation_start(Timestamp::new(5, 0).expect("a valid timestamp"))
            .build()
            .expect("a valid reading")],
    );

    let signal = signals(&batch).next().expect("one signal");
    assert_eq!(signal.unit(), Unit::Unity);
    assert_eq!(*signal.samples()[0].value(), NumericValue::Uint(u64::MAX));
    assert!(signal.samples()[0].accumulation_start().is_some());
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
