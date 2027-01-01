// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Shared exporter machinery.
//!
//! Holds what exporters have in common: joining readings to their descriptors
//! by signal key, flattening subjects into labels or attributes, and unit
//! handling. Format-specific mapping lives in the individual exporter crates,
//! whose dependency trees are disjoint.
//!
//! [`signals`] walks a [`Readings`] payload one signal at a time, each with
//! its descriptor and the samples recorded under its key, and [`Unit`] sorts
//! a descriptor's unit into the three cases the schema distinguishes. Both
//! take validated input as it is and check nothing again.
//!
//! Use [`acquisition_signals`] to read signals with related state and inventory
//! from the batches of one acquisition.

use std::collections::HashMap;
use std::iter::FusedIterator;

use nv_telemetry_model::InventoryItem;
use nv_telemetry_model::ObservationBatch;
use nv_telemetry_model::Payload;
use nv_telemetry_model::Reading;
use nv_telemetry_model::Readings;
use nv_telemetry_model::SignalDescriptor;
use nv_telemetry_model::StateObservation;
use nv_telemetry_model::Subject;

#[cfg(test)]
mod tests;

type StateIndex<'a> = HashMap<(&'a Subject, Option<&'a str>), Vec<&'a StateObservation>>;

/// One signal of a [`Readings`] payload: its descriptor and every sample
/// recorded under its key.
#[derive(Clone, Copy, Debug)]
pub struct Signal<'a> {
    descriptor: &'a SignalDescriptor,
    samples: &'a [Reading],
}

impl<'a> Signal<'a> {
    /// What the signal is.
    pub fn descriptor(&self) -> &'a SignalDescriptor {
        self.descriptor
    }

    /// The samples under the descriptor's key, possibly none.
    ///
    /// They keep the payload's canonical order, which sorts samples of one
    /// key by value before time, so it is not chronological. `observed_at`
    /// is optional: an exporter that needs time order sorts by it, and
    /// samples without it have no recoverable time order.
    pub fn samples(&self) -> &'a [Reading] {
        self.samples
    }
}

/// Every signal of `readings`, one per descriptor, in the payload's canonical
/// order.
///
/// A descriptor with no samples is still yielded, with an empty
/// [`samples`](Signal::samples), so whether metadata alone is worth exporting
/// stays the exporter's decision. Every sample belongs to exactly one signal,
/// because validation already requires each sample's key to resolve to a
/// descriptor.
///
/// The walk allocates nothing. Validation sorts descriptors and samples by
/// key, so the samples of each descriptor form one contiguous run in the same
/// order as the descriptors themselves.
pub fn signals(readings: &Readings) -> Signals<'_> {
    Signals {
        descriptors: readings.descriptors().iter(),
        samples: readings.samples(),
    }
}

/// Iterator over the signals of a [`Readings`] payload, from [`signals`].
#[derive(Clone, Debug)]
pub struct Signals<'a> {
    descriptors: std::slice::Iter<'a, SignalDescriptor>,
    samples: &'a [Reading],
}

impl<'a> Iterator for Signals<'a> {
    type Item = Signal<'a>;

    fn next(&mut self) -> Option<Signal<'a>> {
        let descriptor = self.descriptors.next()?;
        let run = self
            .samples
            .partition_point(|sample| sample.key() == descriptor.key());
        let (samples, rest) = self.samples.split_at(run);
        self.samples = rest;
        Some(Signal {
            descriptor,
            samples,
        })
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.descriptors.size_hint()
    }
}

impl ExactSizeIterator for Signals<'_> {}

impl FusedIterator for Signals<'_> {}

/// A borrowed signal with related state and inventory from one acquisition.
///
/// Use [`signal`](Self::signal) for the descriptor and samples, and
/// [`states`](Self::states) for facts such as thresholds on that signal.
#[derive(Clone, Copy, Debug)]
pub struct AcquisitionSignal<'a> {
    signal: Signal<'a>,
    states: &'a [&'a StateObservation],
    unfaceted_states: &'a [&'a StateObservation],
    inventory: &'a [&'a InventoryItem],
}

impl<'a> AcquisitionSignal<'a> {
    /// The descriptor and its samples from the same readings payload.
    pub fn signal(&self) -> Signal<'a> {
        self.signal
    }

    /// Every state observation matching the signal's full subject and exact
    /// facet, including an absent facet. The slice is empty without a match.
    pub fn states(&self) -> &'a [&'a StateObservation] {
        self.states
    }

    /// Every state observation with the same full subject and no facet.
    ///
    /// The slice includes any unfaceted threshold and is empty without a
    /// match. Use [`states`](Self::states) for thresholds matching the signal's
    /// own facet.
    pub fn unfaceted_states(&self) -> &'a [&'a StateObservation] {
        self.unfaceted_states
    }

    /// Every inventory item matching the signal's full subject.
    /// The slice is empty without a match.
    pub fn inventory(&self) -> &'a [&'a InventoryItem] {
        self.inventory
    }
}

/// Signals and related metadata indexed from one acquisition.
///
/// Build the view with [`acquisition_signals`] and call [`Self::signals`] to walk
/// the joined rows. The view holds references to the original batches' data.
#[derive(Debug)]
pub struct AcquisitionSignals<'a> {
    readings: Vec<&'a Readings>,
    states: StateIndex<'a>,
    inventory: HashMap<&'a Subject, Vec<&'a InventoryItem>>,
}

impl AcquisitionSignals<'_> {
    /// Yields one row per descriptor occurrence, with samples from the same
    /// payload. A descriptor with no samples has an empty sample slice.
    pub fn signals(&self) -> impl Iterator<Item = AcquisitionSignal<'_>> + '_ {
        self.readings
            .iter()
            .flat_map(|readings| signals(readings))
            .map(|signal| {
                let key = signal.descriptor().key();
                let subject = key.subject();

                AcquisitionSignal {
                    signal,
                    states: self
                        .states
                        .get(&(subject, key.facet()))
                        .map_or(&[], Vec::as_slice),
                    unfaceted_states: self.states.get(&(subject, None)).map_or(&[], Vec::as_slice),
                    inventory: self.inventory.get(subject).map_or(&[], Vec::as_slice),
                }
            })
    }
}

/// Joins readings, states, and inventory from a single acquisition.
///
/// Pass `acquired.batches()` from a direct acquisition or `report.batches()`
/// from a collector report. Other payload domains are ignored.
///
/// Each row starts with a reading descriptor and includes its samples and
/// matching metadata. Use the original batches to read standalone states or
/// inventory. Rows and matches keep validated payload order. Encoded bytes
/// order batches within a domain, so permuting the input preserves the output
/// order. The order carries no time or priority meaning.
///
/// The view preserves source values and optional fields. Callers decide how
/// to interpret state and what to export.
pub fn acquisition_signals(batches: &[ObservationBatch]) -> AcquisitionSignals<'_> {
    let mut reading_batches = Vec::new();
    let mut state_batches = Vec::new();
    let mut inventory_batches = Vec::new();

    for batch in batches {
        match batch.payload() {
            Payload::Readings(readings) if !readings.descriptors().is_empty() => {
                reading_batches.push(batch);
            }
            Payload::States(_) => state_batches.push(batch),
            Payload::Inventory(_) => inventory_batches.push(batch),
            _ => {}
        }
    }

    let mut view = AcquisitionSignals {
        readings: Vec::new(),
        states: HashMap::new(),
        inventory: HashMap::new(),
    };

    if reading_batches.is_empty() {
        return view;
    }

    let mut domains = [reading_batches, state_batches, inventory_batches];

    for domain in &mut domains {
        if domain.len() > 1 {
            domain.sort_by_cached_key(|batch| batch.encode_to_vec());
        }
    }

    for batch in domains.into_iter().flatten() {
        match batch.payload() {
            Payload::Readings(readings) => view.readings.push(readings),
            Payload::States(states) => {
                for state in states.observations() {
                    let key = (state.subject(), state.facet());
                    view.states.entry(key).or_default().push(state);
                }
            }
            Payload::Inventory(inventory) => {
                for item in inventory.items() {
                    view.inventory.entry(item.subject()).or_default().push(item);
                }
            }
            _ => {}
        }
    }

    view
}

/// A descriptor's unit, sorted into the cases the schema distinguishes.
///
/// The schema keeps "the source stated no unit" apart from "dimensionless":
/// an exporter may combine two [`Unity`](Unit::Unity) signals but must not
/// combine two whose units it does not know.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unit<'a> {
    /// The source stated no unit. Not the same as dimensionless.
    Unknown,
    /// UCUM's unity, `"1"`: a count or a ratio.
    Unity,
    /// Any other UCUM unit, exactly as the source projection wrote it. Scale
    /// stays in the unit, so signals of one kind may differ here, energy in
    /// `"kW.h"` or `"J"` for example.
    Ucum(&'a str),
}

impl<'a> Unit<'a> {
    /// Classifies `descriptor`'s unit.
    ///
    /// Only the exact string `"1"` is [`Unity`](Unit::Unity). A unit made of
    /// an annotation alone, such as `"{packet}"`, is also dimensionless in
    /// UCUM, but the schema writes a count as `"1"`, so it is kept as
    /// [`Ucum`](Unit::Ucum) for the exporter to judge.
    pub fn of(descriptor: &'a SignalDescriptor) -> Self {
        match descriptor.unit() {
            None => Self::Unknown,
            Some("1") => Self::Unity,
            Some(unit) => Self::Ucum(unit),
        }
    }
}
