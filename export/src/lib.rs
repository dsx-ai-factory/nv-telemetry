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

use std::iter::FusedIterator;

use nv_telemetry_model::Reading;
use nv_telemetry_model::Readings;
use nv_telemetry_model::SignalDescriptor;

#[cfg(test)]
mod tests;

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
    /// key by value before time, so it is not chronological. An exporter
    /// that needs time order sorts by `observed_at` itself.
    pub fn samples(&self) -> &'a [Reading] {
        self.samples
    }

    /// The descriptor's unit, classified.
    pub fn unit(&self) -> Unit<'a> {
        Unit::of(self.descriptor)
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
