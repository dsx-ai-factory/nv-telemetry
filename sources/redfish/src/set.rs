// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Several targets of one per-document kind, read as one acquisition.
//!
//! An embedder that consumes rounds — every sensor of an endpoint at one
//! moment, swept and summarised together — needs one acquisition to be the
//! round. A [`Read`](crate::Read) per target falls due on its own and
//! reports on its own, so no report says the round is over; a [`ReadSet`]
//! reads its targets together and ships one batch per payload domain.

use std::fmt;
use std::future::Future;
use std::marker::PhantomData;
use std::num::NonZeroUsize;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Instant;

use futures_util::future;
use futures_util::stream;
use futures_util::StreamExt as _;
use nv_redfish::core::ODataId;
use nv_telemetry_model::EndpointContext;
use nv_telemetry_model::Origin;
use nv_telemetry_source::Acquire;
use nv_telemetry_source::AcquisitionFailure;
use nv_telemetry_source::AcquisitionFailureClass;
use nv_telemetry_source::AcquisitionParts;
use nv_telemetry_source::ProjectionIssue;
use nv_telemetry_source::ProviderDeclaration;

use crate::provider::assemble;
use crate::provider::internal_bug;
use crate::provider::read_document;
use crate::provider::with_deadline;
use crate::provider::ChassisKind;
use crate::provider::Document;
use crate::provider::Merged;
use crate::provider::ReadKind;
use crate::provider::SensorKind;
use crate::provider::WalkBudget;
use crate::provider::TRUNCATED_WALK_LOCATOR;
use crate::transport::RedfishService;
use crate::transport::RedfishTransport;

mod sealed {
    use std::future::Future;

    use nv_telemetry_source::AcquisitionFailure;
    use nv_telemetry_source::AcquisitionParts;

    use super::ReadSet;
    use super::SetKind;
    use crate::transport::RedfishTransport;

    pub trait Member {
        /// Performs `set`. Named in public types only, so the transport the
        /// kind reads through stays out of the public API.
        fn perform<T: RedfishTransport>(
            set: &ReadSet<T, Self>,
        ) -> impl Future<Output = Result<AcquisitionParts, AcquisitionFailure>> + Send
        where
            Self: SetKind + Sized;
    }
}

/// A kind whose read is one document, so several of its targets can be read
/// as one acquisition. Sealed: the crate's per-document kinds.
pub trait SetKind: ReadKind + sealed::Member {
    /// Request class of a set of this kind's reads, distinct from the single
    /// read's so a plan can hold both.
    const SET_REQUEST_CLASS: &'static str;
}

impl SetKind for SensorKind {
    const SET_REQUEST_CLASS: &'static str = "sensor-set-read";
}

impl sealed::Member for SensorKind {
    fn perform<T: RedfishTransport>(
        set: &ReadSet<T, Self>,
    ) -> impl Future<Output = Result<AcquisitionParts, AcquisitionFailure>> + Send {
        perform(set)
    }
}

impl SetKind for ChassisKind {
    const SET_REQUEST_CLASS: &'static str = "chassis-set-read";
}

impl sealed::Member for ChassisKind {
    fn perform<T: RedfishTransport>(
        set: &ReadSet<T, Self>,
    ) -> impl Future<Output = Result<AcquisitionParts, AcquisitionFailure>> + Send {
        perform(set)
    }
}

/// Many sensors, read over one endpoint's transport as one acquisition.
pub type SensorReadSet<T> = ReadSet<T, SensorKind>;

/// Many chassis, read over one endpoint's transport as one acquisition.
pub type ChassisReadSet<T> = ReadSet<T, ChassisKind>;

/// Targets of one kind, read together: one dispatched unit whose
/// acquisition reads every target, up to [`ReadSet::with_fan_out`] at a
/// time, and ships what they projected as one batch per payload domain, each
/// document at its own location.
///
/// The set has the walks' element semantics, except for timeouts. A
/// target's issues are prefixed `Targets[i]`, `i` its position in the set as
/// constructed with repeats removed. A target the device answered for but
/// would not serve, or that timed out, is recorded against `Targets[i]` and
/// the rest are read: one slow resource says nothing about the others. A
/// timeout fails the set only when no target was answered. Any other failure
/// that indicts the endpoint starts no further target and fails the
/// acquisition, as does the crate's own fault. A target whose document
/// claims an earlier target's identity is recorded and dropped. The set runs
/// under a [`WalkBudget`]: no target starts once the budget is spent, what
/// was read ships, and the cut is reported once at
/// [`TRUNCATED_WALK_LOCATOR`].
/// Coverage is partial, as for a single read: the set is what the embedder
/// asked for, not a population the device enumerated.
pub struct ReadSet<T, K: SetKind> {
    endpoint: EndpointContext,
    origin: Origin,
    targets: Arc<[String]>,
    service: Arc<RedfishService<T>>,
    fan_out: NonZeroUsize,
    budget: WalkBudget,
    kind: PhantomData<fn() -> K>,
}

impl<T, K: SetKind> fmt::Debug for ReadSet<T, K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Targets may carry query credentials; see `Read`.
        f.debug_struct("ReadSet")
            .field("endpoint_id", &self.endpoint.endpoint_id())
            .field("provider", &self.origin.provider())
            .field("request_class", &self.origin.request_class())
            .field("targets", &self.targets.len())
            .finish_non_exhaustive()
    }
}

impl<T, K: SetKind> Clone for ReadSet<T, K> {
    fn clone(&self) -> Self {
        Self {
            endpoint: self.endpoint.clone(),
            origin: self.origin.clone(),
            targets: Arc::clone(&self.targets),
            service: Arc::clone(&self.service),
            fan_out: self.fan_out,
            budget: self.budget,
            kind: PhantomData,
        }
    }
}

impl<T, K: SetKind> ReadSet<T, K> {
    /// Provider identity, the single read's: the documents are the same.
    pub const PROVIDER: &'static str = K::PROVIDER;

    /// Request class, as dispatcher lanes and breakers key it.
    pub const REQUEST_CLASS: &'static str = K::SET_REQUEST_CLASS;

    /// Targets read at once when the embedder does not say.
    pub const DEFAULT_FAN_OUT: NonZeroUsize = NonZeroUsize::new(4).expect("four is not zero");

    /// This provider's declaration, single-sourced from the constants its
    /// `Origin` is built from.
    #[must_use]
    pub fn declaration() -> ProviderDeclaration {
        ProviderDeclaration::polled(K::PROVIDER, K::SET_REQUEST_CLASS, 1)
    }

    /// A set of `targets`, each a resource's `@odata.id`, on the endpoint
    /// `service` reaches. A target listed twice is read once, at its first
    /// position.
    ///
    /// # Panics
    ///
    /// Never in practice: the origin is built from the kind's own constants,
    /// and the kinds are sealed.
    #[must_use]
    pub fn new(
        endpoint: EndpointContext,
        targets: impl IntoIterator<Item = impl Into<String>>,
        service: Arc<RedfishService<T>>,
    ) -> Self {
        let origin = Origin::builder()
            .provider(K::PROVIDER)
            .request_class(K::SET_REQUEST_CLASS)
            .build()
            .expect("the kind's constants satisfy the origin's bounds");
        let mut seen = std::collections::HashSet::new();
        let targets: Vec<String> = targets
            .into_iter()
            .map(Into::into)
            .filter(|target| seen.insert(target.clone()))
            .collect();
        Self {
            endpoint,
            origin,
            targets: targets.into(),
            service,
            fan_out: Self::DEFAULT_FAN_OUT,
            budget: WalkBudget::DEFAULT,
            kind: PhantomData,
        }
    }

    /// How many targets are read at once.
    #[must_use]
    pub fn with_fan_out(mut self, fan_out: NonZeroUsize) -> Self {
        self.fan_out = fan_out;
        self
    }

    /// What one acquisition may spend: targets started and time.
    #[must_use]
    pub fn with_budget(mut self, budget: WalkBudget) -> Self {
        self.budget = budget;
        self
    }

    /// The targets, in the order `Targets[i]` indexes them.
    #[must_use]
    pub fn targets(&self) -> &[String] {
        &self.targets
    }
}

impl<T, K> Acquire for ReadSet<T, K>
where
    T: RedfishTransport,
    K: SetKind,
{
    type Output = AcquisitionParts;

    fn endpoint(&self) -> &EndpointContext {
        &self.endpoint
    }

    fn origin(&self) -> &Origin {
        &self.origin
    }

    async fn perform(&self) -> Result<AcquisitionParts, AcquisitionFailure> {
        <K as sealed::Member>::perform(self).await
    }
}

async fn perform<T: RedfishTransport, K: SetKind + Document>(
    set: &ReadSet<T, K>,
) -> Result<AcquisitionParts, AcquisitionFailure> {
    let started = Instant::now();
    let budget = set.budget;
    let acquisition = async {
        let bmc = set.service.compat().await?;
        let indicted = AtomicBool::new(false);
        let mut cut = None;
        let mut begun = 0usize;
        let read = stream::iter(0..set.targets.len())
            .take_while(|_| {
                // An endpoint already indicted fails the set; reading on
                // would only wait out the same fault per target.
                if indicted.load(Ordering::Relaxed) {
                    return future::ready(false);
                }
                cut = budget.exhausted(begun, started.elapsed());
                begun += usize::from(cut.is_none());
                future::ready(cut.is_none())
            })
            .map(|index| {
                let bmc = &bmc;
                let indicted = &indicted;
                let location = &set.targets[index];
                async move {
                    let projected =
                        read_document::<_, K>(bmc, &ODataId::from(location.clone()), location)
                            .await;
                    if projected.as_ref().is_err_and(|failure| {
                        !failure.class().is_device_answer()
                            && failure.class() != AcquisitionFailureClass::Timeout
                    }) {
                        indicted.store(true, Ordering::Relaxed);
                    }
                    (index, projected)
                }
            })
            .buffered(set.fan_out.get())
            .collect::<Vec<_>>()
            .await;
        let mut merged = Merged::new("Targets", "target");
        let mut answered = false;
        let mut timed_out = None;
        for (index, projected) in read {
            match projected {
                Err(failure) if failure.class() == AcquisitionFailureClass::Timeout => {
                    merged.record(index, &failure);
                    timed_out.get_or_insert(failure);
                }
                projected => {
                    answered = true;
                    merged.absorb(index, projected)?;
                }
            }
        }
        if let Some(failure) = timed_out.filter(|_| !answered) {
            return Err(failure);
        }
        if let Some(stop) = cut {
            merged.projected.issues.push(ProjectionIssue::invalid(
                TRUNCATED_WALK_LOCATOR,
                format!(
                    "set read the first {} of {} targets: {}",
                    begun,
                    set.targets.len(),
                    stop.as_str()
                ),
            ));
        }
        assemble(merged.projected).map_err(|error| internal_bug(&error))
    };
    with_deadline(budget.deadline(), acquisition).await
}
