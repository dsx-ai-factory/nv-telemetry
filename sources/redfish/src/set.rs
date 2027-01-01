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
use std::task::Poll;
use std::time::Duration;
use std::time::Instant;

use futures_util::future;
use futures_util::stream;
use futures_util::Stream as _;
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
use crate::provider::deadline_timer;
use crate::provider::internal_bug;
use crate::provider::read_document;
use crate::provider::with_deadline;
use crate::provider::ChassisKind;
use crate::provider::Document;
use crate::provider::Merged;
use crate::provider::Projected;
use crate::provider::ReadKind;
use crate::provider::SensorKind;
use crate::provider::Stop;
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
/// [`TRUNCATED_WALK_LOCATOR`]. A target still reading when the acquisition's
/// deadline passes is a timeout like any other.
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
    perform_within(set, set.budget.deadline()).await
}

async fn perform_within<T: RedfishTransport, K: SetKind + Document>(
    set: &ReadSet<T, K>,
    deadline: Duration,
) -> Result<AcquisitionParts, AcquisitionFailure> {
    let started = Instant::now();
    let budget = set.budget;
    let bmc = with_deadline(deadline, set.service.compat()).await?;
    let targets = set.targets.len();
    // Results land by position as they finish, so a stalled target holds up
    // neither the others nor, at the deadline, what they read.
    let mut read: Vec<Option<Result<Projected, AcquisitionFailure>>> =
        std::iter::repeat_with(|| None).take(targets).collect();
    let indicted = AtomicBool::new(false);
    let mut cut = None;
    let mut begun = 0usize;
    let mut expired = false;
    {
        let reads = stream::iter(0..targets)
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
            .buffer_unordered(set.fan_out.get());
        let mut reads = std::pin::pin!(reads);
        let mut timer = deadline_timer(deadline.saturating_sub(started.elapsed())).map(Box::pin);
        loop {
            let next = future::poll_fn(|cx| {
                if timer
                    .as_mut()
                    .is_some_and(|timer| timer.as_mut().poll(cx).is_ready())
                {
                    return Poll::Ready(None);
                }
                reads.as_mut().poll_next(cx).map(Some)
            })
            .await;
            match next {
                Some(Some((index, projected))) => read[index] = Some(projected),
                Some(None) => break,
                None => {
                    expired = true;
                    break;
                }
            }
        }
    }
    let mut merged = Merged::new("Targets", "target");
    let mut answered = false;
    let mut timed_out = None;
    for (index, projected) in read.into_iter().take(begun).enumerate() {
        match projected.unwrap_or_else(|| Err(unfinished())) {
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
    // At the deadline, targets waiting for a slot never started.
    if let Some(stop) = cut.or((expired && begun < targets).then_some(Stop::Time)) {
        merged.projected.issues.push(ProjectionIssue::invalid(
            TRUNCATED_WALK_LOCATOR,
            format!(
                "set read the first {begun} of {targets} targets: {}",
                stop.as_str()
            ),
        ));
    }
    assemble(merged.projected).map_err(|error| internal_bug(&error))
}

fn unfinished() -> AcquisitionFailure {
    AcquisitionFailure::new(AcquisitionFailureClass::Timeout)
        .with_retryable(true)
        .with_detail("read did not finish by the set's deadline")
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::num::NonZeroUsize;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    use std::sync::Arc;
    use std::sync::Mutex;
    use std::time::Duration;
    use std::time::Instant;

    use nv_telemetry_model::EndpointContext;
    use nv_telemetry_model::NumericValue;
    use nv_telemetry_model::Payload;
    use nv_telemetry_source::AcquisitionFailureClass;
    use nv_telemetry_source::ProjectionIssue;
    use serde_json::Value;

    use super::perform_within;
    use super::SensorReadSet;
    use crate::transport::EventFrames;
    use crate::transport::RedfishService;
    use crate::transport::RedfishTransport;
    use crate::TransportFault;
    use crate::TRUNCATED_WALK_LOCATOR;

    const CPU1: &str = "/redfish/v1/Chassis/1U/Sensors/CPU1Temp";
    const CPU2: &str = "/redfish/v1/Chassis/1U/Sensors/CPU2Temp";

    #[derive(Default)]
    struct Observed {
        requests: Mutex<Vec<String>>,
        active: AtomicUsize,
        cancelled: AtomicUsize,
    }

    // The guard records cancellation when the set drops a stalled response.
    struct PendingRead(Arc<Observed>);

    impl Drop for PendingRead {
        fn drop(&mut self) {
            self.0.active.fetch_sub(1, Ordering::SeqCst);
            self.0.cancelled.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// Serves documents from memory, and never answers for `stalled`.
    struct Stalling {
        documents: HashMap<&'static str, Value>,
        stalled: &'static str,
        fault: Option<TransportFault>,
        observed: Arc<Observed>,
    }

    impl RedfishTransport for Stalling {
        async fn get(&self, uri: &str) -> Result<Value, TransportFault> {
            self.observed
                .requests
                .lock()
                .expect("not poisoned")
                .push(uri.to_owned());

            if uri == self.stalled {
                self.observed.active.fetch_add(1, Ordering::SeqCst);
                let _pending = PendingRead(Arc::clone(&self.observed));
                return std::future::pending().await;
            }

            if let Some(fault) = self.fault.filter(|_| uri == CPU1) {
                return Err(fault);
            }

            self.documents
                .get(uri)
                .cloned()
                .ok_or(TransportFault::Status(404))
        }

        async fn events(&self, _: &str, _: Option<&str>) -> Result<EventFrames, TransportFault> {
            Err(TransportFault::Status(404))
        }
    }

    fn set(
        targets: &[&str],
        stalled: &'static str,
        fan_out: usize,
        observed: &Arc<Observed>,
        fault: Option<TransportFault>,
    ) -> SensorReadSet<Stalling> {
        let document = |fixture: &str| serde_json::from_str(fixture).expect("a fixture");
        let documents = HashMap::from([
            (
                "/redfish/v1",
                document(include_str!("../tests/fixtures/logs/service-root.json")),
            ),
            (
                CPU1,
                document(include_str!("../tests/fixtures/sensor/nominal.json")),
            ),
            (
                CPU2,
                document(include_str!("../tests/fixtures/sensor/nominal-cpu2.json")),
            ),
        ]);
        let endpoint = EndpointContext::builder()
            .endpoint_id("bmc-lab-07")
            .build()
            .expect("a valid endpoint");
        SensorReadSet::new(
            endpoint,
            targets.iter().copied(),
            Arc::new(RedfishService::new(Stalling {
                documents,
                stalled,
                fault,
                observed: Arc::clone(observed),
            })),
        )
        .with_fan_out(NonZeroUsize::new(fan_out).expect("not zero"))
    }

    fn sampled(parts: &super::AcquisitionParts) -> Vec<(&str, &NumericValue)> {
        parts
            .payloads()
            .iter()
            .find_map(|(_, payload)| match payload {
                Payload::Readings(readings) => Some(
                    readings
                        .samples()
                        .iter()
                        .map(|sample| (sample.key().subject().id(), sample.value()))
                        .collect(),
                ),
                _ => None,
            })
            .unwrap_or_default()
    }

    #[tokio::test]
    async fn a_target_still_reading_at_the_deadline_is_a_timeout_and_the_rest_ship() {
        for (stalled, unread, survivor, value) in [
            (CPU1, "Targets[0]", "CPU2Temp", 51.0),
            (CPU2, "Targets[1]", "CPU1Temp", 47.5),
        ] {
            let observed = Arc::new(Observed::default());
            let started = Instant::now();

            let parts = perform_within(
                &set(&[CPU1, CPU2], stalled, 2, &observed, None),
                Duration::from_millis(200),
            )
            .await
            .expect("an answered target survives another's timeout");

            assert_eq!(
                sampled(&parts),
                [(survivor, &NumericValue::double(value).expect("finite"))],
                "{stalled}"
            );

            assert!(started.elapsed() >= Duration::from_millis(200));

            assert_eq!(
                *observed.requests.lock().expect("not poisoned"),
                ["/redfish/v1", CPU1, CPU2]
            );

            assert_eq!(observed.active.load(Ordering::SeqCst), 0);
            assert_eq!(observed.cancelled.load(Ordering::SeqCst), 1);

            let paths: Vec<_> = parts.issues().iter().map(ProjectionIssue::path).collect();

            assert_eq!(paths, [unread], "{stalled}");
        }
    }

    #[tokio::test]
    async fn a_target_waiting_for_a_slot_at_the_deadline_is_reported_as_cut() {
        let observed = Arc::new(Observed::default());
        let cpu3 = "/redfish/v1/Chassis/1U/Sensors/CPU3Temp";

        let parts = perform_within(
            &set(&[CPU1, CPU2, cpu3], CPU2, 1, &observed, None),
            Duration::from_millis(200),
        )
        .await
        .expect("the first target answered");

        assert_eq!(
            sampled(&parts),
            [("CPU1Temp", &NumericValue::double(47.5).expect("finite"))]
        );

        let paths: Vec<_> = parts.issues().iter().map(ProjectionIssue::path).collect();

        assert_eq!(paths, ["Targets[1]", TRUNCATED_WALK_LOCATOR]);

        assert_eq!(
            *observed.requests.lock().expect("not poisoned"),
            ["/redfish/v1", CPU1, CPU2]
        );

        assert_eq!(observed.active.load(Ordering::SeqCst), 0);
        assert_eq!(observed.cancelled.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_set_with_nothing_answered_by_the_deadline_times_out() {
        let observed = Arc::new(Observed::default());

        let failure = perform_within(
            &set(&[CPU1, CPU2], CPU1, 1, &observed, None),
            Duration::from_millis(200),
        )
        .await
        .expect_err("nothing answered");

        assert_eq!(failure.class(), AcquisitionFailureClass::Timeout);
        assert_eq!(failure.retryable(), Some(true));

        assert_eq!(
            *observed.requests.lock().expect("not poisoned"),
            ["/redfish/v1", CPU1]
        );

        assert_eq!(observed.active.load(Ordering::SeqCst), 0);
        assert_eq!(observed.cancelled.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn body_and_transfer_faults_keep_siblings_but_connection_loss_stops_dispatch() {
        // The transport owns JSON decoding and reports a broken body at this boundary.
        for (fault, detail) in [
            (
                TransportFault::Body,
                "target not read (Protocol): Redfish response was not JSON",
            ),
            (
                TransportFault::Transfer,
                "target not read (Protocol): Redfish HTTP transfer failed",
            ),
            (TransportFault::Connect, ""),
        ] {
            let observed = Arc::new(Observed::default());
            let read = set(&[CPU1, CPU2], "", 1, &observed, Some(fault));

            let result = perform_within(&read, Duration::from_secs(1)).await;

            if fault == TransportFault::Connect {
                let failure = result.expect_err("connection loss indicts the endpoint");

                assert_eq!(failure.class(), AcquisitionFailureClass::Connectivity);
                assert_eq!(failure.retryable(), Some(true));

                assert_eq!(
                    *observed.requests.lock().expect("not poisoned"),
                    ["/redfish/v1", CPU1]
                );

                continue;
            }

            let parts = result.expect("the sibling survives a response fault");

            assert_eq!(
                sampled(&parts),
                [("CPU2Temp", &NumericValue::double(51.0).expect("finite"))],
                "{fault:?}"
            );

            assert_eq!(
                parts.issues(),
                &[ProjectionIssue::invalid("Targets[0]", detail)]
            );

            assert_eq!(
                *observed.requests.lock().expect("not poisoned"),
                ["/redfish/v1", CPU1, CPU2]
            );
        }
    }
}
