//! Moves one outbound send through prepare, submit and settle.
//!
//! The record travels with the step's saved state, so the identity of a send
//! is durable before the send runs, and a restart resumes the same send.
use liquidium_pipeline_connectors::backend::cex_backend::CexBackendError;
use liquidium_pipeline_connectors::outbound::IcpSend;
use liquidium_pipeline_core::outbound::{OutboundIntent, OutboundSender, PreparedSend, SendOutcome};
use serde::{Deserialize, Serialize};

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum LedgerTransferAttempt {
    First,
    #[default]
    Replay,
}

impl LedgerTransferAttempt {
    /// Sends the saved transfer and keeps replay refusals unresolved because the original may have landed.
    pub(crate) async fn send(self, sender: &dyn OutboundSender, prepared: &PreparedSend) -> SendOutcome {
        match self {
            Self::First => sender.submit(prepared).await,
            Self::Replay => match sender.settle(prepared).await {
                SendOutcome::NeverLanded { reason }
                | SendOutcome::BelowMinimum { reason }
                | SendOutcome::Reverted { reason } => SendOutcome::Open { reason },
                outcome => outcome,
            },
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum OutboundPhase {
    /// Saved and not sent yet.
    Prepared,
    /// Sent without a decided answer, at this unix time in seconds.
    Submitted { at: i64 },
    /// The open window ran out while the chain stayed undecided.
    Parked { reason: String },
}

/// What an operator found. A parked send moves on only with one of these.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum OperatorDecision {
    /// The send happened; `receipt` is its proof.
    Landed { receipt: String },
    /// The send did not happen.
    Absent,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OutboundRecord {
    pub prepared: PreparedSend,
    pub phase: OutboundPhase,
    #[serde(default)]
    pub decision: Option<OperatorDecision>,
}

impl OutboundRecord {
    /// A send saved for the next cycle.
    pub fn prepared(prepared: PreparedSend) -> Self {
        Self {
            prepared,
            phase: OutboundPhase::Prepared,
            decision: None,
        }
    }

    /// True when a restart may resume this send without an operator: it was
    /// sent already, or sending it again cannot move funds twice.
    pub fn resumable(&self) -> bool {
        self.prepared.replay_safe || self.phase != OutboundPhase::Prepared
    }

    /// Settles uncertain sends after restart so a refused ICP replay cannot erase the original debit.
    pub fn mark_uncertain(&mut self, now: i64) {
        if self.phase == OutboundPhase::Prepared && (!self.prepared.replay_safe || IcpSend::is_icp(&self.prepared)) {
            self.phase = OutboundPhase::Submitted { at: now };
        }
    }

    /// True when only an operator can decide the send: it parked, or it may
    /// have run before a restart and a second run is not safe.
    pub fn needs_operator(&self) -> bool {
        matches!(self.phase, OutboundPhase::Parked { .. }) || !self.resumable()
    }

    /// Records an operator's decision. The next run asks the chain first and
    /// uses the decision only while the chain stays undecided.
    pub fn decide(&mut self, decision: OperatorDecision) {
        if !matches!(self.phase, OutboundPhase::Parked { .. }) {
            self.phase = OutboundPhase::Parked {
                reason: "an operator decided a send that may have run before a restart".to_string(),
            };
        }
        self.decision = Some(decision);
    }
}

/// What the step does after one drive.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Drive {
    /// The send happened. The record is cleared.
    Done { receipt: String },
    /// Come back on the next cycle.
    Wait,
    /// The step stopped. A park keeps the record; any other failure clears it,
    /// so the next cycle prepares a new send.
    Failed(OutboundError),
}

/// Prepares a send and saves it. The send itself runs on the next cycle,
/// after the record is durable.
async fn start_outbound(record: &mut Option<OutboundRecord>, sender: &dyn OutboundSender, intent: &OutboundIntent) -> Drive {
    match sender.prepare(intent).await {
        Ok(prepared) => {
            *record = Some(OutboundRecord::prepared(prepared));
            Drive::Wait
        }
        Err(reason) => Drive::Failed(OutboundError::Retry(reason)),
    }
}

/// Advances a saved send by one step, and clears it once it is decided.
async fn advance_outbound(record: &mut Option<OutboundRecord>, sender: &dyn OutboundSender, now: i64) -> Drive {
    let Some(saved) = record.as_mut() else {
        return Drive::Failed(OutboundError::Retry("no outbound send is saved".to_string()));
    };
    let drive = advance_saved(saved, sender, now).await;
    if !matches!(drive, Drive::Wait | Drive::Failed(OutboundError::Park(_))) {
        *record = None;
    }
    drive
}

/// Checks parked sends before applying operator decisions unless the check itself sends funds.
async fn advance_saved(saved: &mut OutboundRecord, sender: &dyn OutboundSender, now: i64) -> Drive {
    if IcpSend::is_icp(&saved.prepared) {
        if let OutboundPhase::Parked { reason } = &saved.phase {
            return decide_parked(saved, reason);
        }
        let created =
            IcpSend::from_prepared(&saved.prepared).map(|send| (send.created_at_time_nanos / 1_000_000_000) as i64);
        if !created.is_ok_and(|at| now.saturating_sub(at) <= sender.open_window_secs(&saved.prepared)) {
            let reason = format!(
                "ICP send {} is outside its automatic replay window or unreadable",
                saved.prepared.identity
            );
            saved.phase = OutboundPhase::Parked { reason: reason.clone() };
            return Drive::Failed(OutboundError::Park(reason));
        }
    }
    let (outcome, submitted_at) = match &saved.phase {
        OutboundPhase::Prepared => (sender.submit(&saved.prepared).await, now),
        OutboundPhase::Submitted { at } => (sender.settle(&saved.prepared).await, *at),
        OutboundPhase::Parked { reason } => match sender.settle(&saved.prepared).await {
            SendOutcome::Open { .. } => return decide_parked(saved, reason),
            // An answer cannot stop a send the chain may still take, so it
            // waits until a replacement or a cancel uses the nonce.
            SendOutcome::InFlight { reason } => {
                let reason =
                    format!("{reason}; it can still land, so replace or cancel it before an operator decision applies");
                saved.phase = OutboundPhase::Parked { reason: reason.clone() };
                return Drive::Failed(OutboundError::Park(reason));
            }
            outcome => (outcome, now),
        },
    };
    match outcome {
        SendOutcome::Landed { receipt } => Drive::Done { receipt },
        SendOutcome::NeverLanded { reason } => Drive::Failed(OutboundError::Retry(reason)),
        SendOutcome::BelowMinimum { reason } => Drive::Failed(OutboundError::BelowMinimum(reason)),
        SendOutcome::Deferred { reason } => Drive::Failed(OutboundError::Deferred(reason)),
        SendOutcome::Reverted { reason } => Drive::Failed(OutboundError::Reverted(reason)),
        SendOutcome::Open { reason } | SendOutcome::InFlight { reason } => {
            let window = sender.open_window_secs(&saved.prepared);
            if now.saturating_sub(submitted_at) > window {
                let reason = format!(
                    "{} send {} has no decided answer after {window}s: {reason}; record an operator decision",
                    saved.prepared.sender, saved.prepared.identity
                );
                saved.phase = OutboundPhase::Parked { reason: reason.clone() };
                return Drive::Failed(OutboundError::Park(reason));
            }
            saved.phase = OutboundPhase::Submitted { at: submitted_at };
            Drive::Wait
        }
    }
}

/// Why one step did not finish its send.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum OutboundError {
    /// The send did not happen; the next cycle prepares a new one.
    #[error("{0}")]
    Retry(String),
    /// The send may have run; an operator must decide.
    #[error("{0}")]
    Park(String),
    /// The receiver refuses the amount as too small, so a new send of it fails too.
    #[error("{0}")]
    BelowMinimum(String),
    /// The sender was not ready and the send did not happen. The caller waits,
    /// and the next cycle prepares a new send.
    #[error("{0}")]
    Deferred(String),
    /// The send was mined and reverted, so no funds moved. A new send is safe;
    /// the caller bounds how many, because each one costs gas.
    #[error("{0}")]
    Reverted(String),
}

/// A send failure inside a CEX leg step keeps the kinds the leg decides on.
impl From<OutboundError> for CexBackendError {
    fn from(error: OutboundError) -> Self {
        match error {
            OutboundError::BelowMinimum(message) => CexBackendError::BelowMinimum(message),
            // A step that does not bound its resubmits leaves a revert to an operator.
            OutboundError::Park(message) | OutboundError::Reverted(message) => CexBackendError::Ambiguous(message),
            OutboundError::Retry(message) | OutboundError::Deferred(message) => CexBackendError::Other(message),
        }
    }
}

/// One drive of a saved send; `intent` starts a new one.
pub async fn step_outbound(
    record: &mut Option<OutboundRecord>,
    sender: &dyn OutboundSender,
    intent: Option<&OutboundIntent>,
    now: i64,
) -> Result<Option<String>, OutboundError> {
    let drive = match intent {
        Some(intent) => start_outbound(record, sender, intent).await,
        None => advance_outbound(record, sender, now).await,
    };
    match drive {
        Drive::Done { receipt } => Ok(Some(receipt)),
        Drive::Wait => Ok(None),
        Drive::Failed(error) => Err(error),
    }
}

fn decide_parked(saved: &OutboundRecord, reason: &str) -> Drive {
    match &saved.decision {
        Some(OperatorDecision::Landed { receipt }) => Drive::Done {
            receipt: receipt.clone(),
        },
        Some(OperatorDecision::Absent) => Drive::Failed(OutboundError::Retry(format!(
            "operator confirmed {} send {} did not happen",
            saved.prepared.sender, saved.prepared.identity
        ))),
        None => Drive::Failed(OutboundError::Park(reason.to_string())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use candid::{Nat, Principal};
    use liquidium_pipeline_core::account::model::ChainAccount;
    use liquidium_pipeline_core::outbound::MockOutboundSender;
    use liquidium_pipeline_core::tokens::chain_token::ChainToken;

    fn intent() -> OutboundIntent {
        OutboundIntent {
            token: ChainToken::Icp {
                ledger: Principal::anonymous(),
                symbol: "ckUSDC".into(),
                decimals: 6,
                fee: Nat::from(10_000u64),
            },
            to: ChainAccount::IcpLedger("00".into()),
            amount_native: Nat::from(5u64),
        }
    }

    fn prepared() -> PreparedSend {
        PreparedSend {
            sender: "test".into(),
            identity: "id-1".into(),
            payload: "{}".into(),
            replay_safe: true,
        }
    }

    fn sender(submit: SendOutcome, settle: Vec<SendOutcome>) -> MockOutboundSender {
        let mut sender = MockOutboundSender::new();
        sender.expect_prepare().returning(|_| Ok(prepared()));
        sender.expect_submit().returning(move |_| submit.clone());
        let mut settle = settle.into_iter();
        sender
            .expect_settle()
            .returning(move |_| settle.next().expect("no further settle expected"));
        sender.expect_open_window_secs().returning(|_| 60);
        sender
    }

    fn open() -> SendOutcome {
        SendOutcome::Open { reason: "rpc timeout".into() }
    }

    #[tokio::test]
    async fn a_restarted_icp_send_settles_without_resetting_its_deadline_or_resending_after_review() {
        let mut transfer = prepared();
        transfer.sender = "icp".into();
        transfer.payload = serde_json::to_string(&IcpSend {
            ledger: Principal::anonymous(),
            to: intent().to,
            amount: 5u8.into(),
            fee: None,
            created_at_time_nanos: 7_000_000_000,
        })
        .unwrap();
        let mut saved = OutboundRecord::prepared(transfer);
        saved.mark_uncertain(3000);
        saved.mark_uncertain(3001);
        assert_eq!(saved.phase, OutboundPhase::Submitted { at: 3000 });

        let mut sender = MockOutboundSender::new();
        sender.expect_submit().never();
        sender.expect_settle().once().return_once(|_| open());
        sender.expect_open_window_secs().return_const(3600i64);
        assert_eq!(advance_saved(&mut saved, &sender, 3002).await, Drive::Wait);
        assert!(matches!(
            advance_saved(&mut saved, &sender, 3608).await,
            Drive::Failed(OutboundError::Park(_))
        ));
        saved.decide(OperatorDecision::Absent);
        assert!(matches!(
            advance_saved(&mut saved, &sender, 3609).await,
            Drive::Failed(OutboundError::Retry(_))
        ));
    }

    #[tokio::test]
    async fn the_send_runs_only_after_its_record_is_saved() {
        let sender = sender(SendOutcome::Landed { receipt: "block-7".into() }, vec![]);
        let mut record = None;

        assert_eq!(start_outbound(&mut record, &sender, &intent()).await, Drive::Wait);
        assert_eq!(record.as_ref().unwrap().phase, OutboundPhase::Prepared);

        assert_eq!(
            advance_outbound(&mut record, &sender, 100).await,
            Drive::Done { receipt: "block-7".into() }
        );
        assert!(record.is_none());
    }

    #[tokio::test]
    async fn an_open_send_is_settled_each_cycle_then_parks_after_its_window() {
        let sender = sender(open(), vec![open(), open()]);
        let mut record = None;
        start_outbound(&mut record, &sender, &intent()).await;

        assert_eq!(advance_outbound(&mut record, &sender, 100).await, Drive::Wait);
        assert_eq!(record.as_ref().unwrap().phase, OutboundPhase::Submitted { at: 100 });
        assert_eq!(advance_outbound(&mut record, &sender, 150).await, Drive::Wait);

        let Drive::Failed(OutboundError::Park(reason)) = advance_outbound(&mut record, &sender, 161).await else {
            panic!("the window ran out");
        };
        assert!(reason.contains("no decided answer"), "{reason}");
        assert!(matches!(record.as_ref().unwrap().phase, OutboundPhase::Parked { .. }));
    }

    #[tokio::test]
    async fn a_proven_failure_clears_the_record_for_a_new_send() {
        let sender = sender(open(), vec![SendOutcome::NeverLanded { reason: "expired".into() }]);
        let mut record = None;
        start_outbound(&mut record, &sender, &intent()).await;
        advance_outbound(&mut record, &sender, 100).await;

        assert_eq!(
            advance_outbound(&mut record, &sender, 120).await,
            Drive::Failed(OutboundError::Retry("expired".into()))
        );
        assert!(record.is_none());
    }

    #[tokio::test]
    async fn a_refused_send_clears_its_record_and_keeps_its_kind() {
        let reason = "refused".to_string();
        let cases = [
            (
                SendOutcome::BelowMinimum { reason: reason.clone() },
                OutboundError::BelowMinimum(reason.clone()),
            ),
            (
                SendOutcome::Deferred { reason: reason.clone() },
                OutboundError::Deferred(reason.clone()),
            ),
            (
                SendOutcome::Reverted { reason: reason.clone() },
                OutboundError::Reverted(reason.clone()),
            ),
        ];
        for (refusal, expected) in cases {
            let sender = sender(refusal, vec![]);
            let mut record = None;

            assert_eq!(
                step_outbound(&mut record, &sender, Some(&intent()), 100).await,
                Ok(None)
            );
            assert_eq!(step_outbound(&mut record, &sender, None, 100).await, Err(expected));
            assert!(record.is_none());
        }
    }

    #[tokio::test]
    async fn a_parked_send_moves_only_on_the_chain_or_a_recorded_decision() {
        let parked = |decision| {
            Some(OutboundRecord {
                prepared: prepared(),
                phase: OutboundPhase::Parked {
                    reason: "undecided".into(),
                },
                decision,
            })
        };

        // A release without a decision parks again.
        let mut record = parked(None);
        let Drive::Failed(OutboundError::Park(_)) =
            advance_outbound(&mut record, &sender(open(), vec![open()]), 500).await
        else {
            panic!("no decision recorded");
        };
        assert!(record.is_some());

        // Each decision moves it on.
        let mut record = parked(Some(OperatorDecision::Landed { receipt: "block-9".into() }));
        assert_eq!(
            advance_outbound(&mut record, &sender(open(), vec![open()]), 500).await,
            Drive::Done { receipt: "block-9".into() }
        );
        let mut record = parked(Some(OperatorDecision::Absent));
        assert!(matches!(
            advance_outbound(&mut record, &sender(open(), vec![open()]), 500).await,
            Drive::Failed(OutboundError::Retry(_))
        ));
        assert!(record.is_none());

        // The chain outranks the operator: a landed send is never sent again.
        let mut record = parked(Some(OperatorDecision::Absent));
        assert_eq!(
            advance_outbound(
                &mut record,
                &sender(open(), vec![SendOutcome::Landed { receipt: "block-3".into() }]),
                500
            )
            .await,
            Drive::Done { receipt: "block-3".into() }
        );
    }

    /// Review finding 3: an absent answer for a send the chain may still take
    /// would let a second send follow while the first can still land.
    #[tokio::test]
    async fn an_in_flight_send_stays_parked_until_it_can_no_longer_land() {
        let in_flight = || SendOutcome::InFlight {
            reason: "transaction 0xab at nonce 7 is not mined yet".into(),
        };
        let mut record = Some(OutboundRecord {
            prepared: prepared(),
            phase: OutboundPhase::Parked {
                reason: "undecided".into(),
            },
            decision: Some(OperatorDecision::Absent),
        });

        let Drive::Failed(OutboundError::Park(reason)) =
            advance_outbound(&mut record, &sender(open(), vec![in_flight()]), 500).await
        else {
            panic!("an in-flight send must stay parked");
        };
        assert!(reason.contains("replace or cancel"), "{reason}");
        let saved = record.as_ref().expect("the record stays");
        assert_eq!(saved.phase, OutboundPhase::Parked { reason });
        assert_eq!(saved.decision, Some(OperatorDecision::Absent), "the answer waits");

        // A cancel at the nonce leaves the chain undecided, so the answer applies.
        assert!(matches!(
            advance_outbound(&mut record, &sender(open(), vec![open()]), 600).await,
            Drive::Failed(OutboundError::Retry(_))
        ));
        assert!(record.is_none());
    }

    #[tokio::test]
    async fn a_refused_prepare_is_a_plain_retry_with_nothing_saved() {
        let mut sender = MockOutboundSender::new();
        sender.expect_prepare().returning(|_| Err("unsupported token".into()));
        let mut record = None;

        assert_eq!(
            start_outbound(&mut record, &sender, &intent()).await,
            Drive::Failed(OutboundError::Retry("unsupported token".into()))
        );
        assert!(record.is_none());
    }

    #[test]
    fn a_saved_record_round_trips() {
        let record = OutboundRecord {
            prepared: prepared(),
            phase: OutboundPhase::Submitted { at: 42 },
            decision: Some(OperatorDecision::Absent),
        };
        let restored: OutboundRecord = serde_json::from_str(&serde_json::to_string(&record).unwrap()).unwrap();
        assert_eq!(restored, record);
    }
}
