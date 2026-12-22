//! Replays the local cross-chain simulator's repayments through all four signed paths.
use super::*;
use crate::persistance::supply_reservations::SupplyJournalBlock;
use rand::{SeedableRng, rngs::StdRng, seq::SliceRandom};
use serde::Deserialize;
use std::collections::HashSet;

const SNAPSHOT: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../scripts/cross_chain/replay.json"
));
const WINDOW: usize = 200;

#[derive(Deserialize)]
struct Replay {
    profiles: HashMap<String, Profile>,
}

#[derive(Deserialize)]
struct Profile {
    fills: Vec<Fill>,
    statuses: HashMap<String, usize>,
    parameters: Parameters,
}

#[derive(Deserialize)]
struct Parameters {
    seed: u64,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
enum Asset {
    Usdc,
    Usdt,
    Btc,
    Eth,
    Icp,
}

#[derive(Clone, Copy, Deserialize)]
struct Fill {
    debt: Asset,
    collateral: Asset,
    repaid: u64,
    tokens: u64,
    shares: u64,
}

#[derive(Default)]
struct Audit {
    paid: [usize; 4],
    refused: usize,
    recovered: usize,
    delayed: usize,
    deferred: usize,
}

fn profile(name: &str) -> Profile {
    let mut replay: Replay = serde_json::from_str(SNAPSHOT).unwrap();
    replay.profiles.remove(name).unwrap()
}

fn reply(n: usize, mode: Mode, faults: bool) -> Outcome {
    if !faults {
        return Outcome::Paid;
    }
    match (n / 4 + mode as usize) % 10 {
        0 => Outcome::Refused,
        1 | 2 => Outcome::LostReply,
        3 if !mode.shares() => Outcome::FailedCollateral,
        _ => Outcome::Paid,
    }
}

fn balances(
    fixture: &Fixture,
    main: &[u64; POOLS],
    free: &[u64; POOLS],
    credits: &HashSet<Principal>,
) -> HashSet<Principal> {
    let mut blocked = HashSet::new();
    for i in 0..=Asset::Icp as usize {
        assert_eq!(fixture.main(i).available(), main[i], "Main ledger {i}");
        let snapshot = fixture
            .wal
            .funding_position_snapshot(key(i), shares(i, fixture.chain.balance(pool(i))));
        match snapshot {
            Ok(position) => assert_eq!(position.shares, free[i], "free supply in pool {i}"),
            Err(error) => {
                blocked.insert(pool(i));
                assert!(credits.contains(&pool(i)), "unrelated position blocked: {error}");
                assert!(matches!(error.downcast_ref::<SupplyJournalBlock>(),
                    Some(SupplyJournalBlock::PendingShareChange { position, .. }) if *position == key(i)));
            }
        }
    }
    blocked
}

#[derive(Clone, Copy)]
struct Offer {
    mode: Mode,
    fill: Fill,
    outcome: Outcome,
    credit: u64,
}

struct Window {
    offers: HashMap<Principal, Offer>,
    main: [u64; POOLS],
    free: [u64; POOLS],
    held: [u64; POOLS],
    statuses: HashMap<ResultStatus, i64>,
}

impl Window {
    /// Gives each route its own borrower and enough opening capital to cover every offer.
    fn prepare(
        fixture: &Fixture,
        range: std::ops::Range<usize>,
        fills: &[Fill],
        faults: bool,
    ) -> (Self, Vec<ExecutorRequest>) {
        let mut window = Self {
            offers: HashMap::new(),
            main: [START; POOLS],
            free: [START; POOLS],
            held: [0; POOLS],
            statuses: HashMap::new(),
        };
        let mut requests = Vec::new();
        for n in range {
            let mode = Mode::ALL[n % 4];
            let fill = fills[(n / 4) % fills.len()];
            let debt = fill.debt as usize;
            let mut req = request(n as u64, mode, debt, fill.collateral as usize, fill.repaid);
            let credit = if mode.shares() { fill.shares } else { fill.tokens };
            req.min_collateral_amount = credit.into();
            if mode.supply() {
                window.free[debt] += fill.repaid;
            } else {
                window.main[debt] += fill.repaid + FEE;
            }
            let offer = Offer {
                mode,
                fill,
                outcome: reply(n, mode, faults),
                credit,
            };
            assert!(window.offers.insert(req.liquidation.borrower, offer).is_none());
            requests.push(req);
        }
        for i in 0..POOLS {
            fixture.chain.set(pool(i), window.free[i]);
            fixture.chain.set(ledger(i), window.main[i]);
        }
        (window, requests)
    }

    /// Allows a retry only for supply with an observed pending credit in that exact position.
    fn check_pending(&self, fixture: &Fixture, batch: &[ExecutorRequest], calls: &[Call]) -> Vec<ExecutorRequest> {
        let mut main = self.main;
        let mut free = self.free;
        let mut credits = HashSet::new();
        let mut submitted = HashSet::new();
        for call in calls {
            let offer = self.offers[&call.request.borrower];
            let debt = offer.fill.debt as usize;
            assert!(submitted.insert(call.request.borrower));
            assert_eq!(call.mode, offer.mode);
            assert_eq!(call.request.debt_amount, offer.fill.repaid);
            assert_eq!(call.request.debt_pool_id, pool(debt));
            assert_eq!(call.request.collateral_pool_id, pool(offer.fill.collateral as usize));
            if offer.mode.shares() {
                credits.insert(call.request.collateral_pool_id);
            }
            if offer.mode.supply() {
                free[debt] -= offer.fill.repaid;
            } else {
                main[debt] -= offer.fill.repaid + FEE;
            }
        }
        let blocked = balances(fixture, &main, &free, &credits);
        assert_eq!(blocked, credits);
        let mut deferred = Vec::new();
        for req in batch {
            if !submitted.contains(&req.liquidation.borrower) {
                assert!(matches!(req.funding, SelectedFunding::Supply { .. }));
                assert!(blocked.contains(&req.liquidation.debt_pool_id));
                deferred.push(req.clone());
            }
        }
        deferred
    }

    fn settle(&mut self, chain: &Chain, call: Call, audit: &mut Audit) -> Outcome {
        let Offer {
            mode,
            fill,
            outcome,
            credit,
        } = self.offers.remove(&call.request.borrower).unwrap();
        chain.complete_with_credit(call, outcome, credit);
        if outcome == Outcome::Refused {
            audit.refused += 1;
            return outcome;
        }
        if mode.supply() {
            self.free[fill.debt as usize] -= fill.repaid;
        } else {
            self.main[fill.debt as usize] -= fill.repaid + FEE;
        }
        let status = if mode.shares() {
            self.held[fill.collateral as usize] += credit;
            ResultStatus::HeldAsShares
        } else if outcome == Outcome::FailedCollateral {
            audit.delayed += 1;
            ResultStatus::WaitingCollateral
        } else {
            ResultStatus::Enqueued
        };
        *self.statuses.entry(status).or_default() += 1;
        audit.paid[mode as usize] += 1;
        outcome
    }

    async fn reconcile(&self, fixture: &mut Fixture, lost: usize) {
        assert_eq!(fixture.wal.pending_debts().unwrap().len(), lost);
        fixture.reopen();
        assert_eq!(fixture.recover().await, lost);
        assert!(fixture.wal.pending_debts().unwrap().is_empty());
        assert_eq!(fixture.chain.payments() as i64, self.statuses.values().sum::<i64>());
        assert_eq!(fixture.wal.status_counts().unwrap(), self.statuses);
        assert!(balances(fixture, &self.main, &self.free, &HashSet::new()).is_empty());
        for i in 0..=Asset::Icp as usize {
            assert_eq!(fixture.chain.balance(ledger(i)), self.main[i]);
            assert_eq!(fixture.chain.balance(pool(i)), self.free[i] + self.held[i]);
        }
    }
}

async fn replay(name: &str, attempts: Option<usize>, width: usize, faults: bool) {
    let scenario = profile(name);
    let fills = scenario.fills;
    assert!(!fills.is_empty());
    let total = attempts.unwrap_or(fills.len() * 4);
    let mut random = StdRng::seed_from_u64(scenario.parameters.seed);
    let mut audit = Audit::default();
    for start in (0..total).step_by(WINDOW) {
        let mut fixture = Fixture::new();
        let range = start..(start + WINDOW).min(total);
        let (mut window, mut requests) = Window::prepare(&fixture, range, &fills, faults);
        requests.shuffle(&mut random);
        for chunk in requests.chunks(width) {
            let mut queue = chunk.to_vec();
            for turn in 0..2 {
                let batch = std::mem::take(&mut queue);
                if batch.is_empty() {
                    break;
                }
                let mut lost = 0;
                let receipts = fixture
                    .batch(&batch, |mut calls| {
                        queue = window.check_pending(&fixture, &batch, &calls);
                        assert!(turn == 0 || queue.is_empty(), "still blocked after share settlement");
                        audit.deferred += queue.len();
                        calls.shuffle(&mut random);
                        for call in calls {
                            let outcome = window.settle(&fixture.chain, call, &mut audit);
                            lost += usize::from(outcome == Outcome::LostReply);
                        }
                    })
                    .await;
                assert_eq!(receipts.len(), batch.len());
                window.reconcile(&mut fixture, lost).await;
                audit.recovered += lost;
            }
        }
        assert!(window.offers.is_empty());
        assert_eq!(fixture.recover().await, 0);
    }
    assert_eq!(audit.paid.iter().sum::<usize>() + audit.refused, total);
    assert!(audit.paid.iter().all(|count| *count > 0));
    if faults {
        assert!(audit.refused > 0 && audit.recovered > 0 && audit.delayed > 0);
    } else {
        assert_eq!(audit.paid, [fills.len(); 4]);
    }
    eprintln!(
        "{name} attempts={total} concurrency={width} paid={:?} refused={} recovered={} delayed={} deferred={}",
        audit.paid, audit.refused, audit.recovered, audit.delayed, audit.deferred
    );
}

#[tokio::test]
async fn quiet_then_normal() {
    let quiet = profile("quiet");
    assert!(quiet.fills.is_empty() && quiet.statuses.is_empty());
    replay("normal", None, 4, false).await;
}

#[tokio::test]
async fn simultaneous_burst() {
    replay("burst", None, 100, false).await;
}

#[tokio::test]
async fn disrupted_batches() {
    replay("stress", None, 12, true).await;
}

#[tokio::test]
#[ignore = "2,000 cross-chain attempts with overlapping repayments and delayed collateral"]
async fn stress_2k() {
    replay("stress", Some(2_000), 100, true).await;
}

#[tokio::test]
#[ignore = "10,000 cross-chain attempts in independent 200-request windows"]
async fn stress_10k() {
    replay("stress", Some(10_000), 100, true).await;
}
