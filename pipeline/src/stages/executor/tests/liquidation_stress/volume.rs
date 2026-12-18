//! Replays seeded mixed batches and audits both pending and settled balances.
use super::*;
use rand::{Rng, SeedableRng, rngs::StdRng, seq::SliceRandom};
use std::time::Instant;

#[derive(Default)]
struct Report {
    attempts: [usize; 4],
    signed: [[usize; 4]; POOLS],
    paid: [usize; 4],
    repaid: [u64; 2],
    refused: usize,
    recovered: usize,
    peak: usize,
    latency_ms: Vec<u128>,
    last_paid: [usize; POOLS],
    longest_gap: usize,
}

impl Report {
    fn print(mut self, started: Instant, seed: u64) {
        self.latency_ms.sort_unstable();
        let percentile = |p| self.latency_ms[(self.latency_ms.len() - 1) * p / 100];
        let count = self.attempts.iter().sum::<usize>();
        assert_eq!(self.paid.iter().sum::<usize>() + self.refused, count);
        assert!(self.paid.iter().all(|n| *n > 0));
        for (pool, by_mode) in self.signed.iter().enumerate() {
            assert!(by_mode.iter().all(|n| *n > 0), "pool {pool} missed a mode: {by_mode:?}");
        }

        eprintln!(
            "seed={seed} modes={:?} attempts={:?} paid={:?} refused={} recovered={} repaid_wallet_supply={:?} \
             peak_pending={} max_gap_batches={} batches_ms_p50_p95_max={:?} attempts_per_sec={:.1}",
            Mode::ALL,
            self.attempts,
            self.paid,
            self.refused,
            self.recovered,
            self.repaid,
            self.peak,
            self.longest_gap,
            [percentile(50), percentile(95), percentile(100)],
            count as f64 / started.elapsed().as_secs_f64()
        );
    }
}

async fn workload(total: usize, width: usize, window: usize) {
    let seed = std::env::var("LIQ_STRESS_SEED").map_or(117, |s| s.parse().expect("numeric seed"));
    let mut random = StdRng::seed_from_u64(seed);
    let mut report = Report::default();
    let started = Instant::now();
    for start in (0..total).step_by(window) {
        let mut fixture = Fixture::new();
        let mut main = [START; POOLS];
        let mut free = [START; POOLS];
        let mut held = [0u64; POOLS];
        let mut payments = 0;
        for offset in (start..total.min(start + window)).step_by(width) {
            let time = Instant::now();
            let pass = offset / width;
            let mut requests = Vec::new();
            let mut pending_main = main;
            let mut pending_supply = free;
            for n in offset..(offset + width).min(start + window).min(total) {
                let mode = Mode::ALL[n % 4];
                let debt = (n / 4) % 5 + (pass % 2) * 5;
                let collateral = (debt + 5) % POOLS;
                let amount = random.random_range(1..=4) * 1_000u64;
                if mode.supply() {
                    pending_supply[debt] -= amount;
                } else {
                    pending_main[debt] -= amount + FEE;
                }
                report.attempts[mode as usize] += 1;
                requests.push(request(n as u64, mode, debt, collateral, amount));
            }
            requests.shuffle(&mut random);
            let mut lost = 0;
            let receipts = fixture
                .batch(&requests, |mut calls| {
                    assert_eq!(calls.len(), requests.len(), "seed={seed} offset={offset}");
                    report.peak = report.peak.max(calls.len());
                    for i in pass % 2 * 5..pass % 2 * 5 + 5 {
                        assert_eq!(
                            fixture.main(i).available(),
                            pending_main[i],
                            "seed={seed} main {i} pass={pass}"
                        );
                        assert_eq!(
                            fixture.supply(i),
                            pending_supply[i],
                            "seed={seed} supply {i} pass={pass}"
                        );
                    }
                    calls.shuffle(&mut random);
                    for call in calls {
                        let debt = call.request.debt_pool_id.as_slice()[1] as usize;
                        report.signed[debt][call.mode as usize] += 1;
                        let outcome = match random.random_range(0..20) {
                            0 => Outcome::Refused,
                            1 | 2 => Outcome::LostReply,
                            _ => Outcome::Paid,
                        };
                        if outcome == Outcome::Refused {
                            report.refused += 1;
                        } else {
                            let amount = call.request.debt_amount.0.to_u64().unwrap();
                            let i = call.request.debt_pool_id.as_slice()[1] as usize;
                            let j = call.request.collateral_pool_id.as_slice()[1] as usize;
                            if call.mode.supply() {
                                free[i] -= amount;
                            } else {
                                main[i] -= amount + FEE;
                            }
                            if call.mode.shares() {
                                held[j] += CREDIT;
                            }
                            payments += 1;
                            lost += usize::from(outcome == Outcome::LostReply);
                            report.paid[call.mode as usize] += 1;
                            report.repaid[call.mode.supply() as usize] += amount;
                            report.longest_gap = report.longest_gap.max(pass - report.last_paid[i]);
                            report.last_paid[i] = pass;
                        }
                        fixture.chain.complete(call, outcome);
                    }
                })
                .await;
            assert_eq!(receipts.len(), requests.len());
            assert_eq!(fixture.wal.pending_debts().unwrap().len(), lost);
            fixture.reopen();
            let recovered = fixture.recover().await;
            assert_eq!(recovered, lost, "seed={seed} pass={pass}");
            report.recovered += recovered;
            assert!(fixture.wal.pending_debts().unwrap().is_empty());
            assert_eq!(fixture.chain.payments(), payments);
            let counts = fixture.wal.status_counts().unwrap();
            assert_eq!(counts.values().sum::<i64>(), payments as i64);
            let share_rows = (held.iter().sum::<u64>() / CREDIT) as i64;
            let rows = |status| counts.get(&status).copied().unwrap_or_default();
            assert_eq!(rows(ResultStatus::HeldAsShares), share_rows);
            assert_eq!(rows(ResultStatus::Enqueued), payments as i64 - share_rows);
            for i in 0..POOLS {
                assert_eq!(fixture.chain.balance(ledger(i)), main[i]);
                assert_eq!(fixture.main(i).available(), main[i]);
                assert_eq!(fixture.chain.balance(pool(i)), free[i] + held[i]);
                assert_eq!(fixture.supply(i), free[i], "seed={seed} pool={i} pass={pass}");
            }
            report.latency_ms.push(time.elapsed().as_millis());
        }
        assert_eq!(fixture.recover().await, 0);
    }
    report.print(started, seed);
}

#[tokio::test]
async fn smoke() {
    workload(200, 20, 200).await;
}

#[tokio::test]
#[ignore = "2,000 mixed requests in repeatable 200-request windows"]
async fn stress_2k() {
    workload(2_000, 100, 200).await;
}

#[tokio::test]
#[ignore = "10,000 mixed requests in repeatable 200-request windows"]
async fn stress_10k() {
    workload(10_000, 100, 200).await;
}

#[tokio::test]
#[ignore = "100,000 mixed requests in repeatable 500-request windows"]
async fn soak_100k() {
    workload(100_000, 250, 500).await;
}
