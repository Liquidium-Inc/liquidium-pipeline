use super::*;
use crate::pipeline_agent::MockPipelineAgent;

fn ledger() -> Principal {
    Principal::from_text(ICP_LEDGER).unwrap()
}

fn transfer(id: u64, timestamp_nanos: u64) -> IcpIndexedTransaction {
    IcpIndexedTransaction {
        id,
        transaction: IcpTransaction {
            icrc1_memo: None,
            created_at_time: None,
            operation: IcpOperation::Transfer {
                to: "destination".into(),
                from: "source".into(),
                amount: IcpTokens { e8s: 30 },
                fee: None,
            },
            timestamp: Some(IcpTimeStamp { timestamp_nanos }),
        },
    }
}

async fn read_window(synced: u64, pages: Vec<Vec<IcpIndexedTransaction>>) -> Result<Vec<LedgerTransfer>, String> {
    let mut agent = MockPipelineAgent::new();
    agent
        .expect_call_update::<LedgerTip>()
        .once()
        .return_once(|_, method, _| {
            assert_eq!(method, "icrc3_get_blocks");
            Ok(LedgerTip {
                log_length: 10u8.into(),
            })
        });
    agent
        .expect_call_update::<IndexStatus>()
        .once()
        .return_once(move |_, method, _| {
            assert_eq!(method, "status");
            Ok(IndexStatus {
                num_blocks_synced: synced.into(),
            })
        });
    for transactions in pages {
        agent
            .expect_call_update::<Result<IcpAccountTransactions, IcpIndexError>>()
            .once()
            .return_once(move |_, _, _| Ok(Ok(IcpAccountTransactions { transactions })));
    }
    IndexLedgerHistory::new(Arc::new(agent))
        .verified_transfers_since(ledger(), Principal::anonymous().into(), 100)
        .await
}

#[tokio::test]
async fn verifies_coverage_and_includes_transfers_on_the_boundary() {
    let result = read_window(
        10,
        vec![vec![transfer(9, 110)], vec![transfer(7, 100), transfer(6, 90)]],
    )
    .await
    .unwrap();
    assert_eq!(result.iter().map(|tx| tx.index).collect::<Vec<_>>(), [9, 7]);
    assert!(read_window(9, vec![]).await.is_err());
}

#[tokio::test]
async fn an_unclassified_credit_or_a_repeated_page_cannot_prove_absence() {
    let mut mint = transfer(9, 110);
    mint.transaction.operation = IcpOperation::Mint {
        to: "destination".into(),
        amount: IcpTokens { e8s: 1 },
    };
    mint.transaction.timestamp = Some(IcpTimeStamp { timestamp_nanos: 100 });
    assert!(read_window(10, vec![vec![mint]]).await.is_err());
    assert!(
        read_window(10, vec![vec![transfer(9, 110)], vec![transfer(9, 110)]])
            .await
            .is_err()
    );
    assert!(read_window(10, vec![vec![transfer(9, 0)]]).await.is_err());
}

#[tokio::test]
async fn mint_before_the_cutoff_ends_the_verified_window_even_with_a_newer_creation_time() {
    let mut mint = transfer(8, 99);
    mint.transaction.created_at_time = Some(IcpTimeStamp { timestamp_nanos: 110 });
    mint.transaction.operation = IcpOperation::Mint {
        to: "destination".into(),
        amount: IcpTokens { e8s: 1 },
    };
    let transfers = read_window(10, vec![vec![transfer(9, 110), mint]]).await.unwrap();
    assert_eq!(transfers.len(), 1);
    assert_eq!(transfers[0].index, 9);
}
