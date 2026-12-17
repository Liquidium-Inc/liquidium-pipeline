use super::*;

#[test]
fn refill_fees_reduce_profit_without_adding_a_trade() {
    let file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(
        file.path(),
        "status,receive_symbol,realized_profit,expected_profit\nSuccess,ICP,80000,100000\nResupplyFee,ICP,-20000,0\n",
    )
    .unwrap();
    let registry = TokenRegistry::new(HashMap::new());
    let profits = compute_profits_snapshot(file.path().to_str().unwrap(), &registry).unwrap();
    assert_eq!(profits.rows.len(), 1);
    let row = &profits.rows[0];
    assert_eq!((row.count, row.realized, row.expected), (1, 60000, 100000));
}
