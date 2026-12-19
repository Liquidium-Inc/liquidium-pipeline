use bitcoin::{Address as BitcoinAddress, Network};
use candid::{CandidType, Deserialize, Encode, Nat, Principal};
use icrc_ledger_types::{
    icrc1::account::Account,
    icrc106::errors::Icrc106Error,
    icrc3::transactions::{GetTransactionsRequest, GetTransactionsResponse, Transaction, TransactionRange},
};
use num_traits::ToPrimitive;
use std::str::FromStr;

use super::{
    BridgeDestination, BridgeDestinationKind, BridgeRouteSpec, BridgeSweepRoute, catalog::BRIDGE_ROUTE_CATALOG,
};
use crate::pipeline_agent::PipelineAgent;

#[derive(CandidType)]
struct AccountTransactionsArgs {
    account: Account,
    start: Option<Nat>,
    max_results: Nat,
}

#[derive(CandidType, Deserialize)]
pub(super) struct AccountTransactions {
    pub(super) transactions: Vec<IndexedTransaction>,
}

#[derive(CandidType, Deserialize)]
pub(super) struct IndexedTransaction {
    pub(super) id: Nat,
    pub(super) transaction: Transaction,
}

#[derive(CandidType, Deserialize)]
pub(super) struct AccountTransactionsError {
    pub(super) message: String,
}

pub(super) type AccountTransactionsAnswer = Result<AccountTransactions, AccountTransactionsError>;

#[derive(Clone, Copy)]
pub(crate) enum IndexRead {
    Query,
    Replicated,
}

impl IndexRead {
    pub(crate) async fn call<A: PipelineAgent + ?Sized, R: CandidType + serde::de::DeserializeOwned + 'static>(
        self,
        agent: &A,
        canister: &Principal,
        method: &str,
        args: Vec<u8>,
    ) -> Result<R, String> {
        match self {
            Self::Query => agent.call_query(canister, method, args).await,
            Self::Replicated => agent.call_update(canister, method, args).await,
        }
    }

    pub(crate) async fn ledger_index<A: PipelineAgent + ?Sized>(
        self,
        agent: &A,
        ledger: Principal,
    ) -> Result<Principal, String> {
        let arg = Encode!().map_err(|error| error.to_string())?;
        let answer: Result<Principal, Icrc106Error> =
            self.call(agent, &ledger, "icrc106_get_index_principal", arg).await?;
        answer.map_err(|error| format!("ledger {ledger} names no index canister: {error:?}"))
    }
}

/// Returns the index declared by the ledger through ICRC-106.
pub async fn ledger_index<A: PipelineAgent + ?Sized>(agent: &A, ledger: Principal) -> Result<Principal, String> {
    IndexRead::Query.ledger_index(agent, ledger).await
}

/// The newest `max_results` transactions of `account` with their block
/// indexes, newest first, from the ledger's index canister.
pub async fn account_transactions<A: PipelineAgent + ?Sized>(
    agent: &A,
    index: Principal,
    account: &Account,
    max_results: u64,
) -> Result<Vec<(u64, Transaction)>, String> {
    account_transactions_page(agent, index, account, None, max_results, IndexRead::Query).await
}

pub(crate) async fn account_transactions_page<A: PipelineAgent + ?Sized>(
    agent: &A,
    index: Principal,
    account: &Account,
    before: Option<u64>,
    max_results: u64,
    read: IndexRead,
) -> Result<Vec<(u64, Transaction)>, String> {
    let request = AccountTransactionsArgs {
        account: *account,
        start: before.map(Nat::from),
        max_results: Nat::from(max_results),
    };
    let arg = Encode!(&request).map_err(|error| error.to_string())?;
    let answer: AccountTransactionsAnswer = read.call(agent, &index, "get_account_transactions", arg).await?;
    answer
        .map_err(|error| format!("index {index} did not list {account}: {}", error.message))?
        .transactions
        .into_iter()
        .map(|entry| Ok((nat_index(&entry.id)?, entry.transaction)))
        .collect()
}

fn nat_index(value: &Nat) -> Result<u64, String> {
    value
        .0
        .to_u64()
        .ok_or_else(|| format!("ledger index {value} does not fit in u64"))
}

/// Parses a source ICP account from either textual `Account` form or principal text.
/// If only principal text is provided, `subaccount` is set to `None`.
pub(super) fn parse_source_icp_account(source_address: &str) -> Result<Account, String> {
    if let Ok(account) = Account::from_str(source_address.trim()) {
        return Ok(account);
    }
    if let Ok(owner) = Principal::from_str(source_address.trim()) {
        return Ok(Account {
            owner,
            subaccount: None,
        });
    }
    Err(format!(
        "invalid source ICP account '{}'; expected principal or Account text",
        source_address
    ))
}

/// Verifies reverse-route source account ownership and enforces principal-only source
/// accounts for bridge flow safety.
pub(super) fn ensure_source_matches_bridge_owner(
    source_account: &Account,
    bridge_owner: Principal,
) -> Result<(), String> {
    if source_account.owner != bridge_owner {
        return Err(format!(
            "source ICP account owner {} does not match configured bridge owner {}",
            source_account.owner, bridge_owner
        ));
    }
    if source_account.subaccount.is_some() {
        return Err(
            "bridge reverse route requires principal-only source account (subaccount must be None)".to_string(),
        );
    }
    Ok(())
}

/// The transaction `ledger` recorded at `block_index`, from the ledger or,
/// for an older block, from its archive.
pub(super) async fn ledger_transaction<A: PipelineAgent + ?Sized>(
    agent: &A,
    ledger: Principal,
    block_index: u64,
    what: &str,
) -> Result<Transaction, String> {
    let request = GetTransactionsRequest {
        start: Nat::from(block_index),
        length: Nat::from(1u8),
    };
    let arg = Encode!(&request).map_err(|error| error.to_string())?;
    let response: GetTransactionsResponse = agent.call_query(&ledger, "get_transactions", arg.clone()).await?;
    match response.transactions.into_iter().next() {
        Some(transaction) if response.first_index == block_index => Ok(transaction),
        _ => {
            let archive = response
                .archived_transactions
                .into_iter()
                .next()
                .ok_or_else(|| format!("the {what} ledger has no block {block_index}"))?;
            let range: TransactionRange = agent
                .call_query(&archive.callback.canister_id, &archive.callback.method, arg)
                .await?;
            range
                .transactions
                .into_iter()
                .next()
                .ok_or_else(|| format!("the {what} archive has no block {block_index}"))
        }
    }
}

fn validate_solana_address(address: &str, field_name: &str) -> Result<(), String> {
    let trimmed = address.trim();
    if trimmed.is_empty() {
        return Err(format!("{field_name} must not be empty"));
    }

    let decoded = bs58::decode(trimmed)
        .into_vec()
        .map_err(|e| format!("invalid {field_name} '{trimmed}': {e}"))?;
    if decoded.len() != 32 {
        return Err(format!(
            "invalid {field_name} '{trimmed}': expected 32-byte pubkey, got {} bytes",
            decoded.len()
        ));
    }

    Ok(())
}

pub fn resolve_route(source_asset: &str, source_chain: &str, target_asset: &str) -> Option<&'static BridgeRouteSpec> {
    BRIDGE_ROUTE_CATALOG.iter().find(|route| {
        source_asset.eq_ignore_ascii_case(route.source_asset)
            && source_chain.eq_ignore_ascii_case(route.source_chain)
            && target_asset.eq_ignore_ascii_case(route.target_asset)
    })
}

/// The route that moves `source_asset` off `source_chain`, whatever serves it.
pub fn resolve_route_by_source(source_asset: &str, source_chain: &str) -> Option<&'static BridgeRouteSpec> {
    BRIDGE_ROUTE_CATALOG.iter().find(|route| {
        source_asset.eq_ignore_ascii_case(route.source_asset) && source_chain.eq_ignore_ascii_case(route.source_chain)
    })
}

pub fn resolve_cketh_forward_route_by_source(
    source_asset: &str,
    source_chain: &str,
) -> Option<&'static BridgeRouteSpec> {
    BRIDGE_ROUTE_CATALOG.iter().find(|route| {
        route.route_kind.is_cketh_forward()
            && source_asset.eq_ignore_ascii_case(route.source_asset)
            && source_chain.eq_ignore_ascii_case(route.source_chain)
    })
}

pub fn resolve_cketh_reverse_route_by_source(
    source_asset: &str,
    source_chain: &str,
) -> Option<&'static BridgeRouteSpec> {
    BRIDGE_ROUTE_CATALOG.iter().find(|route| {
        route.route_kind.is_cketh_reverse()
            && source_asset.eq_ignore_ascii_case(route.source_asset)
            && source_chain.eq_ignore_ascii_case(route.source_chain)
    })
}

/// The exchange-transport route that moves an ICP asset out to another chain,
/// whatever the bridge behind it. Direction and eligibility come from the
/// catalog, not from the symbol.
pub fn resolve_reverse_route_by_source(source_asset: &str, source_chain: &str) -> Option<&'static BridgeRouteSpec> {
    BRIDGE_ROUTE_CATALOG.iter().find(|route| {
        route.exchange_transport
            && route.source_chain.eq_ignore_ascii_case("ICP")
            && source_asset.eq_ignore_ascii_case(route.source_asset)
            && source_chain.eq_ignore_ascii_case(route.source_chain)
    })
}

/// The exchange-transport route that delivers the target asset into an ICP account.
pub fn resolve_forward_route_by_target(target_asset: &str) -> Option<&'static BridgeRouteSpec> {
    BRIDGE_ROUTE_CATALOG.iter().find(|route| {
        route.exchange_transport
            && route.destination_kind == BridgeDestinationKind::IcpAccount
            && target_asset.eq_ignore_ascii_case(route.target_asset)
    })
}

pub fn resolve_cketh_forward_route_by_target(target_asset: &str) -> Option<&'static BridgeRouteSpec> {
    BRIDGE_ROUTE_CATALOG
        .iter()
        .find(|route| route.route_kind.is_cketh_forward() && target_asset.eq_ignore_ascii_case(route.target_asset))
}

pub fn cketh_forward_routes() -> Vec<BridgeSweepRoute> {
    BRIDGE_ROUTE_CATALOG
        .iter()
        .filter(|route| route.route_kind.is_cketh_forward())
        .map(|route| BridgeSweepRoute {
            source_asset: route.source_asset.to_string(),
            source_chain: route.source_chain.to_string(),
            target_asset: route.target_asset.to_string(),
            min_sweep_amount: route.min_sweep_amount,
        })
        .collect()
}

pub fn cketh_reverse_routes() -> Vec<BridgeSweepRoute> {
    BRIDGE_ROUTE_CATALOG
        .iter()
        .filter(|route| route.route_kind.is_cketh_reverse())
        .map(|route| BridgeSweepRoute {
            source_asset: route.source_asset.to_string(),
            source_chain: route.source_chain.to_string(),
            target_asset: route.target_asset.to_string(),
            min_sweep_amount: route.min_sweep_amount,
        })
        .collect()
}

pub fn validate_destination_for_route(route: &BridgeRouteSpec, destination: &BridgeDestination) -> Result<(), String> {
    if destination.kind() != route.destination_kind {
        return Err(format!(
            "invalid destination type for route {}@{} -> {}; expected {:?}, got {:?}",
            route.source_asset,
            route.source_chain,
            route.target_asset,
            route.destination_kind,
            destination.kind()
        ));
    }

    match destination {
        BridgeDestination::BtcAddress(address) => {
            let trimmed = address.trim();
            if trimmed.is_empty() {
                return Err("destination BTC address must not be empty".to_string());
            }
            let parsed = BitcoinAddress::from_str(trimmed)
                .map_err(|e| format!("invalid BTC destination address '{trimmed}': {e}"))?;
            parsed
                .require_network(Network::Bitcoin)
                .map_err(|_| format!("BTC destination address '{trimmed}' is not mainnet"))?;
        }
        BridgeDestination::SolanaAddress(address) => {
            validate_solana_address(address, "destination Solana address")?;
        }
        _ => {}
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn recovery_pins_the_replicated_icrc_index_and_pages_past_newer_entries() {
        use super::{AccountTransactions, AccountTransactionsAnswer, AccountTransactionsArgs, IndexedTransaction};
        use crate::{backend::ledger_history_backend::IndexLedgerHistory, pipeline_agent::MockPipelineAgent};
        use candid::{Encode, Principal};
        use icrc_ledger_types::{
            icrc3::transactions::{Mint, Transaction},
            icrc106::errors::Icrc106Error,
        };

        let index = Principal::from_slice(&[42]);
        let account = Account::from(Principal::anonymous());
        let mut agent = MockPipelineAgent::new();
        agent
            .expect_call_update::<Result<Principal, Icrc106Error>>()
            .once()
            .return_once(move |_, method, _| {
                assert_eq!(method, "icrc106_get_index_principal");
                Ok(Ok(index))
            });
        for (start, block) in [(None, 19u64), (Some(19u64), 9)] {
            agent
                .expect_call_update::<AccountTransactionsAnswer>()
                .once()
                .return_once(move |target, method, args| {
                    assert_eq!(*target, index);
                    assert_eq!(method, "get_account_transactions");
                    let request = AccountTransactionsArgs {
                        account,
                        start: start.map(Into::into),
                        max_results: 1u64.into(),
                    };
                    assert_eq!(args, Encode!(&request).unwrap());
                    Ok(Ok(AccountTransactions {
                        transactions: vec![IndexedTransaction {
                            id: block.into(),
                            transaction: Transaction::mint(
                                Mint {
                                    amount: 1u8.into(),
                                    to: account,
                                    memo: None,
                                    created_at_time: None,
                                },
                                110,
                            ),
                        }],
                    }))
                });
        }
        let history = IndexLedgerHistory::new(std::sync::Arc::new(agent));
        let pages = history
            .replicated_pages(Principal::from_slice(&[1]), account)
            .await
            .unwrap();
        assert_eq!(pages.page(None, 1).await.unwrap()[0].index, 19);
        assert_eq!(pages.page(Some(19), 1).await.unwrap()[0].index, 9);
    }

    #[test]
    fn generic_lookups_cover_every_bridged_asset_without_symbol_tests() {
        for (asset, target) in [
            ("ckUSDC", "USDC"),
            ("ckUSDT", "USDT"),
            ("ckETH", "ETH"),
            ("ckSOL", "SOL"),
        ] {
            let route = super::resolve_reverse_route_by_source(asset, "ICP").expect(asset);
            assert_eq!(route.target_asset, target);
            let back = super::resolve_forward_route_by_target(asset).expect(asset);
            assert_eq!(back.source_asset, target);
            assert_eq!(back.destination_kind, super::BridgeDestinationKind::IcpAccount);
        }
        assert!(super::resolve_reverse_route_by_source("USDC", "ETH").is_none());
        assert!(super::resolve_forward_route_by_target("USDC").is_none());
        // ckBTC trades on the exchange's ICP network, so its bridge is not exchange transport.
        assert!(super::resolve_reverse_route_by_source("ckBTC", "ICP").is_none());
        assert!(super::resolve_forward_route_by_target("ckBTC").is_none());
    }

    use super::super::{BridgeDestinationKind, BridgeRouteKind};
    use super::{
        BridgeDestination, BridgeRouteSpec, cketh_forward_routes, cketh_reverse_routes,
        resolve_cketh_forward_route_by_target, resolve_route, validate_destination_for_route,
    };
    use icrc_ledger_types::icrc1::account::Account;

    #[test]
    fn route_catalog_covers_expected_pairs() {
        let usdc = resolve_route("USDC", "ETH", "ckUSDC").expect("USDC route");
        assert_eq!(usdc.destination_kind, BridgeDestinationKind::IcpAccount);
        assert_eq!(usdc.route_kind, BridgeRouteKind::CkEthErc20Forward);
        assert_eq!(
            usdc.evm_token_address,
            Some("0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48")
        );
        assert_eq!(usdc.ckerc20_ledger_id, Some("xevnm-gaaaa-aaaar-qafnq-cai"));
        assert_eq!(usdc.min_sweep_amount, 0.0);

        let ckusdc = resolve_route("ckUSDC", "ICP", "USDC").expect("ckUSDC reverse route");
        assert_eq!(ckusdc.destination_kind, BridgeDestinationKind::EvmAddress);
        assert_eq!(ckusdc.route_kind, BridgeRouteKind::CkEthErc20Reverse);
        assert_eq!(ckusdc.ckerc20_ledger_id, Some("xevnm-gaaaa-aaaar-qafnq-cai"));

        for (source, chain, target, kind) in [
            ("USDT", "ETH", "ckUSDT", BridgeRouteKind::CkEthErc20Forward),
            ("ckUSDT", "ICP", "USDT", BridgeRouteKind::CkEthErc20Reverse),
        ] {
            let usdt = resolve_route(source, chain, target).expect(source);
            assert_eq!(usdt.route_kind, kind);
            assert_eq!(
                usdt.evm_token_address,
                Some("0xdAC17F958D2ee523a2206206994597C13D831ec7")
            );
            assert_eq!(usdt.ckerc20_ledger_id, Some("cngnf-vqaaa-aaaar-qag4q-cai"));
        }

        let eth = resolve_route("ETH", "ETH", "ckETH").expect("ETH route");
        assert_eq!(eth.destination_kind, BridgeDestinationKind::IcpAccount);
        assert_eq!(eth.route_kind, BridgeRouteKind::EthToCkEth);
        assert_eq!(eth.evm_token_address, None);
        assert_eq!(eth.ckerc20_ledger_id, Some("ss2fx-dyaaa-aaaar-qacoq-cai"));

        let cketh = resolve_route("ckETH", "ICP", "ETH").expect("ckETH route");
        assert_eq!(cketh.destination_kind, BridgeDestinationKind::EvmAddress);
        assert_eq!(cketh.route_kind, BridgeRouteKind::CkEthToEth);
        assert_eq!(cketh.ckerc20_ledger_id, Some("ss2fx-dyaaa-aaaar-qacoq-cai"));

        let btc = resolve_route("BTC", "BTC", "ckBTC").expect("BTC route");
        assert_eq!(btc.route_kind, BridgeRouteKind::BtcToCkBtc);
        assert_eq!(btc.evm_token_address, None);
        assert_eq!(btc.ckerc20_ledger_id, None);

        let ckbtc = resolve_route("ckBTC", "ICP", "BTC").expect("ckBTC route");
        assert_eq!(ckbtc.route_kind, BridgeRouteKind::CkBtcToBtc);
        assert_eq!(ckbtc.destination_kind, BridgeDestinationKind::BtcAddress);
        assert_eq!(ckbtc.ckerc20_ledger_id, None);

        let sol = resolve_route("SOL", "SOL", "ckSOL").expect("SOL route");
        assert_eq!(sol.route_kind, BridgeRouteKind::SolanaToIcp);
        assert_eq!(sol.destination_kind, BridgeDestinationKind::IcpAccount);
        assert_eq!(sol.evm_token_address, None);
        assert_eq!(sol.ckerc20_ledger_id, None);

        let cksol = resolve_route("ckSOL", "ICP", "SOL").expect("ckSOL route");
        assert_eq!(cksol.route_kind, BridgeRouteKind::IcpToSolana);
        assert_eq!(cksol.destination_kind, BridgeDestinationKind::SolanaAddress);
        assert_eq!(cksol.evm_token_address, None);
        assert_eq!(cksol.ckerc20_ledger_id, None);
    }

    #[test]
    fn route_resolution_is_case_insensitive() {
        assert!(resolve_route("usdc", "eth", "ckusdc").is_some());
        assert!(resolve_route("ckusdc", "icp", "usdc").is_some());
        assert!(resolve_route("eth", "eth", "cketh").is_some());
        assert!(resolve_route("cketh", "icp", "eth").is_some());
        assert!(resolve_route("CKBTC", "icp", "btc").is_some());
        assert!(resolve_route("sol", "sol", "cksol").is_some());
        assert!(resolve_route("cksol", "icp", "sol").is_some());
        assert!(resolve_route("usdt", "eth", "ckusdt").is_some());
        assert!(resolve_route("ckusdt", "icp", "usdt").is_some());
    }

    #[test]
    fn resolve_cketh_forward_route_by_target_is_case_insensitive() {
        let route = resolve_cketh_forward_route_by_target("ckusdc").expect("expected ckUSDC forward route");
        assert_eq!(route.source_asset, "USDC");
        assert_eq!(route.source_chain, "ETH");
        assert_eq!(route.target_asset, "ckUSDC");
        assert_eq!(route.route_kind, BridgeRouteKind::CkEthErc20Forward);
    }

    #[test]
    fn cketh_forward_routes_contains_usdc_entry() {
        let routes = cketh_forward_routes();
        assert_eq!(routes.len(), 3);
        assert!(routes.iter().any(|route| {
            route.source_asset == "USDT" && route.source_chain == "ETH" && route.target_asset == "ckUSDT"
        }));
        assert!(routes.iter().any(|route| {
            route.source_asset == "USDC"
                && route.source_chain == "ETH"
                && route.target_asset == "ckUSDC"
                && route.min_sweep_amount == 0.0
        }));
        assert!(routes.iter().any(|route| {
            route.source_asset == "ETH"
                && route.source_chain == "ETH"
                && route.target_asset == "ckETH"
                && route.min_sweep_amount == 0.0
        }));
    }

    #[test]
    fn cketh_reverse_routes_contains_ckusdc_entry() {
        let routes = cketh_reverse_routes();
        assert_eq!(routes.len(), 3);
        assert!(routes.iter().any(|route| {
            route.source_asset == "ckUSDT" && route.source_chain == "ICP" && route.target_asset == "USDT"
        }));
        assert!(routes.iter().any(|route| {
            route.source_asset == "ckUSDC"
                && route.source_chain == "ICP"
                && route.target_asset == "USDC"
                && route.min_sweep_amount == 0.0
        }));
        assert!(routes.iter().any(|route| {
            route.source_asset == "ckETH"
                && route.source_chain == "ICP"
                && route.target_asset == "ETH"
                && route.min_sweep_amount == 0.0
        }));
    }

    #[test]
    fn btc_destination_validation_checks_format_and_network() {
        let route = resolve_route("ckBTC", "ICP", "BTC").expect("route");
        validate_destination_for_route(
            route,
            &BridgeDestination::BtcAddress("1BoatSLRHtKNngkdXEeobR76b53LETtpyT".into()),
        )
        .expect("valid mainnet address must pass");

        let testnet = BridgeDestination::BtcAddress("mipcBbFg9gMiCh81Kj8tqqdgoZub1ZJRfn".into());
        let err = validate_destination_for_route(route, &testnet).expect_err("testnet must fail");
        assert!(err.contains("not mainnet"));

        let invalid = BridgeDestination::BtcAddress("not-an-address".into());
        let err = validate_destination_for_route(route, &invalid).expect_err("invalid must fail");
        assert!(err.contains("invalid BTC destination address"));
    }

    #[test]
    fn destination_kind_mismatch_fails_validation() {
        let route = resolve_route("USDC", "ETH", "ckUSDC").expect("route");
        let err = validate_destination_for_route(
            route,
            &BridgeDestination::EvmAddress("0x1111111111111111111111111111111111111111".parse().expect("address")),
        )
        .expect_err("kind mismatch must fail");
        assert!(err.contains("invalid destination type"));

        validate_destination_for_route(
            route,
            &BridgeDestination::IcpAccount(Account {
                owner: candid::Principal::management_canister(),
                subaccount: None,
            }),
        )
        .expect("matching kind must pass");
    }

    #[test]
    fn solana_destination_validation_checks_base58_shape() {
        let route = BridgeRouteSpec {
            source_asset: "ckSOL",
            source_chain: "ICP",
            target_asset: "SOL",
            destination_kind: BridgeDestinationKind::SolanaAddress,
            route_kind: BridgeRouteKind::IcpToSolana,
            exchange_transport: true,
            evm_token_address: None,
            ckerc20_ledger_id: None,
            min_sweep_amount: 0.0,
        };

        validate_destination_for_route(
            &route,
            &BridgeDestination::SolanaAddress("So11111111111111111111111111111111111111112".to_string()),
        )
        .expect("valid Solana pubkey must pass");

        let malformed = BridgeDestination::SolanaAddress("not-a-base58-@@".to_string());
        let err = validate_destination_for_route(&route, &malformed).expect_err("malformed address must fail");
        assert!(err.contains("invalid destination Solana address"));

        let short = BridgeDestination::SolanaAddress(bs58::encode([1u8, 2u8, 3u8]).into_string());
        let err = validate_destination_for_route(&route, &short).expect_err("short pubkey must fail");
        assert!(err.contains("expected 32-byte pubkey"));
    }
}
