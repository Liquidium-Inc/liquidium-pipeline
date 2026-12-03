use std::{collections::HashMap, sync::Arc};

use candid::{Int, Nat, Principal};
use liquidium_pipeline_core::tokens::{chain_token::ChainToken, chain_token_amount::ChainTokenAmount};

use crate::swappers::model::SwapRequest;

use super::{
    client::MockIcpswapReadClient,
    types::{
        IcpswapClientError, IcpswapError, IcpswapPoolData, IcpswapPoolMetadata, IcpswapQuoteError, IcpswapToken,
        IcpswapTokenMetadata,
    },
    venue::IcpswapVenue,
};
use crate::utils::{CKUSDC_LEDGER_PRINCIPAL, ICP_LEDGER_PRINCIPAL};

fn principal(id: u8) -> Principal {
    if id == 2 {
        return Principal::from_text(CKUSDC_LEDGER_PRINCIPAL).expect("ckUSDC ledger principal");
    }
    Principal::from_slice(&[id])
}

fn native_icp_ledger() -> Principal {
    Principal::from_text(ICP_LEDGER_PRINCIPAL).expect("native ICP ledger principal")
}

fn chain_token(ledger: Principal, symbol: &str, fee: u64) -> ChainToken {
    ChainToken::Icp {
        ledger,
        symbol: symbol.to_string(),
        decimals: 8,
        fee: Nat::from(fee),
    }
}

fn metadata(token: ChainToken) -> IcpswapTokenMetadata {
    IcpswapTokenMetadata {
        token,
        standard: "ICRC2".to_string(),
    }
}

fn request(input: &ChainToken, output: &ChainToken) -> SwapRequest {
    SwapRequest {
        pay_asset: input.asset_id(),
        pay_amount: ChainTokenAmount::from_raw(input.clone(), Nat::from(100_000u64)),
        receive_asset: output.asset_id(),
        receive_address: None,
        max_slippage_bps: Some(100),
        venue_hint: Some("icpswap".to_string()),
    }
}

/// A request that pays `amount` base units.
fn request_paying(input: &ChainToken, output: &ChainToken, amount: u64) -> SwapRequest {
    let mut request = request(input, output);
    request.pay_amount = ChainTokenAmount::from_raw(input.clone(), Nat::from(amount));
    request
}

/// A venue over the 500 and 3,000 fee tiers, with 10 as the ledger fee of both tokens.
fn venue_with_two_tiers(
    client: MockIcpswapReadClient,
    input: &ChainToken,
    output: &ChainToken,
) -> IcpswapVenue<MockIcpswapReadClient> {
    IcpswapVenue::new(
        Arc::new(client),
        vec![metadata(input.clone()), metadata(output.clone())],
        vec![Nat::from(500u64), Nat::from(3_000u64)],
        100,
    )
    .expect("venue")
}

fn pool_data(pool: Principal, token0: Principal, token1: Principal, fee: Nat) -> IcpswapPoolData {
    IcpswapPoolData {
        key: format!("{}_{}_{}", token0, token1, fee),
        token0: IcpswapToken {
            address: token0.to_text(),
            standard: "ICRC2".to_string(),
        },
        token1: IcpswapToken {
            address: token1.to_text(),
            standard: "ICRC2".to_string(),
        },
        fee,
        tick_spacing: Int::from(60),
        canister_id: pool,
    }
}

fn pool_metadata(token0: Principal, token1: Principal) -> IcpswapPoolMetadata {
    IcpswapPoolMetadata {
        token0: IcpswapToken {
            address: token0.to_text(),
            standard: "ICRC2".to_string(),
        },
        token1: IcpswapToken {
            address: token1.to_text(),
            standard: "ICRC2".to_string(),
        },
        // Q96 represents a raw token-unit spot price of exactly 1:1.
        sqrt_price_x96: Nat::from(1u128 << 96),
    }
}

/// A read client whose pools are all open.
fn open_pools_client() -> MockIcpswapReadClient {
    let mut client = MockIcpswapReadClient::new();
    client.expect_pool_open().returning(|_| Ok(true));
    client
}

/// A client for two pools that both quote 1,000: pool 5 on the 500 tier and pool 6 on the 3,000 tier.
/// `pool_open` decides what each pool says about its state.
fn two_quoting_pools(
    pool_open: impl Fn(Principal) -> Result<bool, IcpswapClientError> + Send + 'static,
) -> MockIcpswapReadClient {
    let input_ledger = native_icp_ledger();
    let output_ledger = principal(2);
    let mut client = MockIcpswapReadClient::new();
    client.expect_ledger_fee().returning(|_| Ok(Nat::from(10u64)));
    client.expect_get_pool().returning(move |_, _, fee| {
        let pool = if fee == &Nat::from(500u64) {
            principal(5)
        } else {
            principal(6)
        };
        Ok(pool_data(pool, input_ledger, output_ledger, fee.clone()))
    });
    client.expect_quote().returning(|_, _| Ok(Nat::from(1_000u64)));
    client
        .expect_pool_metadata()
        .returning(move |_| Ok(pool_metadata(input_ledger, output_ledger)));
    client.expect_pool_open().returning(pool_open);
    client
}

#[tokio::test]
async fn selects_highest_net_output_across_all_fee_tiers() {
    let input = chain_token(native_icp_ledger(), "ICP", 10);
    let output = chain_token(principal(2), "OUTPUT", 10);
    let pools = HashMap::from([
        (Nat::from(500u64), (principal(5), Nat::from(990u64))),
        (Nat::from(3_000u64), (principal(6), Nat::from(1_100u64))),
        (Nat::from(10_000u64), (principal(7), Nat::from(1_000u64))),
    ]);
    let pools_for_discovery = pools.clone();
    let outputs_by_pool: HashMap<Principal, Nat> = pools.values().cloned().collect();
    let input_ledger = native_icp_ledger();
    let output_ledger = principal(2);

    let mut client = open_pools_client();
    client.expect_ledger_fee().times(2).returning(move |ledger| {
        assert!(ledger == input_ledger || ledger == output_ledger);
        Ok(Nat::from(10u64))
    });
    client.expect_get_pool().times(3).returning(move |_, _, fee| {
        let (pool, _) = pools_for_discovery.get(fee).expect("configured fee");
        let (token0, token1) = if fee == &Nat::from(500u64) {
            (output_ledger, input_ledger)
        } else {
            (input_ledger, output_ledger)
        };
        Ok(pool_data(*pool, token0, token1, fee.clone()))
    });
    client.expect_quote().times(3).returning(move |pool, args| {
        if pool == principal(5) {
            assert!(!args.zero_for_one);
        } else {
            assert!(args.zero_for_one);
        }
        assert_eq!(args.amount_in, "99970");
        assert_eq!(args.amount_out_minimum, "0");
        Ok(outputs_by_pool.get(&pool).expect("known pool").clone())
    });
    client.expect_pool_metadata().times(3).returning(move |pool| {
        if pool == principal(5) {
            Ok(pool_metadata(output_ledger, input_ledger))
        } else {
            Ok(pool_metadata(input_ledger, output_ledger))
        }
    });

    let venue = IcpswapVenue::new(
        Arc::new(client),
        vec![metadata(input.clone()), metadata(output.clone())],
        vec![Nat::from(10_000u64), Nat::from(500u64), Nat::from(3_000u64)],
        200,
    )
    .expect("venue");
    let result = venue.preview_route(&request(&input, &output)).await.expect("quote");

    assert_eq!(result.route.pool, principal(6));
    assert_eq!(result.route.fee_tier, Nat::from(3_000u64));
    assert_eq!(result.route.amount_in.value, Nat::from(99_970u64));
    assert_eq!(result.route.gross_quoted_out.value, Nat::from(1_100u64));
    assert_eq!(result.route.input_ledger_fee.value, Nat::from(10u64));
    assert_eq!(result.route.output_ledger_fee.value, Nat::from(10u64));
    assert_eq!(result.route.net_expected_output().value, Nat::from(1_080u64));
    assert_eq!(result.route.amount_out_minimum.value, Nat::from(1_089u64));
    assert_eq!(result.quote.pay_amount, Nat::from(100_000u64));
    assert_eq!(result.quote.receive_amount, Nat::from(1_080u64));
    assert_eq!(result.quote.legs[0].pay_amount, Nat::from(99_970u64));
    assert_eq!(result.quote.legs[0].route_id, principal(6).to_text());
    assert_eq!(result.quote.legs[0].gas_fee, Nat::from(20u64));
    let expected_impact = (99_970.0 - 1_100.0) / 99_970.0 * 10_000.0;
    assert!((result.quote.estimated_price_impact_bps - expected_impact).abs() < 0.000_001);
}

#[tokio::test]
async fn keeps_usable_quote_when_another_fee_tier_fails() {
    let input = chain_token(native_icp_ledger(), "ICP", 10);
    let output = chain_token(principal(2), "OUTPUT", 10);
    let input_ledger = native_icp_ledger();
    let output_ledger = principal(2);

    let mut client = open_pools_client();
    client.expect_ledger_fee().times(2).returning(|_| Ok(Nat::from(10u64)));
    client.expect_get_pool().times(2).returning(move |_, _, fee| {
        if fee == &Nat::from(500u64) {
            Err(IcpswapClientError::Protocol {
                method: "getPool",
                error: IcpswapError::CommonError,
            })
        } else {
            Ok(pool_data(principal(6), input_ledger, output_ledger, fee.clone()))
        }
    });
    client
        .expect_quote()
        .times(1)
        .return_once(|_, _| Ok(Nat::from(1_000u64)));
    client
        .expect_pool_metadata()
        .times(1)
        .return_once(move |_| Ok(pool_metadata(input_ledger, output_ledger)));

    let venue = IcpswapVenue::new(
        Arc::new(client),
        vec![metadata(input.clone()), metadata(output.clone())],
        vec![Nat::from(500u64), Nat::from(3_000u64)],
        100,
    )
    .expect("venue");
    let result = venue.preview_route(&request(&input, &output)).await.expect("quote");

    assert_eq!(result.route.pool, principal(6));
    assert_eq!(result.route.net_expected_output().value, Nat::from(980u64));
}

#[tokio::test]
async fn quotes_canonical_ckusdc_to_native_icp_direction() {
    let input = chain_token(principal(2), "ckUSDC", 10);
    let output = chain_token(native_icp_ledger(), "ICP", 10);
    let input_ledger = principal(2);
    let output_ledger = native_icp_ledger();

    let mut client = open_pools_client();
    client.expect_ledger_fee().times(2).returning(|_| Ok(Nat::from(10u64)));
    client
        .expect_get_pool()
        .times(1)
        .return_once(move |_, _, fee| Ok(pool_data(principal(6), output_ledger, input_ledger, fee.clone())));
    client.expect_quote().times(1).return_once(|_, args| {
        assert!(!args.zero_for_one);
        Ok(Nat::from(1_000u64))
    });
    client
        .expect_pool_metadata()
        .times(1)
        .return_once(move |_| Ok(pool_metadata(output_ledger, input_ledger)));

    let venue = IcpswapVenue::new(
        Arc::new(client),
        vec![metadata(input.clone()), metadata(output.clone())],
        vec![Nat::from(3_000u64)],
        100,
    )
    .expect("venue");
    let result = venue
        .preview_route(&request(&input, &output))
        .await
        .expect("reverse quote");

    assert_eq!(result.route.token_in, input_ledger);
    assert_eq!(result.route.token_out, output_ledger);
    assert_eq!(result.quote.receive_asset, output.asset_id());
}

#[tokio::test]
async fn reports_every_failure_when_no_pool_is_usable() {
    let input = chain_token(native_icp_ledger(), "ICP", 10);
    let output = chain_token(principal(2), "OUTPUT", 10);

    let mut client = open_pools_client();
    client.expect_ledger_fee().times(2).returning(|_| Ok(Nat::from(10u64)));
    client.expect_get_pool().times(2).returning(|_, _, _| {
        Err(IcpswapClientError::Protocol {
            method: "getPool",
            error: IcpswapError::CommonError,
        })
    });
    client.expect_quote().times(0);
    client.expect_pool_metadata().times(0);

    let venue = IcpswapVenue::new(
        Arc::new(client),
        vec![metadata(input.clone()), metadata(output.clone())],
        vec![Nat::from(500u64), Nat::from(3_000u64)],
        100,
    )
    .expect("venue");
    let error = venue.preview_route(&request(&input, &output)).await.unwrap_err();

    assert!(matches!(error, IcpswapQuoteError::NoUsablePools { failures } if failures.len() == 2));
}

/// Liquidation 955: the other tier has no pool, and at the pool's price the amount is worth less than the fees.
#[tokio::test]
async fn a_pool_quote_below_the_output_fees_is_too_small() {
    let input = chain_token(native_icp_ledger(), "ICP", 10);
    let output = chain_token(principal(2), "OUTPUT", 10);
    let (input_ledger, output_ledger) = (native_icp_ledger(), principal(2));

    let mut client = open_pools_client();
    client.expect_ledger_fee().times(2).returning(|_| Ok(Nat::from(10u64)));
    client.expect_get_pool().times(2).returning(move |_, _, fee| {
        if fee == &Nat::from(500u64) {
            return Err(IcpswapClientError::Protocol {
                method: "getPool",
                error: IcpswapError::CommonError,
            });
        }
        Ok(pool_data(principal(6), input_ledger, output_ledger, fee.clone()))
    });
    // 45 less three input fees leaves 15, worth 15 at the 1:1 price: under the two output fees of 10.
    client.expect_quote().times(1).returning(|_, _| Ok(Nat::from(15u64)));
    client
        .expect_pool_metadata()
        .times(1)
        .returning(move |_| Ok(pool_metadata(input_ledger, output_ledger)));

    let error = venue_with_two_tiers(client, &input, &output)
        .preview_route(&request_paying(&input, &output, 45))
        .await
        .unwrap_err();

    assert!(error.is_below_fees(), "{error}");
    assert!(matches!(error, IcpswapQuoteError::OutputBelowFees { ref failures } if failures.len() == 2));
}

/// A pool that exists and fails says nothing about the amount, so the quote is not called too small.
#[tokio::test]
async fn a_quote_below_the_fees_is_not_too_small_while_another_pool_fails() {
    let input = chain_token(native_icp_ledger(), "ICP", 10);
    let output = chain_token(principal(2), "OUTPUT", 10);
    let (input_ledger, output_ledger) = (native_icp_ledger(), principal(2));

    let mut client = open_pools_client();
    client.expect_ledger_fee().times(2).returning(|_| Ok(Nat::from(10u64)));
    client.expect_get_pool().times(2).returning(move |_, _, fee| {
        let pool = if fee == &Nat::from(500u64) {
            principal(5)
        } else {
            principal(6)
        };
        Ok(pool_data(pool, input_ledger, output_ledger, fee.clone()))
    });
    client.expect_quote().times(2).returning(|_, _| Ok(Nat::from(15u64)));
    client.expect_pool_metadata().times(2).returning(move |pool| {
        if pool == principal(5) {
            return Err(IcpswapClientError::Protocol {
                method: "metadata",
                error: IcpswapError::CommonError,
            });
        }
        Ok(pool_metadata(input_ledger, output_ledger))
    });

    let error = venue_with_two_tiers(client, &input, &output)
        .preview_route(&request_paying(&input, &output, 45))
        .await
        .unwrap_err();

    assert!(!error.is_below_fees(), "{error}");
    assert!(matches!(error, IcpswapQuoteError::NoUsablePools { .. }));
}

/// A lookup that got no answer may hide the deep pool, so it is no proof that the tier has none.
#[tokio::test]
async fn a_pool_lookup_without_an_answer_is_not_a_missing_pool() {
    let input = chain_token(native_icp_ledger(), "ICP", 10);
    let output = chain_token(principal(2), "OUTPUT", 10);
    let (input_ledger, output_ledger) = (native_icp_ledger(), principal(2));

    let mut client = open_pools_client();
    client.expect_ledger_fee().times(2).returning(|_| Ok(Nat::from(10u64)));
    client.expect_get_pool().times(2).returning(move |_, _, fee| {
        if fee == &Nat::from(3_000u64) {
            return Err(IcpswapClientError::Transport {
                canister: principal(9),
                method: "getPool",
                message: "timeout".to_string(),
            });
        }
        Ok(pool_data(principal(5), input_ledger, output_ledger, fee.clone()))
    });
    client.expect_quote().times(1).returning(|_, _| Ok(Nat::from(15u64)));
    client
        .expect_pool_metadata()
        .times(1)
        .returning(move |_| Ok(pool_metadata(input_ledger, output_ledger)));

    let error = venue_with_two_tiers(client, &input, &output)
        .preview_route(&request_paying(&input, &output, 45))
        .await
        .unwrap_err();

    assert!(!error.is_below_fees(), "{error}");
    assert!(matches!(error, IcpswapQuoteError::NoUsablePools { .. }));
}

/// Checks that an internal error of the factory does not count as a missing pool.
#[tokio::test]
async fn a_factory_internal_error_is_not_a_missing_pool() {
    let input = chain_token(native_icp_ledger(), "ICP", 10);
    let output = chain_token(principal(2), "OUTPUT", 10);
    let (input_ledger, output_ledger) = (native_icp_ledger(), principal(2));

    let mut client = open_pools_client();
    client.expect_ledger_fee().times(2).returning(|_| Ok(Nat::from(10u64)));
    client.expect_get_pool().times(2).returning(move |_, _, fee| {
        if fee == &Nat::from(3_000u64) {
            return Err(IcpswapClientError::Protocol {
                method: "getPool",
                error: IcpswapError::InternalError("pool unavailable".to_string()),
            });
        }
        Ok(pool_data(principal(5), input_ledger, output_ledger, fee.clone()))
    });
    client.expect_quote().times(1).returning(|_, _| Ok(Nat::from(15u64)));
    client
        .expect_pool_metadata()
        .times(1)
        .returning(move |_| Ok(pool_metadata(input_ledger, output_ledger)));

    let error = venue_with_two_tiers(client, &input, &output)
        .preview_route(&request_paying(&input, &output, 45))
        .await
        .unwrap_err();

    assert!(!error.is_below_fees(), "{error}");
    assert!(matches!(error, IcpswapQuoteError::NoUsablePools { .. }));
}

/// A drained pool quotes almost nothing for any amount. Its price says the amount is worth more, so it is no minimum.
#[tokio::test]
async fn a_drained_pool_is_not_too_small() {
    let input = chain_token(native_icp_ledger(), "ICP", 10);
    let output = chain_token(principal(2), "OUTPUT", 10);
    let (input_ledger, output_ledger) = (native_icp_ledger(), principal(2));

    let mut client = open_pools_client();
    client.expect_ledger_fee().times(2).returning(|_| Ok(Nat::from(10u64)));
    client.expect_get_pool().times(2).returning(move |_, _, fee| {
        if fee == &Nat::from(500u64) {
            return Err(IcpswapClientError::Protocol {
                method: "getPool",
                error: IcpswapError::CommonError,
            });
        }
        Ok(pool_data(principal(6), input_ledger, output_ledger, fee.clone()))
    });
    // 100,000 at the 1:1 price is worth 99,970 after the input fees, but the pool pays 15.
    client.expect_quote().times(1).returning(|_, _| Ok(Nat::from(15u64)));
    client
        .expect_pool_metadata()
        .times(1)
        .returning(move |_| Ok(pool_metadata(input_ledger, output_ledger)));

    let error = venue_with_two_tiers(client, &input, &output)
        .preview_route(&request(&input, &output))
        .await
        .unwrap_err();

    assert!(!error.is_below_fees(), "{error}");
    assert!(matches!(error, IcpswapQuoteError::NoUsablePools { .. }));
}

#[tokio::test]
async fn rejects_spend_budget_that_cannot_cover_transfer_and_deposit_fees() {
    let input = chain_token(native_icp_ledger(), "ICP", 10);
    let output = chain_token(principal(2), "OUTPUT", 10);
    let mut request = request(&input, &output);
    request.pay_amount.value = Nat::from(20u64);

    let mut client = open_pools_client();
    client.expect_ledger_fee().times(2).returning(|_| Ok(Nat::from(10u64)));
    client.expect_get_pool().times(0);
    client.expect_quote().times(0);
    client.expect_pool_metadata().times(0);

    let venue = IcpswapVenue::new(
        Arc::new(client),
        vec![metadata(input), metadata(output)],
        vec![Nat::from(3_000u64)],
        100,
    )
    .expect("venue");

    let error = venue.preview_route(&request).await.unwrap_err();
    assert_eq!(
        error,
        IcpswapQuoteError::InputFeesExceedBudget {
            budget: Nat::from(20u64),
            fees: Nat::from(30u64),
        }
    );
}

#[tokio::test]
async fn equal_outputs_choose_lower_fee_tier_deterministically() {
    let input = chain_token(native_icp_ledger(), "ICP", 10);
    let output = chain_token(principal(2), "OUTPUT", 10);
    let input_ledger = native_icp_ledger();
    let output_ledger = principal(2);

    let mut client = open_pools_client();
    client.expect_ledger_fee().times(2).returning(|_| Ok(Nat::from(10u64)));
    client.expect_get_pool().times(2).returning(move |_, _, fee| {
        let pool = if fee == &Nat::from(500u64) {
            principal(5)
        } else {
            principal(6)
        };
        Ok(pool_data(pool, input_ledger, output_ledger, fee.clone()))
    });
    client.expect_quote().times(2).returning(|_, _| Ok(Nat::from(1_000u64)));
    client
        .expect_pool_metadata()
        .times(2)
        .returning(move |_| Ok(pool_metadata(input_ledger, output_ledger)));

    let venue = IcpswapVenue::new(
        Arc::new(client),
        vec![metadata(input.clone()), metadata(output.clone())],
        vec![Nat::from(3_000u64), Nat::from(500u64)],
        100,
    )
    .expect("venue");
    let result = venue.preview_route(&request(&input, &output)).await.expect("quote");

    assert_eq!(result.route.fee_tier, Nat::from(500u64));
    assert_eq!(result.route.pool, principal(5));
}

#[tokio::test]
async fn zero_spot_price_pool_fails_without_losing_other_fee_tiers() {
    let input = chain_token(native_icp_ledger(), "ICP", 10);
    let output = chain_token(principal(2), "OUTPUT", 10);
    let input_ledger = native_icp_ledger();
    let output_ledger = principal(2);

    let mut client = open_pools_client();
    client.expect_ledger_fee().times(2).returning(|_| Ok(Nat::from(10u64)));
    client.expect_get_pool().times(2).returning(move |_, _, fee| {
        let pool = if fee == &Nat::from(500u64) {
            principal(5)
        } else {
            principal(6)
        };
        Ok(pool_data(pool, input_ledger, output_ledger, fee.clone()))
    });
    client.expect_quote().times(2).returning(|_, _| Ok(Nat::from(1_000u64)));
    client.expect_pool_metadata().times(2).returning(move |pool| {
        if pool == principal(5) {
            Ok(IcpswapPoolMetadata {
                token0: IcpswapToken {
                    address: input_ledger.to_text(),
                    standard: "ICRC2".to_string(),
                },
                token1: IcpswapToken {
                    address: output_ledger.to_text(),
                    standard: "ICRC2".to_string(),
                },
                sqrt_price_x96: Nat::from(0u8),
            })
        } else {
            Ok(pool_metadata(input_ledger, output_ledger))
        }
    });

    let venue = IcpswapVenue::new(
        Arc::new(client),
        vec![metadata(input.clone()), metadata(output.clone())],
        vec![Nat::from(500u64), Nat::from(3_000u64)],
        100,
    )
    .expect("venue");
    let result = venue.preview_route(&request(&input, &output)).await.expect("quote");

    assert_eq!(result.route.pool, principal(6));
}

#[tokio::test]
async fn pool_metadata_failure_is_captured_without_failing_other_fee_tiers() {
    let input = chain_token(native_icp_ledger(), "ICP", 10);
    let output = chain_token(principal(2), "OUTPUT", 10);
    let input_ledger = native_icp_ledger();
    let output_ledger = principal(2);

    let mut client = open_pools_client();
    client.expect_ledger_fee().times(2).returning(|_| Ok(Nat::from(10u64)));
    client.expect_get_pool().times(2).returning(move |_, _, fee| {
        let pool = if fee == &Nat::from(500u64) {
            principal(5)
        } else {
            principal(6)
        };
        Ok(pool_data(pool, input_ledger, output_ledger, fee.clone()))
    });
    client.expect_quote().times(2).returning(|_, _| Ok(Nat::from(1_000u64)));
    client.expect_pool_metadata().times(2).returning(move |pool| {
        if pool == principal(5) {
            Err(IcpswapClientError::Protocol {
                method: "metadata",
                error: IcpswapError::CommonError,
            })
        } else {
            Ok(pool_metadata(input_ledger, output_ledger))
        }
    });

    let venue = IcpswapVenue::new(
        Arc::new(client),
        vec![metadata(input.clone()), metadata(output.clone())],
        vec![Nat::from(500u64), Nat::from(3_000u64)],
        100,
    )
    .expect("venue");
    let result = venue.preview_route(&request(&input, &output)).await.expect("quote");

    assert_eq!(result.route.pool, principal(6));
}

#[tokio::test]
async fn metadata_token_pair_mismatch_is_rejected_as_a_failure() {
    let input = chain_token(native_icp_ledger(), "ICP", 10);
    let output = chain_token(principal(2), "OUTPUT", 10);
    let input_ledger = native_icp_ledger();
    let output_ledger = principal(2);

    let mut client = open_pools_client();
    client.expect_ledger_fee().times(2).returning(|_| Ok(Nat::from(10u64)));
    client.expect_get_pool().times(2).returning(move |_, _, fee| {
        let pool = if fee == &Nat::from(500u64) {
            principal(5)
        } else {
            principal(6)
        };
        Ok(pool_data(pool, input_ledger, output_ledger, fee.clone()))
    });
    client.expect_quote().times(2).returning(|_, _| Ok(Nat::from(1_000u64)));
    client.expect_pool_metadata().times(2).returning(move |pool| {
        if pool == principal(5) {
            // Disagrees with the token pair `get_pool` already returned for this pool.
            Ok(pool_metadata(principal(3), principal(4)))
        } else {
            Ok(pool_metadata(input_ledger, output_ledger))
        }
    });

    let venue = IcpswapVenue::new(
        Arc::new(client),
        vec![metadata(input.clone()), metadata(output.clone())],
        vec![Nat::from(500u64), Nat::from(3_000u64)],
        100,
    )
    .expect("venue");
    let result = venue.preview_route(&request(&input, &output)).await.expect("quote");

    assert_eq!(result.route.pool, principal(6));
}

#[tokio::test]
async fn rejects_non_native_icp_before_calling_the_protocol() {
    let input = chain_token(principal(1), "ckICP", 10);
    let output = chain_token(principal(2), "OUTPUT", 10);
    let mut client = open_pools_client();
    client.expect_ledger_fee().times(0);
    client.expect_get_pool().times(0);
    client.expect_quote().times(0);
    client.expect_pool_metadata().times(0);

    let venue = IcpswapVenue::new(
        Arc::new(client),
        vec![metadata(input.clone()), metadata(output.clone())],
        vec![Nat::from(3_000u64)],
        100,
    )
    .expect("venue");

    let error = venue.preview_route(&request(&input, &output)).await.unwrap_err();
    assert!(matches!(error, IcpswapQuoteError::UnsupportedPair { .. }));
}

#[tokio::test]
async fn rejects_non_icp_chain_token_as_missing_before_calling_the_protocol() {
    let input = ChainToken::EvmNative {
        chain: "eth".to_string(),
        symbol: "ETH".to_string(),
        decimals: 18,
        fee: Nat::from(0u8),
    };
    let output = chain_token(principal(2), "OUTPUT", 10);
    let mut client = open_pools_client();
    client.expect_ledger_fee().times(0);
    client.expect_get_pool().times(0);
    client.expect_quote().times(0);
    client.expect_pool_metadata().times(0);

    let venue = IcpswapVenue::new(
        Arc::new(client),
        vec![metadata(input.clone()), metadata(output.clone())],
        vec![Nat::from(3_000u64)],
        100,
    )
    .expect("venue");

    let error = venue.preview_route(&request(&input, &output)).await.unwrap_err();
    assert!(matches!(error, IcpswapQuoteError::UnsupportedPair { .. }));
}

#[tokio::test]
async fn a_closed_pool_gives_no_candidate_while_an_open_pool_quotes() {
    let input = chain_token(native_icp_ledger(), "ICP", 10);
    let output = chain_token(principal(2), "OUTPUT", 10);
    let client = two_quoting_pools(|pool| Ok(pool != principal(5)));

    let result = venue_with_two_tiers(client, &input, &output)
        .preview_route(&request(&input, &output))
        .await
        .expect("the open pool quotes");

    assert_eq!(result.route.pool, principal(6));
}

#[tokio::test]
async fn closed_pools_give_pools_closed_and_are_not_too_small() {
    let input = chain_token(native_icp_ledger(), "ICP", 10);
    let output = chain_token(principal(2), "OUTPUT", 10);
    let client = two_quoting_pools(|_| Ok(false));

    let error = venue_with_two_tiers(client, &input, &output)
        .preview_route(&request(&input, &output))
        .await
        .expect_err("a closed pool must not get the tokens");

    assert!(!error.is_below_fees(), "a closed pool says nothing about the amount");
    let IcpswapQuoteError::PoolsClosed { ref pools } = error else {
        panic!("expected PoolsClosed, got {error:?}");
    };
    assert_eq!(pools, &[principal(5), principal(6)]);
    assert_eq!(
        error.to_string(),
        format!("ICPSwap pools {}, {} are closed", principal(5), principal(6))
    );
}

/// Liquidation 1363: the text names the closed pool, not the fee tiers that have no pool.
#[tokio::test]
async fn pools_closed_names_only_the_closed_pool() {
    let input = chain_token(native_icp_ledger(), "ICP", 10);
    let output = chain_token(principal(2), "OUTPUT", 10);
    let (input_ledger, output_ledger) = (native_icp_ledger(), principal(2));
    let mut client = MockIcpswapReadClient::new();
    client.expect_ledger_fee().returning(|_| Ok(Nat::from(10u64)));
    client.expect_get_pool().returning(move |_, _, fee| {
        if fee == &Nat::from(500u64) {
            return Err(IcpswapClientError::Protocol {
                method: "getPool",
                error: IcpswapError::CommonError,
            });
        }
        Ok(pool_data(principal(6), input_ledger, output_ledger, fee.clone()))
    });
    client.expect_quote().returning(|_, _| Ok(Nat::from(1_000u64)));
    client
        .expect_pool_metadata()
        .returning(move |_| Ok(pool_metadata(input_ledger, output_ledger)));
    client.expect_pool_open().returning(|_| Ok(false));

    let error = venue_with_two_tiers(client, &input, &output)
        .preview_route(&request(&input, &output))
        .await
        .expect_err("the only pool is closed");

    assert_eq!(
        error,
        IcpswapQuoteError::PoolsClosed {
            pools: vec![principal(6)]
        }
    );
    assert_eq!(error.to_string(), format!("ICPSwap pool {} is closed", principal(6)));
}

#[tokio::test]
async fn a_closed_pool_and_an_unknown_pool_state_are_not_pools_closed() {
    let input = chain_token(native_icp_ledger(), "ICP", 10);
    let output = chain_token(principal(2), "OUTPUT", 10);
    let client = two_quoting_pools(|pool| {
        if pool == principal(5) {
            Ok(false)
        } else {
            Err(IcpswapClientError::Transport {
                canister: pool,
                method: "getAvailabilityState",
                message: "timed out".to_string(),
            })
        }
    });

    let error = venue_with_two_tiers(client, &input, &output)
        .preview_route(&request(&input, &output))
        .await
        .expect_err("no pool says it is open");

    // An unknown state does not prove that the pool is closed.
    assert!(matches!(error, IcpswapQuoteError::NoUsablePools { .. }), "{error:?}");
}

#[tokio::test]
async fn an_unknown_pool_state_gives_no_candidate() {
    let input = chain_token(native_icp_ledger(), "ICP", 10);
    let output = chain_token(principal(2), "OUTPUT", 10);
    let client = two_quoting_pools(|pool| {
        if pool == principal(5) {
            Err(IcpswapClientError::Transport {
                canister: pool,
                method: "getAvailabilityState",
                message: "timed out".to_string(),
            })
        } else {
            Ok(true)
        }
    });

    let result = venue_with_two_tiers(client, &input, &output)
        .preview_route(&request(&input, &output))
        .await
        .expect("the pool that says it is open quotes");

    // Pool 5 wins a tie on its lower fee tier, so only its unknown state can leave pool 6.
    assert_eq!(result.route.pool, principal(6));
}
