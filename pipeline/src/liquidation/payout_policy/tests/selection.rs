use super::*;

#[test]
fn the_margin_decides_at_the_boundary() {
    for (available, shares) in [(0, true), (104, true), (105, false), (1_000, false)] {
        assert_eq!(
            pool_cannot_pay(&nat(available), &nat(100), 500),
            shares,
            "liquidity={available}"
        );
    }
}

#[test]
fn the_existing_switch_keeps_tokens_when_disabled_and_selects_shares_for_low_liquidity() {
    for (name, available, shares_enabled, receiver, expected) in [
        (
            "tokens require liquidity",
            0,
            false,
            Some(profile()),
            Err(PayoutSelectionError::InsufficientLiquidity),
        ),
        (
            "empty pool pays shares",
            0,
            true,
            Some(profile()),
            Ok(PayoutSelection::Shares { profile: profile() }),
        ),
        (
            "margin boundary pays tokens",
            105,
            true,
            Some(profile()),
            Ok(PayoutSelection::Tokens),
        ),
        (
            "below margin pays shares",
            104,
            true,
            Some(profile()),
            Ok(PayoutSelection::Shares { profile: profile() }),
        ),
        (
            "token payout needs no profile",
            100,
            false,
            None,
            Ok(PayoutSelection::Tokens),
        ),
    ] {
        assert_eq!(
            collateral(available).select(pool(), &nat(100), shares_enabled, 500, receiver),
            expected,
            "{name}"
        );
    }
}

#[test]
fn unavailable_liquidity_or_profile_defers_instead_of_guessing_a_payout() {
    let gross = Nat::from(100u32);
    let unknown = CollateralBudget::new(HashMap::from([(
        pool(),
        PoolLiquidity::ReadFailed {
            reason: "read timed out".into(),
        },
    )]));
    assert_eq!(
        unknown.select(pool(), &gross, true, 500, Some(profile())),
        Err(PayoutSelectionError::Unavailable {
            pool: pool(),
            reason: LiquidityBudgetError::ReadFailed("read timed out".into()),
        })
    );
    assert_eq!(
        collateral(0).select(pool(), &gross, true, 500, None),
        Err(PayoutSelectionError::MissingProfile)
    );
    assert_eq!(
        collateral(200).select(pool(), &gross, true, 10001, Some(profile())),
        Err(PayoutSelectionError::InvalidMargin)
    );
    assert_eq!(
        unknown.select(pool(), &Nat::from(0u8), false, 500, None),
        Ok(PayoutSelection::Tokens)
    );
}
