use super::*;

#[test]
fn all_four_funding_and_payout_combinations_keep_the_explicit_receiver() {
    for (preference, expected) in [
        ("wallet", SelectedFunding::Wallet),
        ("supply", SelectedFunding::Supply { profile: profile() }),
    ] {
        let funding = budget(preference, 102, 100).select(&candidate()).unwrap();
        assert_eq!(funding.funding, expected);
        for (liquidity, receiver) in [(0, Some(profile())), (200, None)] {
            let payout = collateral(liquidity)
                .select(
                    pool(),
                    &Nat::from(100u32),
                    true,
                    500,
                    funding.funding.payout_profile(Some(profile())),
                )
                .unwrap();
            assert_eq!(payout.share_receiver(), receiver);
            let saved = serde_json::to_string(&(funding.clone(), payout)).unwrap();
            let restored: (FundingSelection, PayoutSelection) = serde_json::from_str(&saved).unwrap();
            assert_eq!(restored, (funding.clone(), payout));
        }
    }
}

#[test]
fn supply_share_payout_uses_funding_profile_even_if_wallet_profile_differs() {
    let funding = budget("supply", 0, 100).select(&candidate()).unwrap();
    let payout = collateral(0)
        .select(
            pool(),
            &Nat::from(100u32),
            true,
            500,
            funding.funding.payout_profile(Some(principal(77))),
        )
        .unwrap();
    assert_eq!(payout.share_receiver(), Some(profile()));
    let wallet = budget("wallet", 102, 0).select(&candidate()).unwrap();
    assert_eq!(
        collateral(0).select(
            pool(),
            &Nat::from(100u32),
            true,
            500,
            wallet.funding.payout_profile(None)
        ),
        Err(PayoutSelectionError::MissingProfile),
    );
}
