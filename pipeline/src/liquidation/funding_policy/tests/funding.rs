use super::*;

#[test]
fn wallet_fallback_respects_fees_preferences_and_the_remaining_budget() {
    let candidate = candidate();
    let mut both = budget("supply,wallet", 52, 200);
    let preferred = both.select(&candidate).unwrap();
    let wallet = both.wallet_fallback(&candidate).unwrap();
    assert_eq!(wallet.funding, SelectedFunding::Wallet);
    assert_eq!(wallet.repayment.value, 50u8);
    assert!(wallet.partial);
    both.reserve(&candidate, &wallet).unwrap();
    assert!(both.wallet_fallback(&candidate).is_err());
    assert!(both.reserve(&candidate, &wallet).is_err());
    assert_eq!(both.select(&candidate).unwrap(), preferred);
    assert!(budget("supply", 200, 200).wallet_fallback(&candidate).is_err());
}

#[test]
fn each_source_is_considered_for_the_full_target_before_any_partial_offer() {
    let request = candidate();
    let wallet_first = budget("wallet,supply", 52, 200);
    let selection = wallet_first.select(&request).unwrap();
    assert_eq!(selection.funding, SelectedFunding::Supply { profile: profile() });
    assert_eq!(selection.repayment.value, request.target);
    assert_eq!(selection.funding_fee, Nat::from(4u8));
    assert!(!selection.partial);

    let supply_first = budget("supply,wallet", 202, 50);
    assert_eq!(supply_first.select(&request).unwrap().funding, SelectedFunding::Wallet);
}

#[test]
fn two_full_sources_follow_preference_and_single_source_modes_never_fall_back() {
    for (preference, expected) in [
        ("wallet,supply", SelectedFunding::Wallet),
        ("supply,wallet", SelectedFunding::Supply { profile: profile() }),
    ] {
        assert_eq!(
            budget(preference, 202, 200).select(&candidate()).unwrap().funding,
            expected
        );
    }
    assert_eq!(
        budget("wallet", 0, 200).select(&candidate()),
        Err(FundingSelectionError::Insufficient { supply: None })
    );
    assert!(matches!(
        budget("supply", 200, 0).select(&candidate()),
        Err(FundingSelectionError::Insufficient { .. })
    ));
}

#[test]
fn partial_offers_use_the_largest_single_source() {
    let wallet = budget("wallet,supply", 42, 70).select(&candidate()).unwrap();
    assert_eq!(wallet.funding, SelectedFunding::Supply { profile: profile() });
    assert_eq!(wallet.repayment.value, Nat::from(70u8));
    assert!(wallet.partial);
    let supply = budget("supply,wallet", 42, 70).select(&candidate()).unwrap();
    assert_eq!(supply.funding, SelectedFunding::Supply { profile: profile() });
    assert_eq!(supply.repayment.value, Nat::from(70u8));
    assert!(supply.partial);
}

#[test]
fn wallet_fees_are_reserved_only_on_wallet_funding() {
    let mut wallet = budget("wallet", 202, 0);
    let selection = wallet.select(&candidate()).unwrap();
    wallet.reserve(&candidate(), &selection).unwrap();
    assert_eq!(selection.funding_fee, Nat::from(2u8));
    assert_eq!(wallet.select(&candidate()).unwrap().repayment.value, Nat::from(98u8));

    let mut supplied = budget("supply", 0, 200);
    let selection = supplied.select(&candidate()).unwrap();
    assert_eq!(selection.funding_fee, Nat::from(4u8));
    supplied.reserve(&candidate(), &selection).unwrap();
    assert_eq!(supplied.select(&candidate()).unwrap().repayment.value, Nat::from(100u8));
}

#[test]
fn wallet_budget_is_shared_by_ledger_even_when_candidates_use_different_pools() {
    let mut wallet = budget("wallet", 102, 0);
    let first = wallet.select(&candidate()).unwrap();
    wallet.reserve(&candidate(), &first).unwrap();
    let mut other = candidate();
    other.debt_pool = principal(40);
    assert!(wallet.select(&other).is_err());
}

#[test]
fn supply_reservations_round_each_debit_up_to_whole_shares() {
    let mut snapshot = supply(15);
    let balance = snapshot.pools.get_mut(&pool()).unwrap().as_mut().unwrap();
    balance.shares = Nat::from(10u8);
    balance.lending_index = Some(Nat::from(RAY * 3 / 2));
    let mut budget = FundingBudget::new(config("supply"), HashMap::new(), snapshot);
    let mut request = candidate();
    request.target = Nat::from(4u8);
    for _ in 0..3 {
        let selection = budget.select(&request).unwrap();
        assert_eq!(selection.repayment.value, Nat::from(4u8));
        budget.reserve(&request, &selection).unwrap();
    }
    let final_selection = budget.select(&request).unwrap();
    assert_eq!(final_selection.repayment.value, Nat::from(1u8));
    budget.reserve(&request, &final_selection).unwrap();
    assert!(budget.select(&request).is_err());
}

#[test]
fn stale_selections_and_invalid_targets_cannot_change_the_budget() {
    let mut budget = budget("wallet", 150, 0);
    let selection = budget.select(&candidate()).unwrap();
    budget.reserve(&candidate(), &selection).unwrap();
    assert_eq!(
        budget.reserve(&candidate(), &selection),
        Err(FundingSelectionError::BudgetChanged)
    );
    assert_eq!(budget.select(&candidate()).unwrap().repayment.value, Nat::from(46u8));
    let mut invalid = candidate();
    invalid.target = Nat::from(0u8);
    assert_eq!(budget.select(&invalid), Err(FundingSelectionError::InvalidTarget));
    invalid.target = Nat::from(1u8);
    assert_eq!(budget.select(&invalid).unwrap().repayment.value, Nat::from(1u8));
}

#[test]
fn supply_profile_and_pool_failures_keep_wallet_funding_available() {
    for block in [
        SupplyBlock::ProfileMissing,
        SupplyBlock::IndebtedProfile,
        SupplyBlock::Unavailable("read failed".into()),
    ] {
        let snapshot = SupplyEligibility::blocked(block.clone());
        let budget = FundingBudget::new(
            config("supply,wallet"),
            HashMap::from([(ledger(), Nat::from(102u32))]),
            snapshot,
        );
        assert_eq!(budget.select(&candidate()).unwrap().funding, SelectedFunding::Wallet);
        let budget = FundingBudget::new(
            config("supply"),
            HashMap::new(),
            SupplyEligibility::blocked(block.clone()),
        );
        assert_eq!(
            budget.select(&candidate()),
            Err(FundingSelectionError::Insufficient { supply: Some(block) })
        );
    }
    let mut self_request = candidate();
    self_request.borrower = profile();
    assert_eq!(
        budget("supply", 0, 200).select(&self_request),
        Err(FundingSelectionError::Insufficient {
            supply: Some(SupplyBlock::SelfLiquidation)
        })
    );
}

#[test]
fn wrong_ledger_or_reserved_pool_cannot_supply_a_repayment() {
    let mut wrong = candidate();
    wrong.debt_asset = ChainToken::Icp {
        ledger: principal(99),
        symbol: "OTHER".into(),
        decimals: 6,
        fee: Nat::from(1u8),
    };
    assert_eq!(
        budget("supply", 0, 200).select(&wrong),
        Err(FundingSelectionError::Insufficient {
            supply: Some(SupplyBlock::LedgerMismatch)
        })
    );
    let mut reserved = supply(200);
    let blocked = SupplyBlock::Unavailable("pool supply is reserved by another operation".into());
    reserved.pools.insert(pool(), Err(blocked.clone()));
    let budget = FundingBudget::new(config("supply"), HashMap::new(), reserved);
    assert_eq!(
        budget.select(&candidate()),
        Err(FundingSelectionError::Insufficient { supply: Some(blocked) })
    );
}

#[test]
fn a_shared_position_without_an_index_cannot_fund_or_reserve_a_repayment() {
    let mut supplied = supply(200);
    supplied.pools.get_mut(&pool()).unwrap().as_mut().unwrap().lending_index = None;
    let selection = budget("supply", 0, 200).select(&candidate()).unwrap();
    let mut budget = FundingBudget::new(config("supply"), HashMap::new(), supplied);
    let expected = FundingSelectionError::Insufficient {
        supply: Some(SupplyBlock::MissingLendingIndex),
    };
    assert_eq!(budget.select(&candidate()), Err(expected.clone()));
    assert_eq!(budget.reserve(&candidate(), &selection), Err(expected));
}
