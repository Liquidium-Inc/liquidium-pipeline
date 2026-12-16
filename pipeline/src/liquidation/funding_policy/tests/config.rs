use super::*;

#[test]
fn preference_defaults_to_wallet_then_supply_and_preserves_explicit_order() {
    let defaults = FundingConfig::parse(None, None, None, None).unwrap();
    assert_eq!(defaults.preference(), &[FundingSource::Wallet, FundingSource::Supply]);
    assert_eq!(defaults.expected_profile, None);
    assert_eq!(defaults.collateral_slippage_bps(), 500);
    assert_eq!(
        config(" SuPpLy , WALLET ").preference(),
        &[FundingSource::Supply, FundingSource::Wallet]
    );
    assert_eq!(config("supply").preference(), &[FundingSource::Supply]);
    assert_eq!(config("wallet").preference(), &[FundingSource::Wallet]);
}

#[test]
fn invalid_preference_entries_are_startup_errors() {
    for (preference, expected) in [
        ("", FundingConfigError::EmptyPreference),
        (" ", FundingConfigError::EmptyPreference),
        (",", FundingConfigError::EmptyPreference),
        ("wallet,", FundingConfigError::EmptyPreference),
        (",supply", FundingConfigError::EmptyPreference),
        ("wallet,,supply", FundingConfigError::EmptyPreference),
        ("auto", FundingConfigError::UnknownSource("auto".into())),
        (
            "wallet,wallet",
            FundingConfigError::DuplicateSource(FundingSource::Wallet),
        ),
        (
            "supply,SUPPLY",
            FundingConfigError::DuplicateSource(FundingSource::Supply),
        ),
        ("unknown", FundingConfigError::UnknownSource("unknown".into())),
    ] {
        assert_eq!(
            FundingConfig::parse(Some(preference), None, None, None),
            Err(expected),
            "{preference}"
        );
    }
}

#[test]
fn supply_expiry_defaults_to_120_and_rejects_values_outside_the_canister_window() {
    for (value, seconds) in [(None, 120), (Some("1"), 1), (Some("300"), 300)] {
        let config = FundingConfig::parse(None, None, None, value).unwrap();
        assert_eq!(config.supply_expiry_secs(), seconds);
    }
    for value in ["", "0", "301", "-1", "1.5"] {
        assert_eq!(
            FundingConfig::parse(None, None, None, Some(value)),
            Err(FundingConfigError::InvalidExpiry),
        );
    }
}

#[test]
fn profile_pins_and_collateral_haircuts_are_validated_without_float_conversion() {
    let text = profile().to_text();
    for (bps, expected) in [("0", 0), ("500", 500), ("10000", 10000)] {
        let settings = FundingConfig::parse(None, Some(&text), Some(bps), None).unwrap();
        assert_eq!(settings.expected_profile, Some(profile()));
        assert_eq!(settings.collateral_slippage_bps(), expected);
    }
    for bps in ["", "-1", "1.5", "10001", "not-a-number"] {
        assert_eq!(
            FundingConfig::parse(None, None, Some(bps), None).unwrap_err(),
            FundingConfigError::InvalidSlippage
        );
    }
    assert!(matches!(
        FundingConfig::parse(None, Some("not-a-principal"), None, None),
        Err(FundingConfigError::InvalidProfile(_))
    ));
    assert_eq!(
        FundingConfig::parse(None, Some(" "), None, None)
            .unwrap()
            .expected_profile,
        None
    );
}

#[test]
fn minimum_collateral_uses_gross_rounded_native_units_without_deducting_a_fee() {
    let gross = ChainTokenAmount::from_raw(token(), Nat::from(1_001u32));
    let minimum = config("supply").minimum_collateral(&gross).unwrap();
    assert_eq!(minimum.token, gross.token);
    assert_eq!(minimum.value, Nat::from(950u32));
    assert_eq!(gross.value, Nat::from(1_001u32));
    let exact = FundingConfig::parse(None, None, Some("0"), None).unwrap();
    assert_eq!(exact.minimum_collateral(&gross).unwrap(), gross);
    let disabled = FundingConfig::parse(None, None, Some("10000"), None).unwrap();
    assert_eq!(disabled.minimum_collateral(&gross).unwrap().value, Nat::from(0u8));
}
