use liquidium_pipeline_core::tokens::asset_id::AssetId;
use liquidium_pipeline_core::tokens::chain_token::ChainToken;
use liquidium_pipeline_core::tokens::chain_token_amount::ChainTokenAmount;

use crate::accounting::wallet::Debit;

pub(super) fn main_claim(token: &ChainToken, debit: Debit) -> String {
    let amount = ChainTokenAmount::from_raw(token.clone(), debit.amount);
    let display = if amount.value.0.bits() > 128 || token.decimals() > 38 {
        format!("{}: {} native units", token.symbol(), amount.value.0)
    } else {
        amount.formatted()
    };
    format!(" · Main claimed {display} by {}", debit.id.id())
}

pub(super) fn format_balance_result(res: Option<&Result<(AssetId, ChainTokenAmount), String>>) -> String {
    match res {
        Some(Ok((_, bal))) => format_chain_balance(bal),
        Some(Err(e)) => format!("err: {}", e),
        None => "-".to_string(),
    }
}

pub(super) fn format_chain_balance(bal: &ChainTokenAmount) -> String {
    let raw = bal.value.clone();
    let decimals = bal.token.decimals() as u32;

    if decimals == 0 {
        let int_str = raw.to_string().replace('_', "");
        return int_str;
    }

    // clamp to max 6 displayed decimals
    let display_decimals = decimals.min(6);
    let scale = 10u128.pow(decimals - display_decimals);
    let scaled = raw / scale;

    let int_part = scaled.clone() / 10u128.pow(display_decimals);
    let frac_part = scaled % 10u128.pow(display_decimals);

    let int_str = int_part.to_string().replace('_', "");
    let frac_str = format!(
        "{:0>width$}",
        frac_part.to_string().replace('_', ""),
        width = display_decimals as usize
    );

    format!("{}.{}", int_str, frac_str)
}

pub(super) fn format_i128_amount(amount: i128, decimals: Option<u8>) -> String {
    let Some(decimals) = decimals else {
        return amount.to_string();
    };

    let neg = amount.is_negative();
    let abs: u128 = amount.unsigned_abs();

    if decimals == 0 {
        return if neg { format!("-{}", abs) } else { abs.to_string() };
    }

    let display_decimals = (decimals as usize).min(6);
    let pow_full = 10u128.pow(decimals as u32);
    let int_part = abs / pow_full;
    let frac_part = abs % pow_full;

    let frac_str_full = format!("{:0>width$}", frac_part, width = decimals as usize);
    let frac_str = &frac_str_full[..display_decimals];

    if neg {
        format!("-{}.{}", int_part, frac_str)
    } else {
        format!("{}.{}", int_part, frac_str)
    }
}
