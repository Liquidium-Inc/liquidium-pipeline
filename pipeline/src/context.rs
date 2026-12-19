use std::collections::HashMap;
use std::sync::Arc;

use alloy::network::AnyNetwork;
use alloy::providers::{Provider, ProviderBuilder, WalletProvider};
use alloy::signers::local::PrivateKeySigner;

use ic_agent::{Agent, Identity};
use icrc_ledger_types::icrc1::account::Account;
use liquidium_pipeline_connectors::account::evm_account::EvmAccountInfoAdapter;
use liquidium_pipeline_connectors::account::icp_account::IcpAccountInfoAdapter;
use liquidium_pipeline_connectors::account::solana_account::SolanaAccountInfoAdapter;
use liquidium_pipeline_connectors::backend::evm_backend::EvmBackendImpl;
use liquidium_pipeline_connectors::backend::solana_backend::SolanaBackendImpl;
use liquidium_pipeline_connectors::error_format::format_with_code;
use liquidium_pipeline_core::balance_service::BalanceService;
use liquidium_pipeline_core::tokens::chain_token::ChainToken;
use liquidium_pipeline_core::transfer::transfer_service::TransferService;
use log::{info, warn};

use liquidium_pipeline_core::{account::actions::AccountInfo, tokens::token_registry::TokenRegistry};

use liquidium_pipeline_connectors::{
    account::router::MultiChainAccountInfoRouter,
    backend::icp_backend::IcpBackendImpl,
    token_registry_loader::{RegistryLoadError, load_token_registry},
    transfer::{
        evm_transfer::EvmTransferAdapter, icp_transfer::IcpTransferAdapter, router::MultiChainTransferRouter,
        solana_transfer::SolanaTransferAdapter,
    },
};

use crate::approval_state::ApprovalState;
use crate::config::{Config, ConfigTrait};
use crate::finalizers::icpswap::{IcpswapRouteLimits, finalizer::IcpswapFinalizer};
use crate::finalizers::multi_venue::ICPSWAP_VENUE_ID;
use crate::swappers::icpswap::{
    client::IcpswapClient, session::IcpswapAgentSessionFactory, types::IcpswapTokenMetadata, venue::IcpswapVenue,
};
use crate::watchdog::{balance_monitor::DEFAULT_LOW_BALANCE_ALERT_COOLDOWN, slack_watchdog_from_env};
use liquidium_pipeline_connectors::outbound::{IcpSender, OutboundRouter, SolanaSender, UnsettledSender};
use liquidium_pipeline_core::outbound::OutboundSender;

pub struct PipelineContext {
    pub config: Arc<Config>,
    pub registry: Arc<TokenRegistry>,
    pub main_service: Arc<BalanceService>,
    pub resupply_service: Arc<BalanceService>,
    pub trader_service: Arc<BalanceService>,
    pub recovery_service: Arc<BalanceService>,
    pub bridge_service: Arc<BalanceService>,
    pub agent: Arc<Agent>,
    pub main_transfers: Arc<TransferService>,
    pub trader_transfers: Arc<TransferService>,
    /// Sends from the trader account that are saved before they run.
    pub trader_outbound: Arc<dyn OutboundSender>,
    pub icpswap_finalizer: Option<Arc<IcpswapFinalizer>>,
    pub recovery_transfers: Arc<TransferService>,
    pub bridge_transfers: Arc<TransferService>,
    pub evm_address: String,
    pub approval_state: Arc<ApprovalState>,
}

pub struct PipelineContextBuilder<P: Provider<AnyNetwork>> {
    config: Arc<Config>,
    evm_provider_main: Option<P>,
    ic_agent_main: Option<Arc<Agent>>,
    ic_agent_trader: Option<Arc<Agent>>,
}

#[derive(Debug)]
pub enum PipelineContextError {
    RegistryLoad(RegistryLoadError),
    Other(String),
}

impl std::fmt::Display for PipelineContextError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PipelineContextError::RegistryLoad(err) => write!(f, "{err}"),
            PipelineContextError::Other(message) => write!(f, "{message}"),
        }
    }
}

impl std::error::Error for PipelineContextError {}

fn should_fallback_to_empty_registry(err: &PipelineContextError) -> bool {
    matches!(
        err,
        PipelineContextError::RegistryLoad(RegistryLoadError::MissingIcpDecimals { .. })
            | PipelineContextError::RegistryLoad(RegistryLoadError::MissingIcpFee { .. })
    )
}

impl<P: Provider<AnyNetwork> + WalletProvider<AnyNetwork> + Clone + 'static> PipelineContextBuilder<P> {
    pub async fn new() -> Result<Self, String> {
        let config = Config::load().await.map_err(|e| format!("config load failed: {e}"))?;
        Ok(Self {
            config,
            evm_provider_main: None,
            ic_agent_main: None,
            ic_agent_trader: None,
        })
    }

    pub fn with_main_evm_provider(mut self, provider: P) -> Self {
        self.evm_provider_main = Some(provider);
        self
    }

    pub fn with_main_ic_agent(mut self, agent: Arc<Agent>) -> Self {
        self.ic_agent_main = Some(agent);
        self
    }

    pub fn with_trader_ic_agent(mut self, agent: Arc<Agent>) -> Self {
        self.ic_agent_trader = Some(agent);
        self
    }

    pub async fn build(self) -> Result<PipelineContext, String> {
        self.build_with_registry_override(None)
            .await
            .map_err(|e| format_with_code(&e))
    }

    pub async fn build_with_registry_override(
        self,
        registry_override: Option<TokenRegistry>,
    ) -> Result<PipelineContext, PipelineContextError> {
        let config = self.config;

        let main_agent = self
            .ic_agent_main
            .ok_or_else(|| PipelineContextError::Other("missing IC Main Agent".to_string()))?;
        let icp_backend_main = Arc::new(IcpBackendImpl::new(main_agent.clone()));
        let icp_backend_trader =
            Arc::new(IcpBackendImpl::new(self.ic_agent_trader.ok_or_else(|| {
                PipelineContextError::Other("missing IC Trader".to_string())
            })?));
        let bridge_agent = Arc::new(
            build_ic_agent(&config.ic_url, config.bridge_ic_identity.clone())
                .map_err(|e| PipelineContextError::Other(format!("ic agent(bridge) build: {e}")))?,
        );
        let icp_backend_bridge = Arc::new(IcpBackendImpl::new(bridge_agent));

        // Use provided EVM providers or fail
        let main_provider = self
            .evm_provider_main
            .ok_or_else(|| PipelineContextError::Other("missing main EVM provider".to_string()))?;
        let evm_address = format!("{}", main_provider.default_signer_address());

        let evm_backend_main = Arc::new(EvmBackendImpl::new(main_provider));
        let evm_backend_trader = evm_backend_main.clone();
        let bridge_signer: PrivateKeySigner = config
            .bridge_evm_private_key
            .parse()
            .map_err(|e| PipelineContextError::Other(format!("failed parsing bridge evm private key: {e}")))?;
        let bridge_rpc_url = config
            .evm_rpc_url
            .parse()
            .map_err(|e| PipelineContextError::Other(format!("invalid evm rpc url: {e}")))?;
        let bridge_provider = ProviderBuilder::new()
            .network::<AnyNetwork>()
            .wallet(bridge_signer)
            .connect_http(bridge_rpc_url);
        let evm_backend_bridge = Arc::new(EvmBackendImpl::new(bridge_provider));
        let solana_backend_main = Arc::new(SolanaBackendImpl::from_url_and_secret_key(
            config.solana_rpc_url.clone(),
            config.solana_private_key_bytes,
        ));
        let solana_backend_trader = solana_backend_main.clone();
        let solana_backend_bridge = Arc::new(SolanaBackendImpl::from_url_and_secret_key(
            config.solana_rpc_url.clone(),
            config.bridge_solana_private_key_bytes,
        ));

        let registry = Arc::new(match registry_override {
            Some(registry) => registry,
            None => load_token_registry(
                icp_backend_main.clone(),
                evm_backend_main.clone(),
                solana_backend_main.clone(),
            )
            .await
            .map_err(PipelineContextError::RegistryLoad)?,
        });

        for (id, token) in registry.tokens.iter() {
            if let ChainToken::Icp { fee, .. } = token {
                info!("Loaded ICRC fee: {} {} (ledger={})", token.symbol(), fee, id.address);
            }
        }

        let main_icp_account = Account {
            owner: config.liquidator_principal,
            subaccount: None,
        };

        let trader_icp_account = Account {
            owner: config.trader_principal,
            subaccount: None,
        };

        let recovery_icp_account = config.get_recovery_account();
        let bridge_icp_account = config.bridge_ic_account();

        let icp_info_main = Arc::new(IcpAccountInfoAdapter::new(icp_backend_main.clone(), main_icp_account));
        let evm_info_main = Arc::new(EvmAccountInfoAdapter::new(evm_backend_main.clone()));
        let sol_info_main = Arc::new(SolanaAccountInfoAdapter::new(solana_backend_main.clone()));
        let main_accounts: Arc<dyn AccountInfo + Send + Sync> = Arc::new(MultiChainAccountInfoRouter::new(
            icp_info_main,
            evm_info_main,
            sol_info_main,
        ));

        let icp_info_trader = Arc::new(IcpAccountInfoAdapter::new(
            icp_backend_trader.clone(),
            trader_icp_account,
        ));
        let evm_info_trader = Arc::new(EvmAccountInfoAdapter::new(evm_backend_trader.clone()));
        let sol_info_trader = Arc::new(SolanaAccountInfoAdapter::new(solana_backend_trader.clone()));
        let trader_accounts: Arc<dyn AccountInfo + Send + Sync> = Arc::new(MultiChainAccountInfoRouter::new(
            icp_info_trader,
            evm_info_trader,
            sol_info_trader,
        ));

        let icp_info_recovery = Arc::new(IcpAccountInfoAdapter::new(
            icp_backend_trader.clone(),
            recovery_icp_account,
        ));
        let evm_info_recovery = Arc::new(EvmAccountInfoAdapter::new(evm_backend_trader.clone()));
        let sol_info_recovery = Arc::new(SolanaAccountInfoAdapter::new(solana_backend_trader.clone()));
        let recovery_accounts: Arc<dyn AccountInfo + Send + Sync> = Arc::new(MultiChainAccountInfoRouter::new(
            icp_info_recovery,
            evm_info_recovery,
            sol_info_recovery,
        ));

        let icp_info_bridge = Arc::new(IcpAccountInfoAdapter::new(
            icp_backend_bridge.clone(),
            bridge_icp_account,
        ));
        let evm_info_bridge = Arc::new(EvmAccountInfoAdapter::new(evm_backend_bridge.clone()));
        let sol_info_bridge = Arc::new(SolanaAccountInfoAdapter::new(solana_backend_bridge.clone()));
        let bridge_accounts: Arc<dyn AccountInfo + Send + Sync> = Arc::new(MultiChainAccountInfoRouter::new(
            icp_info_bridge,
            evm_info_bridge,
            sol_info_bridge,
        ));

        let resupply_accounts = Arc::new(IcpAccountInfoAdapter::new(
            icp_backend_main.clone(),
            config.resupply_principal.into(),
        ));
        let resupply_service = BalanceService::new(registry.clone(), resupply_accounts);
        let main_service = BalanceService::new(registry.clone(), main_accounts);
        let trader_service = BalanceService::new(registry.clone(), trader_accounts);
        let recovery_service = BalanceService::new(registry.clone(), recovery_accounts);
        let bridge_service = BalanceService::new(registry.clone(), bridge_accounts);

        // Build transfer adapters and routers
        let icp_transfer_main = Arc::new(IcpTransferAdapter::new(icp_backend_main.clone(), main_icp_account));
        let evm_transfer_main = Arc::new(EvmTransferAdapter::new(evm_backend_main.clone()));
        let solana_transfer_main = Arc::new(SolanaTransferAdapter::new(solana_backend_main.clone()));
        let transfer_router_main = Arc::new(MultiChainTransferRouter::new(
            icp_transfer_main,
            evm_transfer_main,
            solana_transfer_main,
        ));
        let main_transfers = TransferService::new(registry.clone(), transfer_router_main);

        let icp_transfer_trader = Arc::new(IcpTransferAdapter::new(icp_backend_trader.clone(), trader_icp_account));
        let evm_transfer_trader = Arc::new(EvmTransferAdapter::new(evm_backend_trader.clone()));
        let solana_transfer_trader = Arc::new(SolanaTransferAdapter::new(solana_backend_trader.clone()));
        let transfer_router_trader = Arc::new(MultiChainTransferRouter::new(
            icp_transfer_trader,
            evm_transfer_trader,
            solana_transfer_trader,
        ));
        let trader_outbound: Arc<dyn OutboundSender> = Arc::new(OutboundRouter {
            icp: Arc::new(IcpSender::new(icp_backend_trader.clone(), trader_icp_account)),
            solana: Arc::new(SolanaSender::new(solana_backend_trader.clone())),
            fallback: Arc::new(UnsettledSender::new(transfer_router_trader.clone())),
        });
        let trader_transfers = TransferService::new(registry.clone(), transfer_router_trader);

        let icp_transfer_recovery = Arc::new(IcpTransferAdapter::new(
            icp_backend_trader.clone(),
            recovery_icp_account,
        ));

        let evm_transfer_recovery = Arc::new(EvmTransferAdapter::new(evm_backend_trader.clone()));
        let solana_transfer_recovery = Arc::new(SolanaTransferAdapter::new(solana_backend_trader.clone()));
        let transfer_router_recovery = Arc::new(MultiChainTransferRouter::new(
            icp_transfer_recovery,
            evm_transfer_recovery,
            solana_transfer_recovery,
        ));
        let recovery_transfers = TransferService::new(registry.clone(), transfer_router_recovery);

        let icp_transfer_bridge = Arc::new(IcpTransferAdapter::new(icp_backend_bridge.clone(), bridge_icp_account));
        let evm_transfer_bridge = Arc::new(EvmTransferAdapter::new(evm_backend_bridge.clone()));
        let solana_transfer_bridge = Arc::new(SolanaTransferAdapter::new(solana_backend_bridge.clone()));
        let transfer_router_bridge = Arc::new(MultiChainTransferRouter::new(
            icp_transfer_bridge,
            evm_transfer_bridge,
            solana_transfer_bridge,
        ));
        let bridge_transfers = TransferService::new(registry.clone(), transfer_router_bridge);

        let approval_state = Arc::new(ApprovalState::new());

        // Construct ICPSwap only when it is enabled. In particular, a MEXC-only
        // process should not initialize clients or validate configuration for a
        // venue that cannot be selected.
        let icpswap_finalizer = if config.enabled_swap_venues.iter().any(|venue| venue == ICPSWAP_VENUE_ID) {
            let icpswap_tokens: Vec<IcpswapTokenMetadata> = registry
                .tokens
                .values()
                .filter_map(|t| match t {
                    ChainToken::Icp { .. } => Some(IcpswapTokenMetadata {
                        token: t.clone(),
                        standard: "ICRC2".to_string(),
                    }),
                    _ => None,
                })
                .collect();

            let route_tokens: Vec<ChainToken> = icpswap_tokens.iter().map(|metadata| metadata.token.clone()).collect();

            let icpswap_client = Arc::new(IcpswapClient::new(
                icp_backend_trader.agent.clone(),
                icp_backend_trader.clone(),
                config.icpswap_factory_canister,
            ));
            let icpswap_sessions = Arc::new(IcpswapAgentSessionFactory::new(
                config.icpswap_mnemonic.clone(),
                config.ic_url.clone(),
                config.icpswap_factory_canister,
                icp_backend_trader.clone(),
            ));
            let icpswap_venue = Arc::new(
                IcpswapVenue::new(
                    icpswap_client,
                    icpswap_tokens,
                    config.icpswap_fee_tiers.clone(),
                    config.max_allowed_dex_slippage,
                )
                .map_err(|error| PipelineContextError::Other(format!("invalid ICPSwap configuration: {error}")))?,
            );

            Some(Arc::new(
                IcpswapFinalizer::new(
                    icpswap_venue,
                    Account {
                        owner: config.trader_principal,
                        subaccount: None,
                    },
                    icpswap_sessions,
                )
                .with_routes(
                    route_tokens,
                    IcpswapRouteLimits {
                        direct_bps: config.icpswap_max_price_impact_bps,
                        route_bps: config.icpswap_max_route_cost_bps,
                    },
                )
                .with_watchdog(slack_watchdog_from_env(DEFAULT_LOW_BALANCE_ALERT_COOLDOWN)),
            ))
        } else {
            None
        };
        Ok(PipelineContext {
            config: config.clone(),
            icpswap_finalizer,
            registry,
            main_service: Arc::new(main_service),
            resupply_service: Arc::new(resupply_service),
            trader_service: Arc::new(trader_service),
            recovery_service: Arc::new(recovery_service),
            bridge_service: Arc::new(bridge_service),
            main_transfers: Arc::new(main_transfers),
            trader_transfers: Arc::new(trader_transfers),
            trader_outbound,
            recovery_transfers: Arc::new(recovery_transfers),
            bridge_transfers: Arc::new(bridge_transfers),
            evm_address,
            approval_state,
            agent: main_agent.clone(),
        })
    }
}

/// Builds an IC agent for `identity`. A simulator build trusts the PocketIC root key,
/// and PocketIC does not sign query replies.
pub fn build_ic_agent(url: &str, identity: Arc<dyn Identity>) -> Result<Agent, String> {
    let agent = Agent::builder()
        .with_url(url)
        .with_arc_identity(identity)
        .with_max_tcp_error_retries(3)
        .with_verify_query_signatures(!crate::simulator::ENABLED)
        .build()
        .map_err(|error| error.to_string())?;
    if crate::simulator::ENABLED {
        agent.set_root_key(crate::simulator::ic_root_key()?);
    }
    Ok(agent)
}

fn setup_agents_and_provider(
    config: &Config,
) -> Result<
    (
        Arc<Agent>,
        Arc<Agent>,
        impl Provider<AnyNetwork> + WalletProvider<AnyNetwork> + Clone + 'static,
    ),
    String,
> {
    let agent_main = Arc::new(
        build_ic_agent(&config.ic_url, config.liquidator_identity.clone())
            .map_err(|e| format!("ic agent(main) build: {e}"))?,
    );

    let agent_trader = Arc::new(
        build_ic_agent(&config.ic_url, config.trader_identity.clone())
            .map_err(|e| format!("ic agent(trader) build: {e}"))?,
    );

    // Build a wallet-backed EVM RootProvider from config.evm_url and config.evm_private_key.
    let signer: PrivateKeySigner = config
        .evm_private_key
        .parse()
        .map_err(|e| format!("failed parsing evm private key: {e}"))?;

    let main_provider = ProviderBuilder::new()
        .network::<AnyNetwork>()
        .wallet(signer)
        .connect_http(
            config
                .evm_rpc_url
                .parse()
                .map_err(|e| format!("invalid evm rpc url: {e}"))?,
        );

    Ok((agent_main, agent_trader, main_provider))
}

pub async fn init_context() -> Result<PipelineContext, String> {
    // Start from the builder so we keep one place that owns Config.
    let mut builder = PipelineContextBuilder::new().await?;
    let config = builder.config.clone();
    let (agent_main, agent_trader, main_provider) = setup_agents_and_provider(&config)?;

    // Feed everything into the builder and let it wire backends, routers, and services.
    builder = builder
        .with_main_ic_agent(agent_main)
        .with_trader_ic_agent(agent_trader)
        .with_main_evm_provider(main_provider);

    builder.build().await
}

pub async fn init_context_best_effort() -> Result<PipelineContext, String> {
    let mut builder = PipelineContextBuilder::new().await?;
    let config = builder.config.clone();
    let (agent_main, agent_trader, main_provider) = setup_agents_and_provider(&config)?;

    builder = builder
        .with_main_ic_agent(agent_main)
        .with_trader_ic_agent(agent_trader)
        .with_main_evm_provider(main_provider);

    match builder.build_with_registry_override(None).await {
        Ok(ctx) => Ok(ctx),
        Err(err) if should_fallback_to_empty_registry(&err) => {
            warn!(
                "Token registry load failed ({}). Starting TUI with empty registry.",
                err
            );
            let mut fallback = PipelineContextBuilder::new().await?;
            let config = fallback.config.clone();
            let (agent_main, agent_trader, main_provider) = setup_agents_and_provider(&config)?;

            fallback = fallback
                .with_main_ic_agent(agent_main)
                .with_trader_ic_agent(agent_trader)
                .with_main_evm_provider(main_provider);

            let empty_registry = TokenRegistry::new(HashMap::new());
            fallback
                .build_with_registry_override(Some(empty_registry))
                .await
                .map_err(|err| err.to_string())
        }
        Err(err) => Err(err.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use alloy::signers::local::PrivateKeySigner;
    use candid::Principal;
    use ic_agent::identity::AnonymousIdentity;

    use crate::liquidation::funding_policy::FundingConfig;
    use super::*;

    fn test_config() -> Arc<Config> {
        let evm_test_private_key = std::env::var("EVM_TEST_PRIVATE_KEY").unwrap_or_default();

        Arc::new(Config {
            liquidation_funding: FundingConfig::parse(None, None, None, None).unwrap(),
            icpswap_mnemonic: Arc::from(
                "abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon about",
            ),
            liquidator_identity: Arc::new(AnonymousIdentity {}),
            trader_identity: Arc::new(AnonymousIdentity {}),
            resupply_identity: Arc::new(AnonymousIdentity {}),
            resupply_principal: Principal::from_slice(&[21]),
            bridge_ic_identity: Arc::new(AnonymousIdentity {}),
            liquidator_principal: Principal::from_text("aaaaa-aa").expect("principal"),
            trader_principal: Principal::from_text("2vxsx-fae").expect("principal"),
            ic_url: "http://localhost:4943".to_string(),
            evm_rpc_url: "http://localhost:8545".to_string(),
            solana_rpc_url: "http://localhost:8899".to_string(),
            evm_private_key: evm_test_private_key,
            solana_private_key_bytes: [2u8; 32],
            bridge_evm_private_key: "0x59c6995e998f97a5a0044976f53f58816f2f94f4a7f87b5c6a1f7fbf3f5e6be7".to_string(),
            bridge_solana_private_key_bytes: [3u8; 32],
            bridge_evm_address: "0x1111111111111111111111111111111111111111".to_string(),
            bridge_ic_owner_principal: Principal::from_text("aaaaa-aa").expect("principal"),
            bridge_btc_address: "1BoatSLRHtKNngkdXEeobR76b53LETtpyT".to_string(),
            bridge_cketh_minter_canister: Principal::from_text("sv3dd-oaaaa-aaaar-qacoa-cai").expect("principal"),
            bridge_cksol_minter_canister: Principal::from_text("ljyxk-riaaa-aaaar-qb5mq-cai").expect("principal"),
            bridge_cksol_ledger_canister: Principal::from_text("la34w-haaaa-aaaar-qb5na-cai").expect("principal"),
            bridge_ckbtc_minter_canister: Principal::from_text("mqygn-kiaaa-aaaar-qaadq-cai").expect("principal"),
            bridge_ckbtc_ledger_canister: Principal::from_text("mxzaz-hqaaa-aaaar-qaada-cai").expect("principal"),
            bridge_ic_proxy_canister: None,
            lending_canister: Principal::from_text("aaaaa-aa").expect("principal"),
            export_path: "executions.csv".to_string(),
            buy_bad_debt: false,
            db_path: "wal.db".to_string(),
            max_allowed_dex_slippage: 125,
            max_allowed_cex_slippage_bps: 200,
            max_widened_cex_slippage_bps: 400,
            bad_debt_collateral_slippage_bps: 500,
            cex_min_exec_usd: 5.0,
            cex_slice_target_ratio: 0.85,
            cex_buy_truncation_trigger_ratio: 0.25,
            cex_buy_inverse_overspend_bps: 10,
            cex_buy_inverse_max_retries: 1,
            cex_buy_inverse_enabled: true,
            cex_retry_base_secs: 5,
            cex_retry_max_secs: 120,
            multi_venue_min_net_edge_bps: 25,
            multi_venue_settlement_min_net_edge_bps: None,
            multi_venue_bad_debt_min_net_edge_bps: 25,
            multi_venue_max_oracle_discount_bps: 250,
            multi_venue_oracle_snapshot_max_age_secs: 300,
            cycles_usd_per_trillion: 1.35,
            cex_delay_buffer_bps: 15,
            cex_route_fee_bps: 12,
            cex_mexc_available_pairs: vec![],
            cex_mexc_max_hops: 2,
            cex_kraken_available_pairs: vec![],
            cex_kraken_max_hops: 2,
            rift_api_url: crate::config::DEFAULT_RIFT_API_URL.to_string(),
            rift_api_key: None,
            rift_max_order_usd: 25_000.0,
            share_payout_enabled: false,
            share_payout_liquidity_margin_bps: 500,
            rift_venue_allowlist: Vec::new(),
            rift_venue_blocklist: Vec::new(),
            icpswap_factory_canister: Principal::from_text(crate::config::DEFAULT_ICPSWAP_FACTORY_CANISTER)
                .expect("principal"),
            icpswap_fee_tiers: vec![candid::Nat::from(500u32), candid::Nat::from(3000u32)],
            icpswap_max_price_impact_bps: 100.0,
            icpswap_max_route_cost_bps: 300.0,
            icpswap_max_search_iterations: 16,
            icpswap_dust_fallback_max_price_impact_bps: 150.0,
            cex_max_price_impact_bps: 200.0,
            icpswap_test_allocation_usd: None,
            mexc_test_allocation_usd: None,
            enabled_swap_venues: vec!["icpswap".to_string(), "mexc".to_string()],
            cex_credentials: HashMap::new(),
            opportunity_account_filter: vec![],
        })
    }

    #[test]
    fn fallback_classifies_registry_errors() {
        let missing_decimals = PipelineContextError::RegistryLoad(RegistryLoadError::MissingIcpDecimals {
            spec: "icp:aaaaa-aa:ICP".to_string(),
            source: "boom".to_string(),
        });
        let missing_fee = PipelineContextError::RegistryLoad(RegistryLoadError::MissingIcpFee {
            spec: "icp:aaaaa-aa:ICP".to_string(),
            source: "boom".to_string(),
        });
        let other_registry = PipelineContextError::RegistryLoad(RegistryLoadError::Other("other".to_string()));
        let other = PipelineContextError::Other("other".to_string());

        assert!(should_fallback_to_empty_registry(&missing_decimals));
        assert!(should_fallback_to_empty_registry(&missing_fee));
        assert!(!should_fallback_to_empty_registry(&other_registry));
        assert!(!should_fallback_to_empty_registry(&other));
    }

    #[tokio::test]
    async fn build_stringifies_typed_internal_errors() {
        let signer = PrivateKeySigner::from_slice(&[1u8; 32]).expect("signer");
        let provider = ProviderBuilder::new()
            .network::<AnyNetwork>()
            .wallet(signer)
            .connect_mocked_client(alloy::transports::mock::Asserter::new());

        let builder = PipelineContextBuilder {
            config: test_config(),
            evm_provider_main: Some(provider),
            ic_agent_main: None,
            ic_agent_trader: None,
        };

        let err = match builder.build().await {
            Ok(_) => panic!("expected error"),
            Err(err) => err,
        };
        assert_eq!(err, "missing IC Main Agent");
    }
}
