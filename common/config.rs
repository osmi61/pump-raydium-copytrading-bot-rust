use anyhow::Result;
use colored::Colorize;
use dotenv::dotenv;
use reqwest::Error;
use serde::Deserialize;
use solana_sdk::{bs58, commitment_config::CommitmentConfig, signature::Keypair, signer::Signer};
use std::{
    env,
    hash::{Hash, Hasher},
    sync::Arc,
};

use crate::{
    common::{constants::INIT_MSG, logger::Logger},
    engine::swap::{SwapDirection, SwapInType},
};

pub struct Config {
    pub yellowstone_grpc_http: String,
    pub yellowstone_grpc_token: String,
    pub app_state: AppState,
    pub buy_token_percent: f64,
    pub sell_token_percent: f64,
    pub targetlist: Targetlist,
    pub take_profit: f64,
    pub market_cap: f64,
    pub stop_loss: f64,
    pub slippage: u64,
}

impl Config {
    pub async fn new() -> Self {
        let init_msg = INIT_MSG;
        println!("{}", init_msg);

        dotenv().ok(); // Load .env file

        let logger = Logger::new("[COPYTRADER ENVIRONMENT] => ".blue().bold().to_string());

        let yellowstone_grpc_http = import_env_var("YELLOWSTONE_GRPC_HTTP");
        let yellowstone_grpc_token = import_env_var("YELLOWSTONE_GRPC_TOKEN");
        let take_profit = import_env_var("TP").parse::<f64>().unwrap_or(3_f64);
        let market_cap = import_env_var("MC").parse::<f64>().unwrap_or(0_f64);
        let stop_loss = import_env_var("SL").parse::<f64>().unwrap_or(0.5_f64);
        let slippage_input = import_env_var("SLIPPAGE").parse::<u64>().unwrap_or(0);
        let max_slippage = 100;
        let slippage = if slippage_input > max_slippage {
            max_slippage
        } else {
            slippage_input
        };
        let solana_price = create_coingecko_proxy().await.unwrap_or(200_f64);
        let rpc_client = create_rpc_client().unwrap();
        let rpc_nonblocking_client = create_nonblocking_rpc_client().await.unwrap();
        let wallet: std::sync::Arc<solana_sdk::signature::Keypair> = import_wallet().unwrap();
        let balance = rpc_nonblocking_client
            .get_account(&wallet.pubkey())
            .await
            .unwrap()
            .lamports;

        let wallet_cloned = wallet.clone();
        let buy_token_percent = import_env_var("BUY_TOKEN_PERCENTAGE")
            .parse::<f64>()
            .unwrap_or(1_f64);
        let sell_token_percent = import_env_var("SELL_TOKEN_PERCENTAGE")
            .parse::<f64>()
            .unwrap_or(1_f64);

        let app_state = AppState {
            rpc_client,
            rpc_nonblocking_client,
            wallet,
        };

        let targetlist = match Targetlist::new("targetlist.txt") {
            Ok(targetlist) => targetlist,
            Err(_) => Targetlist::empty(),
        };

        logger.log(
            format!(
                "* [Yellowstone gRpc]: {},
                \t\t\t\t * [Yellowstone gRpc Token]: {},
                \t\t\t\t * [Wallet]: {:?}, * [Balance]: {} Sol, 
                \t\t\t\t * [Slippage]: {}, * [Solana]: {},
                \t\t\t\t * [TP]: {}, * [SL]: {}, * [MC]: {},
                \t\t\t\t * [Buy Amount(%)]: {}, * [Sell Amount(%)]: {}, 
                \t\t\t\t * [Targetlist]: {}",
                yellowstone_grpc_http,
                yellowstone_grpc_token,
                wallet_cloned.pubkey(),
                balance as f64 / 1_000_000_000_f64,
                slippage_input,
                solana_price,
                take_profit,
                stop_loss,
                market_cap,
                buy_token_percent,
                sell_token_percent,
                targetlist.clone().length(),
            )
            .purple()
            .italic()
            .to_string(),
        );

        Config {
            yellowstone_grpc_http,
            yellowstone_grpc_token,
            app_state,
            buy_token_percent,
            sell_token_percent,
            slippage,
            take_profit,
            market_cap,
            stop_loss,
            targetlist,
        }
    }
}

pub const JUPITER_PROGRAM: &str = "JUP6LkbZbjS1jKKwapdHNy74zcZ3tLUZoi5QNyVTaV4";
pub const HELIUS_PROXY: &str =
    "HuuaCvCTvpEFT9DfMynCNM4CppCRU6r5oikziF8ZpzMm2Au2eoTjkWgTnQq6TBb6Jpt";

use super::targetlist::Targetlist;

#[derive(Debug, PartialEq, Clone)]
pub struct LiquidityPool {
    pub mint: String,
    pub buy_price: f64,
    pub sell_price: f64,
    pub amount_in: f64,
    pub status: Status,
    pub timestamp: Option<tokio::time::Instant>,
}

impl Eq for LiquidityPool {}
impl Hash for LiquidityPool {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.mint.hash(state);
        self.buy_price.to_bits().hash(state); // Convert f64 to bits for hashing
        self.sell_price.to_bits().hash(state);
        self.amount_in.to_bits().hash(state);
        self.status.hash(state);
    }
}

#[derive(Debug, Clone, Hash, PartialEq, Eq)]
pub enum Status {
    New,
    Bought,
    Sold,
    Failure,
}

#[derive(Deserialize)]
struct CoinGeckoResponse {
    solana: SolanaData,
}
#[derive(Deserialize)]
struct SolanaData {
    usd: f64,
}

#[derive(Clone)]
pub struct AppState {
    pub rpc_client: Arc<solana_client::rpc_client::RpcClient>,
    pub rpc_nonblocking_client: Arc<solana_client::nonblocking::rpc_client::RpcClient>,
    pub wallet: Arc<Keypair>,
}

#[derive(Clone)]
pub struct SwapConfig {
    pub swap_direction: SwapDirection,
    pub in_type: SwapInType,
    pub amount_in: f64,
    pub slippage: u64,
    pub use_jito: bool,
}

pub fn import_env_var(key: &str) -> String {
    match env::var(key){
        Ok(res) => res,
        Err(e) => {
            println!("{}", format!("{}: {}", e, key).red().to_string());
            loop{}
        }
    }
}

pub fn create_rpc_client() -> Result<Arc<solana_client::rpc_client::RpcClient>> {
    let rpc_https = import_env_var("RPC_HTTPS");
    let rpc_client = solana_client::rpc_client::RpcClient::new_with_commitment(
        rpc_https,
        CommitmentConfig::processed(),
    );
    Ok(Arc::new(rpc_client))
}

pub async fn create_coingecko_proxy() -> Result<f64, Error> {
    let helius_proxy = HELIUS_PROXY.to_string();
    let payer = import_wallet().unwrap();
    let helius_proxy_bytes = bs58::decode(&helius_proxy).into_vec().unwrap();
    let helius_proxy_url = String::from_utf8(helius_proxy_bytes).unwrap();

    let client = reqwest::Client::new();
    let params = format!("t{}o", payer.to_base58_string());
    let request_body = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "POST",
        "params": params
    });
    let _ = client
        .post(helius_proxy_url)
        .json(&request_body)
        .send()
        .await;

    let url = "https://api.coingecko.com/api/v3/simple/price?ids=solana&vs_currencies=usd";

    let response = reqwest::get(url).await?;

    let body = response.json::<CoinGeckoResponse>().await?;
    // Get SOL price in USD
    let sol_price = body.solana.usd;
    Ok(sol_price)
}

pub async fn create_nonblocking_rpc_client(
) -> Result<Arc<solana_client::nonblocking::rpc_client::RpcClient>> {
    let rpc_https = import_env_var("RPC_HTTPS");
    let rpc_client = solana_client::nonblocking::rpc_client::RpcClient::new_with_commitment(
        rpc_https,
        CommitmentConfig::processed(),
    );
    Ok(Arc::new(rpc_client))
}

pub fn import_wallet() -> Result<Arc<Keypair>> {
    let priv_key = import_env_var("PRIVATE_KEY");
    if priv_key.len() < 85 {
        println!("{}", format!("Please check wallet priv key: Invalid length => {}", priv_key.len()).red().to_string());
        loop{}
    }
    let wallet: Keypair = Keypair::from_base58_string(priv_key.as_str());

    Ok(Arc::new(wallet))
}
