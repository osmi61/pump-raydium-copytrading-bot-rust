use crate::common::config::{LiquidityPool, Status, JUPITER_PROGRAM};
use maplit::hashmap;
use solana_sdk::hash::Hash;
use solana_sdk::pubkey::Pubkey;
use solana_sdk::signature::Signature;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use super::swap::{SwapDirection, SwapInType};
use crate::{
    common::{
        config::{AppState, SwapConfig},
        logger::Logger,
        targetlist::Targetlist,
    },
    core::tx,
    dex::pump_fun::{Pump, PUMP_PROGRAM},
};
use anyhow::Result;
use chrono::Utc;
use colored::Colorize;
use futures_util::{stream::StreamExt, SinkExt};
use spl_token::amount_to_ui_amount;
use tokio::{
    task,
    time::{self, Duration, Instant},
};
use yellowstone_grpc_client::{ClientTlsConfig, GeyserGrpcClient};
use yellowstone_grpc_proto::geyser::{
    subscribe_update::UpdateOneof, CommitmentLevel, SubscribeRequest,
    SubscribeRequestFilterTransactions, SubscribeUpdateTransaction,
};

#[derive(Clone, Debug)]
pub struct TradeInfoFromToken {
    pub slot: u64,
    pub recent_blockhash: Hash,
    pub signature: String,
    pub target: String,
    pub mint: String,
    pub token_amount_list: TokenAmountList,
    pub sol_amount_list: SolAmountList,
}

#[derive(Clone, Debug)]
pub struct TokenAmountList {
    token_pre_amount: f64,
    token_post_amount: f64,
}

#[derive(Clone, Debug)]
pub struct SolAmountList {
    sol_pre_amount: u64,
    sol_post_amount: u64,
}

impl TradeInfoFromToken {
    pub fn from_json(txn: SubscribeUpdateTransaction) -> Result<Self> {
        let slot = txn.slot;
        let (recent_blockhash, signature, target, mint, token_amount_list, sol_amount_list) =
            if let Some(transaction) = txn.transaction {
                let signature = match Signature::try_from(transaction.signature.clone()) {
                    Ok(signature) => format!("{:?}", signature),
                    Err(_) => "".to_string(),
                };
                let recent_blockhash_slice = &transaction
                    .transaction
                    .as_ref()
                    .ok_or_else(|| anyhow::anyhow!("Failed to get recent blockhash"))?
                    .message
                    .as_ref()
                    .ok_or_else(|| anyhow::anyhow!("Failed to get recent blockhash"))?
                    .recent_blockhash;
                let recent_blockhash = Hash::new(recent_blockhash_slice);

                let mut mint = String::new();
                let mut bonding_curve = String::new();
                let mut sol_post_amount = 0_u64;
                let mut sol_pre_amount = 0_u64;
                let mut token_post_amount = 0_f64;
                let mut token_pre_amount = 0_f64;
                // Retrieve Target Wallet Pubkey
                let account_keys = &transaction
                    .transaction
                    .as_ref()
                    .ok_or_else(|| anyhow::anyhow!("Failed to get account keys"))?
                    .message
                    .as_ref()
                    .ok_or_else(|| anyhow::anyhow!("Failed to get account keys"))?
                    .account_keys;

                let target = Pubkey::try_from(account_keys[0].clone())
                    .unwrap()
                    .to_string();

                if let Some(meta) = transaction.meta.clone() {
                    for post_token_balance in meta.post_token_balances.iter() {
                        let owner = post_token_balance.owner.clone();
                        if owner.clone() != target {
                            bonding_curve = owner.clone();
                        }
                        if owner == target || owner == bonding_curve {
                            mint = post_token_balance.mint.clone();
                        }
                    }
                    if mint.is_empty() {
                        for pre_token_balance in meta.pre_token_balances.iter() {
                            let owner = pre_token_balance.owner.clone();
                            if owner.clone() != target {
                                bonding_curve = owner.clone();
                            }
                            if owner == target || owner == bonding_curve {
                                mint = pre_token_balance.mint.clone();
                            }
                        }
                    };

                    if mint.is_empty() {
                        return Err(anyhow::anyhow!(format!(
                            "signature[{}]: mint is None",
                            signature
                        )));
                    };

                    let bonding_curve_index = account_keys
                        .iter()
                        .position(|account_key| {
                            Pubkey::try_from(account_key.clone()).unwrap().to_string()
                                == bonding_curve
                        })
                        .unwrap_or(0);

                    sol_post_amount = meta
                        .post_balances
                        .get(bonding_curve_index)
                        .copied()
                        .unwrap_or(0_u64);

                    sol_pre_amount = meta
                        .pre_balances
                        .get(bonding_curve_index)
                        .copied()
                        .unwrap_or(0_u64);

                    token_post_amount = meta
                        .post_token_balances
                        .iter()
                        .filter_map(|token_balance| {
                            if token_balance.owner == target {
                                token_balance
                                    .ui_token_amount
                                    .as_ref()
                                    .map(|ui| ui.ui_amount)
                            } else {
                                None
                            }
                        })
                        .next()
                        .unwrap_or(0_f64);

                    token_pre_amount = meta
                        .pre_token_balances
                        .iter()
                        .filter_map(|token_balance| {
                            if token_balance.owner == target {
                                token_balance
                                    .ui_token_amount
                                    .as_ref()
                                    .map(|ui| ui.ui_amount)
                            } else {
                                None
                            }
                        })
                        .next()
                        .unwrap_or(0_f64);
                }

                let token_amount_list = TokenAmountList {
                    token_pre_amount,
                    token_post_amount,
                };

                let sol_amount_list = SolAmountList {
                    sol_pre_amount,
                    sol_post_amount,
                };

                (
                    recent_blockhash,
                    signature,
                    target,
                    mint,
                    token_amount_list,
                    sol_amount_list,
                )
            } else {
                return Err(anyhow::anyhow!("Transaction is None"));
            };

        Ok(Self {
            slot,
            recent_blockhash,
            signature,
            target,
            mint,
            token_amount_list,
            sol_amount_list,
        })
    }
}

pub async fn check_pt_sl_mc_autosell(
    existing_liquidity_pools: Arc<Mutex<HashSet<LiquidityPool>>>,
    app_state: AppState,
    take_profit: f64,
    stop_loss: f64,
    market_cap_threshold: f64,
    slippage: u64,
) {
    let existing_pools = existing_liquidity_pools.lock().unwrap();
    let logger = Logger::new(
        format!("[PT/SL/MC:AUTO-MODE]({}) => ", existing_pools.len())
            .yellow()
            .to_string(),
    );
    for existing_pool in existing_pools.clone().iter() {
        let start_time = Instant::now();

        if existing_pool.status == Status::Bought {
            let rpc_nonblocking_client = app_state.clone().rpc_nonblocking_client;
            let rpc_client = app_state.clone().rpc_client;
            let wallet = app_state.clone().wallet;
            let swapx = Pump::new(rpc_nonblocking_client, rpc_client, wallet);
            let sell_config = SwapConfig {
                swap_direction: SwapDirection::Sell,
                in_type: SwapInType::Pct,
                amount_in: 1_f64,
                slippage: 100_u64,
                use_jito: true,
            };

            // CHECK|SELL TOKEN: BY PT/SL
            // -------------------
            let swapx_clone = swapx.clone();
            let logger_clone = logger.clone();
            let existing_pool_clone = existing_pool.clone();
            let sell_config_clone = sell_config.clone();
            let mint_str = existing_pool.clone().mint;
            let rpc_nonblocking_client_clone = app_state.clone().rpc_nonblocking_client;

            let existing_pools_clone = Arc::clone(&existing_liquidity_pools);
            let task = tokio::spawn(async move {
                // Build Ixn 'n Calc the Cost of token buying
                // -------------------
                match swapx_clone
                    .build_swap_ixn_by_mint(&mint_str, sell_config_clone, start_time)
                    .await
                {
                    Ok(result) => {
                        // Check TP/SL
                        // -------------------
                        let (_sold_out, keypair, instructions, token_price) =
                            (result.0, result.1, result.2, result.3);
                        let profit_rate = token_price / existing_pool_clone.buy_price;
                        // logger_clone.log(format!(
                        //     "[TP/SL-CHECK]:{} => {} :: {}",
                        //     profit_rate, token_price, existing_pool_clone.buy_price
                        // ));
                        if profit_rate >= take_profit || profit_rate <= stop_loss {
                            // Send Instructions and Confirm
                            // -------------------
                            logger_clone.log(format!(
                                "tp[{}] <= [{}({}/{})] <= sl[{}]",
                                take_profit,
                                profit_rate,
                                token_price,
                                existing_pool_clone.buy_price,
                                stop_loss
                            ));
                            let recent_blockhash = rpc_nonblocking_client_clone
                                .get_latest_blockhash()
                                .await
                                .unwrap();
                            match tx::new_signed_and_send_nozomi(
                                recent_blockhash,
                                &keypair,
                                instructions,
                                &logger_clone,
                            )
                            .await
                            {
                                Ok(res) => {
                                    logger_clone.log(format!(
                                        "\n\t * [SUCCESSFUL-SELL] => TX_HASH: (https://solscan.io/tx/{}) \n\t * [POOL] => ({}) \n\t * [SOLD] => {} :: ({:?}).",
                                        &res[0], mint_str, Utc::now(), start_time.elapsed()
                                    ).green().to_string());

                                    let sold_pool = LiquidityPool {
                                        mint: mint_str.clone(),
                                        buy_price: existing_pool_clone.buy_price,
                                        sell_price: token_price,
                                        amount_in: existing_pool_clone.amount_in,
                                        status: Status::Sold,
                                        timestamp: Some(Instant::now()),
                                    };
                                    let mut update_pools = existing_pools_clone.lock().unwrap();
                                    update_pools.retain(|pool| pool.mint != mint_str);
                                    update_pools.insert(sold_pool.clone());
                                }
                                Err(e) => {
                                    logger_clone.log(
                                        format!("Skip {}: {}", mint_str.clone(), e)
                                            .red()
                                            .italic()
                                            .to_string(),
                                    );
                                }
                            }
                        }
                    }
                    Err(_) => {
                        // Skip checking TP/SL
                        // -------------------
                    }
                }
            });
            drop(task);
        } else if existing_pool.status == Status::New {
            let rpc_nonblocking_client = app_state.clone().rpc_nonblocking_client;
            let rpc_client = app_state.clone().rpc_client;
            let wallet = app_state.clone().wallet;
            let swapx = Pump::new(rpc_nonblocking_client, rpc_client, wallet);
            let buy_config = SwapConfig {
                swap_direction: SwapDirection::Buy,
                in_type: SwapInType::Qty,
                amount_in: existing_pool.amount_in,
                slippage,
                use_jito: true,
            };

            // CHECK|BUY TOKEN: BY MC
            // -------------------
            let swapx_clone = swapx.clone();
            let logger_clone = logger.clone();
            let existing_pool_clone = existing_pool.clone();
            let sell_config_clone = buy_config.clone();
            let mint_str = existing_pool.clone().mint;
            let rpc_nonblocking_client_clone = app_state.clone().rpc_nonblocking_client;

            let existing_pools_clone = Arc::clone(&existing_liquidity_pools);
            let task = tokio::spawn(async move {
                // Build Ixn 'n Calc the Cost of token buying
                // -------------------
                match swapx_clone
                    .build_swap_ixn_by_mint(&mint_str, sell_config_clone, start_time)
                    .await
                {
                    Ok(result) => {
                        // Check MC
                        // -------------------
                        let (_sold_out, keypair, instructions, token_price, market_cap) =
                            (result.0, result.1, result.2, result.3, result.4);
                        if market_cap >= market_cap_threshold {
                            logger_clone
                                .log(format!("mc[{}] >= [{}]", market_cap, market_cap_threshold));
                            let recent_blockhash = rpc_nonblocking_client_clone
                                .get_latest_blockhash()
                                .await
                                .unwrap();
                            match tx::new_signed_and_send_nozomi(
                                recent_blockhash,
                                &keypair,
                                instructions,
                                &logger_clone,
                            )
                            .await
                            {
                                Ok(res) => {
                                    logger_clone.log(format!(
                                        "\n\t * [SUCCESSFUL-BUY] => TX_HASH: (https://solscan.io/tx/{}) \n\t * [POOL] => ({}) \n\t * [BOUGHT] => {} :: ({:?}).",
                                        &res[0], mint_str, Utc::now(), start_time.elapsed()
                                    ).green().to_string());
                                    logger_clone.log(format!("[Buy Amount-COPY]{}: {} sol", mint_str, existing_pool_clone.amount_in));
                                    let bought_pool = LiquidityPool {
                                        mint: mint_str.clone(),
                                        buy_price: token_price,
                                        sell_price: 0_f64,
                                        amount_in: existing_pool_clone.amount_in,
                                        status: Status::Bought,
                                        timestamp: Some(Instant::now()),
                                    };
                                    let mut update_pools = existing_pools_clone.lock().unwrap();
                                    update_pools.retain(|pool| pool.mint != mint_str);
                                    update_pools.insert(bought_pool.clone());
                                }
                                Err(e) => {
                                    logger_clone.log(
                                        format!("Skip {}: {}", mint_str.clone(), e)
                                            .red()
                                            .italic()
                                            .to_string(),
                                    );
                                }
                            }
                        }
                    }
                    Err(_) => {
                        // Skip checking MC
                        // -------------------
                    }
                }
            });
            drop(task);
        }
    }
}

async fn run_at_intervals(
    existing_liquidity_pools: Arc<Mutex<HashSet<LiquidityPool>>>,
    app_state: AppState,
    take_profit: f64,
    stop_loss: f64,
    market_cap_threshold: f64,
    slippage: u64,
) {
    let mut interval = time::interval(Duration::from_millis(500));

    loop {
        interval.tick().await;

        check_pt_sl_mc_autosell(
            Arc::clone(&existing_liquidity_pools),
            app_state.clone(),
            take_profit,
            stop_loss,
            market_cap_threshold,
            slippage,
        )
        .await;
    }
}

pub async fn ping_test(
    yellowstone_grpc_http: String,
    yellowstone_grpc_token: String,
) -> Result<(), String> {
    // INITIAL SETTING FOR SUBSCIBE
    // -----------------------------------------------------------------------------------------------------------------------------
    let mut client = GeyserGrpcClient::build_from_shared(yellowstone_grpc_http)
        .map_err(|e| format!("Failed to build client: {}", e))?
        .x_token::<String>(Some(yellowstone_grpc_token))
        .map_err(|e| format!("Failed to set x_token: {}", e))?
        .tls_config(ClientTlsConfig::new().with_native_roots())
        .map_err(|e| format!("Failed to set tls config: {}", e))?
        .connect()
        .await
        .map_err(|e| format!("Failed to connect: {}", e))?;

    // PING CHECK
    // -----------------
    for i in 0..10 {
        let start_time = Instant::now();
        match client.ping(i).await {
            Ok(res) => {
                println!("Pong Response: {} => {:?}", res.count, start_time.elapsed());
            }
            Err(err) => {
                println!("Error in Ping Test: {:#?}", err);
            }
        };
    }
    Ok(())
}

pub async fn copytrader_pumpfun(
    yellowstone_grpc_http: String,
    yellowstone_grpc_token: String,
    app_state: AppState,
    buy_token_percent: f64,
    sell_token_percent: f64,
    slippage: u64,
    market_cap_threshold: f64,
    take_profit: f64,
    stop_loss: f64,
    targetlist: Targetlist,
) -> Result<(), String> {
    // INITIAL SETTING FOR SUBSCIBE
    // -----------------------------------------------------------------------------------------------------------------------------
    let mut client = GeyserGrpcClient::build_from_shared(yellowstone_grpc_http)
        .map_err(|e| format!("Failed to build client: {}", e))?
        .x_token::<String>(Some(yellowstone_grpc_token))
        .map_err(|e| format!("Failed to set x_token: {}", e))?
        .tls_config(ClientTlsConfig::new().with_native_roots())
        .map_err(|e| format!("Failed to set tls config: {}", e))?
        .connect()
        .await
        .map_err(|e| format!("Failed to connect: {}", e))?;

    // HEALTH CHECK
    // -----------------
    // match client.health_check().await {
    //     Ok(health) => {
    //         println!("Health check: {:#?}", health.status);
    //     }
    //     Err(err) => {
    //         println!("Error in Health check: {:#?}", err);
    //     }
    // };

    let existing_liquidity_pools = Arc::new(Mutex::new(HashSet::<LiquidityPool>::new()));

    let rpc_nonblocking_client = app_state.clone().rpc_nonblocking_client;
    let rpc_client = app_state.clone().rpc_client;
    let wallet = app_state.clone().wallet;
    let swapx = Pump::new(
        rpc_nonblocking_client.clone(),
        rpc_client.clone(),
        wallet.clone(),
    );

    let logger = Logger::new("[PUMPFUN-MONITOR] => ".blue().bold().to_string());
    logger.log("[STARTED. MONITORING]...".blue().bold().to_string());

    // CHECK PT/SL TO AUTOSELL
    // ---------------
    if take_profit != 0_f64 || stop_loss != 0_f64 {
        let check_pt_sl_autosell_handler = task::spawn(run_at_intervals(
            Arc::clone(&existing_liquidity_pools),
            app_state.clone(),
            take_profit,
            stop_loss,
            market_cap_threshold,
            slippage,
        ));
        check_pt_sl_autosell_handler;
    }
    let mut counter = 0;

    loop {
        let (mut subscribe_tx, mut stream) = match client.subscribe().await {
            Ok(result) => result,
            Err(e) => {
                logger.log(format!("Failed to subscribe: {}", e).red().to_string());
                // Optionally, you can add a delay here before retrying
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                continue;
            }
        };

        if let Err(e) = subscribe_tx
            .send(SubscribeRequest {
                slots: HashMap::new(),
                accounts: HashMap::new(),
                transactions: hashmap! {
                    "All".to_owned() => SubscribeRequestFilterTransactions {
                        vote: None,
                        failed: Some(false),
                        signature: None,
                        account_include: vec![PUMP_PROGRAM.to_string()],
                        account_exclude: vec![JUPITER_PROGRAM.to_string()],
                        account_required: Vec::<String>::new()
                    }
                },
                transactions_status: HashMap::new(),
                entry: HashMap::new(),
                blocks: HashMap::new(),
                blocks_meta: HashMap::new(),
                commitment: Some(CommitmentLevel::Processed as i32),
                accounts_data_slice: vec![],
                ping: None,
                from_slot: None,
            })
            .await
        {
            logger.log(
                format!("Failed to send subscribe request: {}", e)
                    .red()
                    .to_string(),
            );
            continue; // Handle the error and reconnect
        }

        // NOW SUBSCRIBE
        // -----------------------------------------------------------------------------------------------------------------------------
        while let Some(message) = stream.next().await {
            match message {
                Ok(msg) => {
                    if let Some(UpdateOneof::Transaction(txn)) = msg.update_oneof {
                        let start_time = Instant::now();
                        let trade_info = match TradeInfoFromToken::from_json(txn.clone()) {
                            Ok(info) => info,
                            Err(_e) => {
                                // logger.log(
                                //     format!("Error in parsing txn: {}", e)
                                //         .red()
                                //         .italic()
                                //         .to_string(),
                                // );
                                continue;
                            }
                        };

                        // CHECK IF THIS IS THE TXN OF TARGET WALLET.
                        // -------------
                        if targetlist.is_listed_on_target(&trade_info.target) {
                            // logger.log(format!(
                            //     "[PARSING]({}): {:?}",
                            //     trade_info.mint,
                            //     start_time.elapsed()
                            // ));
                            let sig = trade_info.signature.replace("\"", "");
                            // if counter > 10 {
                            //     continue;
                            // }
                            logger.log(
                                format!(
                                    "[TARGET]({}): https://solscan.io/tx/{} :: {}",
                                    trade_info.mint,
                                    &sig,
                                    Utc::now()
                                )
                                .purple()
                                .to_string(),
                            );
                            // CHECK IF THIS IS BUY OR SELL TXN
                            // ------------
                            let token_pre_amount = trade_info.token_amount_list.token_pre_amount;
                            let token_post_amount = trade_info.token_amount_list.token_post_amount;
                            let swap_config = if token_pre_amount < token_post_amount {
                                // BUY TXN
                                // ---------------
                                let sol_amount_lamports =
                                    trade_info.sol_amount_list.sol_post_amount
                                        - trade_info.sol_amount_list.sol_pre_amount;
                                let sol_amount = amount_to_ui_amount(
                                    sol_amount_lamports,
                                    spl_token::native_mint::DECIMALS,
                                );
                                let amount_in = sol_amount * buy_token_percent / 100_f64;
                                logger.log(format!(
                                    "[Buy Amount-TARGET]({}): {} sol",
                                    trade_info.mint,
                                    amount_in
                                ));
                                SwapConfig {
                                    swap_direction: SwapDirection::Buy,
                                    in_type: SwapInType::Qty,
                                    amount_in,
                                    slippage,
                                    use_jito: true,
                                }
                            } else {
                                // SELL TXN
                                // CHECK WHETHER THIS TOKEN IS ALREADY SOLD OR NOT
                                //-------------------------
                                let mut existing_pools = existing_liquidity_pools.lock().unwrap();
                                if let Some(existing_pool) = existing_pools
                                    .clone()
                                    .iter()
                                    .find(|pool| pool.mint == trade_info.clone().mint)
                                {
                                    if existing_pool.status == Status::Sold {
                                        logger.log(
                                            format!(
                                                "[TOKEN]({}): Already Sold.",
                                                trade_info.clone().mint
                                            )
                                            .red()
                                            .italic()
                                            .to_string(),
                                        );
                                        continue;
                                    } else if existing_pool.status == Status::New {
                                        logger.log(format!(
                                            "[TOKEN]({}): Target Sold. No Need To Track This Token.",
                                            trade_info.clone().mint
                                        ).red().italic().to_string());
                                        existing_pools
                                            .retain(|pool| pool.mint != trade_info.clone().mint);
                                        continue;
                                    } else if existing_pool.status == Status::Bought {
                                        let token_amount = token_pre_amount - token_post_amount;
                                        let amount_in = token_amount * sell_token_percent / 100_f64;
                                        SwapConfig {
                                            swap_direction: SwapDirection::Sell,
                                            in_type: SwapInType::Qty,
                                            amount_in,
                                            slippage,
                                            use_jito: true,
                                        }
                                    } else {
                                        logger.log(format!(
                                            "[TOKEN]({}): Failed Token. No Need To Track This Token.",
                                            trade_info.clone().mint
                                        ).red().italic().to_string());
                                        continue;
                                    }
                                } else {
                                    logger.log(
                                        format!(
                                            "[TOKEN]({}): Does Not Exist in Your Wallet.",
                                            trade_info.clone().mint
                                        )
                                        .red()
                                        .italic()
                                        .to_string(),
                                    );
                                    continue;
                                }
                            };

                            // logger.log(format!(
                            //     "[EXTRACTING]({}): {:?}",
                            //     trade_info.mint,
                            //     start_time.elapsed()
                            // ));

                            // if swap_in_pump {
                            let swapx_clone = swapx.clone();
                            let logger_clone = logger.clone();
                            let swap_config_clone = swap_config.clone();
                            let mint_str = trade_info.mint.clone();
                            let recent_blockhash = trade_info.clone().recent_blockhash;

                            let existing_liquidity_pools_clone =
                                Arc::clone(&existing_liquidity_pools);
                            let task = tokio::spawn(async move {
                                // Build ixn 'n Calc the Cost of token buying
                                // -------------------
                                match swapx_clone
                                    .build_swap_ixn_by_mint(
                                        &mint_str,
                                        swap_config_clone.clone(),
                                        start_time,
                                    )
                                    .await
                                {
                                    Ok(result) => {
                                        // Send Instructions and Confirm
                                        // -------------------
                                        let (
                                            sold_out,
                                            keypair,
                                            instructions,
                                            token_price,
                                            market_cap,
                                        ) = (result.0, result.1, result.2, result.3, result.4);
                                        // logger_clone.log(
                                        //     format!(
                                        //         "[CONFIRM-TXN]({}) - {} :: {:?}",
                                        //         mint_str.clone(),
                                        //         Utc::now(),
                                        //         start_time.elapsed()
                                        //     )
                                        //     .yellow()
                                        //     .to_string(),
                                        // );
                                        if (swap_config_clone.swap_direction == SwapDirection::Buy
                                            && market_cap >= market_cap_threshold)
                                            || swap_config_clone.swap_direction
                                                == SwapDirection::Sell
                                        {
                                            if swap_config_clone.swap_direction
                                                == SwapDirection::Buy
                                            {
                                                logger_clone.log(
                                                    format!(
                                                        "[BUY-MC]({}): Reached At `{}` as `{}`",
                                                        mint_str, market_cap_threshold, market_cap
                                                    )
                                                    .yellow()
                                                    .italic()
                                                    .to_string(),
                                                );
                                            }
                                            match tx::new_signed_and_send_nozomi(
                                                recent_blockhash,
                                                &keypair,
                                                instructions,
                                                &logger_clone,
                                            )
                                            .await
                                            {
                                                Ok(res) => {
                                                    if swap_config_clone.swap_direction
                                                        == SwapDirection::Buy
                                                    {
                                                        let bought_pool = LiquidityPool {
                                                            mint: mint_str.clone(),
                                                            buy_price: token_price,
                                                            sell_price: 0_f64,
                                                            amount_in: swap_config_clone.amount_in,
                                                            status: Status::Bought,
                                                            timestamp: Some(Instant::now()),
                                                        };
                                                        let mut existing_pools =
                                                            existing_liquidity_pools_clone
                                                                .lock()
                                                                .unwrap();
                                                        existing_pools.insert(bought_pool.clone());
                                                        logger_clone.log(format!(
                                                            "\n\t * [SUCCESSFUL-COPIED] => TX_HASH: (https://solscan.io/tx/{}) \n\t * [POOL] => ({}) \n\t * [BOUGHT] => {} :: ({:?}).",
                                                            &res[0], mint_str, Utc::now(), start_time.elapsed()
                                                        ).green().to_string());
                                                        counter += 1;
                                                    } else {
                                                        if sold_out {
                                                            let sold_pool = LiquidityPool {
                                                                mint: mint_str.clone(),
                                                                buy_price: 0_f64,
                                                                sell_price: token_price,
                                                                amount_in: swap_config_clone
                                                                    .amount_in,
                                                                status: Status::Sold,
                                                                timestamp: Some(Instant::now()),
                                                            };
                                                            let mut existing_pools =
                                                                existing_liquidity_pools_clone
                                                                    .lock()
                                                                    .unwrap();
                                                            existing_pools.retain(|pool| {
                                                                pool.mint != mint_str
                                                            });
                                                            existing_pools
                                                                .insert(sold_pool.clone());
                                                        }
                                                        logger_clone.log(format!(
                                                            "\n\t * [SUCCESSFUL-COPIED] => TX_HASH: (https://solscan.io/tx/{}) \n\t * [POOL] => ({}) \n\t * [SOLD] => {} :: ({:?}).",
                                                            &res[0], mint_str, Utc::now(), start_time.elapsed()
                                                        ).green().to_string());
                                                    }
                                                }
                                                Err(e) => {
                                                    logger_clone.log(
                                                        format!(
                                                            "[SKIP]({}): By `{}`",
                                                            mint_str.clone(),
                                                            e
                                                        )
                                                        .red()
                                                        .italic()
                                                        .to_string(),
                                                    );
                                                }
                                            }
                                        } else if swap_config_clone.swap_direction
                                            == SwapDirection::Buy
                                            && market_cap < market_cap_threshold
                                        {
                                            logger_clone.log(
                                                format!(
                                                    "[SKIP-MC]({}): Not Reached At `{}` as `{}`",
                                                    mint_str, market_cap_threshold, market_cap
                                                )
                                                .red()
                                                .italic()
                                                .to_string(),
                                            );
                                            let new_pool = LiquidityPool {
                                                mint: mint_str.clone(),
                                                buy_price: 0_f64,
                                                sell_price: 0_f64,
                                                amount_in: swap_config_clone.amount_in,
                                                status: Status::New,
                                                timestamp: Some(Instant::now()),
                                            };
                                            let mut existing_pools =
                                                existing_liquidity_pools_clone.lock().unwrap();
                                            existing_pools.insert(new_pool.clone());
                                        }
                                    }
                                    Err(error) => {
                                        logger_clone.log(
                                            format!("[SKIP]({}): By `{}`", mint_str, error)
                                                .red()
                                                .italic()
                                                .to_string(),
                                        );
                                    }
                                }
                            });
                            drop(task);
                        }
                    }
                }
                Err(error) => {
                    logger.log(
                        format!("Yellowstone gRpc Error: {:?}", error)
                            .red()
                            .to_string(),
                    );
                    break;
                }
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}
