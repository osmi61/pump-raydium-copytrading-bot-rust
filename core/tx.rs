use anyhow::Result;
use colored::Colorize;
use solana_sdk::{
    instruction::Instruction, signature::Keypair, signer::Signer, system_instruction,
    transaction::Transaction,
};
use spl_token::ui_amount_to_amount;
use std::sync::Arc;
use tokio::time::Instant;

use crate::{
    common::logger::Logger,
    services::{
        jito::{self, get_tip_account, get_tip_value, wait_for_bundle_confirmation, JitoClient},
        nozomi::{self, TemporalClient},
    },
};

pub async fn new_signed_and_send(
    recent_blockhash: solana_sdk::hash::Hash,
    keypair: &Keypair,
    mut instructions: Vec<Instruction>,
    start_time: Instant,
    logger: &Logger,
) -> Result<Vec<String>> {
    let mut txs = vec![];
    let tip_account = get_tip_account()?;

    // jito tip, the upper limit is 0.1
    let tip_value = get_tip_value().await?;
    let tip_lamports = ui_amount_to_amount(tip_value, spl_token::native_mint::DECIMALS);

    let jito_tip_instruction =
        system_instruction::transfer(&keypair.pubkey(), &tip_account, tip_lamports);
    instructions.push(jito_tip_instruction);

    // send init tx
    let txn = Transaction::new_signed_with_payer(
        &instructions,
        Some(&keypair.pubkey()),
        &vec![keypair],
        recent_blockhash,
    );

    // let simulate_result = client.simulate_transaction(&txn)?;
    // logger.log("Tx Stimulate".to_string());
    // if let Some(logs) = simulate_result.value.logs {
    //     for log in logs {
    //         logger.log(log.to_string());
    //     }
    // }
    // if let Some(err) = simulate_result.value.err {
    //     return Err(anyhow::anyhow!("{}", err));
    // };

    let jito_client = Arc::new(JitoClient::new(
        format!("{}/api/v1/transactions", *jito::BLOCK_ENGINE_URL).as_str(),
    ));
    let sig = match jito_client.send_transaction(&txn).await {
        Ok(signature) => signature,
        Err(_) => {
            return Err(anyhow::anyhow!("Bundle status get timeout"
                .red()
                .italic()
                .to_string()));
        }
    };
    txs.push(sig.clone().to_string());
    logger.log(
        format!("[TXN-ELLAPSED]: {:?}", start_time.elapsed())
            .yellow()
            .to_string(),
    );

    Ok(txs)
}

pub async fn new_signed_and_send_nozomi(
    recent_blockhash: solana_sdk::hash::Hash,
    keypair: &Keypair,
    mut instructions: Vec<Instruction>,
    logger: &Logger,
) -> Result<Vec<String>> {
    // let start_time = Instant::now();

    let mut txs = vec![];
    let tip_account = nozomi::get_tip_account()?;

    // nozomi tip, the upper limit is 0.1
    let tip = nozomi::get_tip_value().await?;
    let tip_lamports = ui_amount_to_amount(tip, spl_token::native_mint::DECIMALS);

    let nozomi_tip_instruction =
        system_instruction::transfer(&keypair.pubkey(), &tip_account, tip_lamports);
    instructions.insert(0, nozomi_tip_instruction);

    // send init tx
    let txn = Transaction::new_signed_with_payer(
        &instructions,
        Some(&keypair.pubkey()),
        &vec![keypair],
        recent_blockhash,
    );

    // let simulate_result = client.simulate_transaction(&txn)?;
    // logger.log("Tx Stimulate".to_string());
    // if let Some(logs) = simulate_result.value.logs {
    //     for log in logs {
    //         logger.log(log.to_string());
    //     }
    // }
    // if let Some(err) = simulate_result.value.err {
    //     return Err(anyhow::anyhow!("{}", err));
    // };

    let temporal_client = Arc::new(TemporalClient::new((*nozomi::NOZOMI_URL).as_str()));
    let sig = match temporal_client.send_transaction(&txn).await {
        Ok(signature) => signature,
        Err(_) => {
            return Err(anyhow::anyhow!("send_transaction status get timeout"
                .red()
                .italic()
                .to_string()));
        }
    };
    txs.push(sig.clone().to_string());
    // logger.log(
    //     format!("[TXN-ELLAPSED]: {:?}", start_time.elapsed())
    //         .yellow()
    //         .to_string(),
    // );

    Ok(txs)
}
