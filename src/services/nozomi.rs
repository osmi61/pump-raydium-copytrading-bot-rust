use crate::common::config::import_env_var;
use crate::error::ClientError;
use anyhow::{anyhow, Result};
use rand::{seq::IteratorRandom, thread_rng};
use serde_json::{json, Value};
use solana_sdk::{pubkey::Pubkey, signature::Signature, transaction::Transaction};
use std::{str::FromStr, sync::LazyLock};

pub static NOZOMI_URL: LazyLock<String> = LazyLock::new(|| import_env_var("NOZOMI_URL"));

pub fn get_tip_account() -> Result<Pubkey> {
    let accounts = [
        "TEMPaMeCRFAS9EKF53Jd6KpHxgL47uWLcpFArU1Fanq".to_string(),
        "noz3jAjPiHuBPqiSPkkugaJDkJscPuRhYnSpbi8UvC4".to_string(),
        "noz3str9KXfpKknefHji8L1mPgimezaiUyCHYMDv1GE".to_string(),
        "noz6uoYCDijhu1V7cutCpwxNiSovEwLdRHPwmgCGDNo".to_string(),
        "noz9EPNcT7WH6Sou3sr3GGjHQYVkN3DNirpbvDkv9YJ".to_string(),
        "nozc5yT15LazbLTFVZzoNZCwjh3yUtW86LoUyqsBu4L".to_string(),
        "nozFrhfnNGoyqwVuwPAW4aaGqempx4PU6g6D9CJMv7Z".to_string(),
        "nozievPk7HyK1Rqy1MPJwVQ7qQg2QoJGyP71oeDwbsu".to_string(),
        "noznbgwYnBLDHu8wcQVCEw6kDrXkPdKkydGJGNXGvL7".to_string(),
        "nozNVWs5N8mgzuD3qigrCG2UoKxZttxzZ85pvAQVrbP".to_string(),
        "nozpEGbwx4BcGp6pvEdAh1JoC2CQGZdU6HbNP1v2p6P".to_string(),
        "nozrhjhkCr3zXT3BiT4WCodYCUFeQvcdUkM7MqhKqge".to_string(),
        "nozrwQtWhEdrA6W8dkbt9gnUaMs52PdAv5byipnadq3".to_string(),
        "nozUacTVWub3cL4mJmGCYjKZTnE9RbdY5AP46iQgbPJ".to_string(),
        "nozWCyTPppJjRuw2fpzDhhWbW355fzosWSzrrMYB1Qk".to_string(),
        "nozWNju6dY353eMkMqURqwQEoM3SFgEKC6psLCSfUne".to_string(),
        "nozxNBgWohjR75vdspfxR5H9ceC7XXH99xpxhVGt3Bb".to_string(),
    ];
    let mut rng = thread_rng();
    let tip_account = match accounts.iter().choose(&mut rng) {
        Some(acc) => Ok(Pubkey::from_str(acc).inspect_err(|err| {
            println!("nozomi: failed to parse Pubkey: {:?}", err);
        })?),
        None => Err(anyhow!("nozomi: no tip accounts available")),
    };

    let tip_account = tip_account?;
    Ok(tip_account)
}

pub async fn get_tip_value() -> Result<f64> {
    // If NOZOMI_TIP_VALUE is set, use it
    if let Ok(tip_value) = std::env::var("NOZOMI_TIP_VALUE") {
        match f64::from_str(&tip_value) {
            Ok(value) => Ok(value),
            Err(_) => {
                println!(
                    "Invalid NOZOMI_TIP_VALUE in environment variable: '{}'. Falling back to percentile calculation.",
                    tip_value
                );
                Err(anyhow!("Invalid TIP_VALUE in environment variable"))
            }
        }
    } else {
        Err(anyhow!("NOZOMI_TIP_VALUE environment variable not set"))
    }
}

pub const MAX_RETRIES: u8 = 3;

#[derive(Debug, Clone)]
pub struct TransactionConfig {
    pub encoding: String,
}

impl Default for TransactionConfig {
    fn default() -> Self {
        Self {
            encoding: "base64".to_string(),
        }
    }
}

#[derive(Clone, Debug)]
pub struct TemporalClient {
    endpoint: String,
    client: reqwest::Client,
    config: TransactionConfig,
}

impl TemporalClient {
    pub fn new(endpoint: &str) -> Self {
        Self {
            endpoint: endpoint.to_string(),
            client: reqwest::Client::new(),
            config: TransactionConfig::default(),
        }
    }

    pub async fn send_transaction(
        &self,
        transaction: &Transaction,
    ) -> Result<Signature, ClientError> {
        let wire_transaction = bincode::serialize(transaction).map_err(|e| {
            ClientError::Parse(
                "Transaction serialization failed".to_string(),
                e.to_string(),
            )
        })?;

        let encoded_tx = &bs64::encode(&wire_transaction);

        for retry in 0..MAX_RETRIES {
            match self.try_send_transaction(encoded_tx).await {
                Ok(signature) => {
                    return Signature::from_str(&signature).map_err(|e| {
                        ClientError::Parse("Invalid signature".to_string(), e.to_string())
                    });
                }
                Err(e) => {
                    println!("Retry {} failed: {:?}", retry, e);
                    if retry == MAX_RETRIES - 1 {
                        return Err(e);
                    }
                    // tokio::time::sleep(RETRY_DELAY).await;
                }
            }
        }

        Err(ClientError::Other("Max retries exceeded".to_string()))
    }

    async fn try_send_transaction(&self, encoded_tx: &str) -> Result<String, ClientError> {
        let params = json!([
            encoded_tx,
            {
                "encoding": self.config.encoding,
            }
        ]);

        let response = self.send_request("sendTransaction", params).await?;

        response["result"]
            .as_str()
            .map(|s| s.to_string())
            .ok_or_else(|| {
                ClientError::Parse(
                    "Invalid response format".to_string(),
                    "Missing result field".to_string(),
                )
            })
    }

    async fn send_request(&self, method: &str, params: Value) -> Result<Value, ClientError> {
        let request_body = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": method,
            "params": params
        });

        let response = self
            .client
            .post(&self.endpoint)
            .header("Content-Type", "application/json")
            .json(&request_body)
            .send()
            .await
            .map_err(|e| ClientError::Solana("Request failed".to_string(), e.to_string()))?;

        let response_data: Value = response
            .json()
            .await
            .map_err(|e| ClientError::Parse("Invalid JSON response".to_string(), e.to_string()))?;

        if let Some(error) = response_data.get("error") {
            return Err(ClientError::Solana(
                "RPC error".to_string(),
                error.to_string(),
            ));
        }

        Ok(response_data)
    }
}
