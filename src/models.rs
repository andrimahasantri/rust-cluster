use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct Transaction {
    pub tx_id: String,
    pub user_id: u32,
    pub amount: u64,        // Dalam Rupiah
    pub payment_method: String,
    pub status: String,
    pub timestamp: String,
}

impl Transaction {
    pub fn determine_cluster(&self) -> &'static str {
        if self.status == "FAILED" && self.amount > 10_000_000 {
            "cluster-alert-fraud"
        } else if self.amount >= 5_000_000 {
            "cluster-transaksi-besar"
        } else if self.payment_method == "QRIS" {
            "cluster-transaksi-qris"
        } else {
            "cluster-transaksi-reguler"
        }
    }
}
