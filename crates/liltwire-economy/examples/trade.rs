//! Replay a transfer.
use liltwire_economy::{Bank, Economy};
#[tokio::main(flavor = "current_thread")]
async fn main() -> std::io::Result<()> {
    let bank = Bank::memory();
    let (alice, bob) = ((1, 1, 5), (1, 2, 5));
    bank.credit(alice, 1, 100, "starter:5", "starter").await?;
    // The business key must survive a lost response.
    let payment = || bank.transfer(alice, bob, 1, 30, "trade:200", "trade");
    let first = payment().await?;
    assert_eq!(first, payment().await?);
    assert_eq!(bank.reconcile(first.operation_id).await?, Some(first));
    assert_eq!(bank.balance(alice, 1).await?, 70);
    assert_eq!(bank.balance(bob, 1).await?, 30);
    println!("reconciled operation={}", first.operation_id);
    Ok(())
}
