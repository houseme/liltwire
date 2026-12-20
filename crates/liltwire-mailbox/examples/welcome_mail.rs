//! Deliver and claim an attachment.
use liltwire_economy::{Bank, Economy};
use liltwire_mailbox::{Attachment, Mail, Mailbox};
#[tokio::main(flavor = "current_thread")]
async fn main() -> std::io::Result<()> {
    let inbox = Mailbox::memory();
    let bank = Bank::memory();
    let player = (1, 1, 7);
    inbox
        .put_attachment(
            3,
            Attachment {
                currency: 1,
                amount: 20,
            },
        )
        .await?;
    let mail = Mail {
        id: 40,
        player,
        title: "Welcome".into(),
        body: "Enjoy your first match!".into(),
        attachment: Some(3),
        created_at: 100,
        expires_at: 200,
    };
    assert!(inbox.send_mail(mail, 100).await?);
    // On reconnect, resolve player from the authenticated session.
    let id = inbox.list(player, 0, 4, 110).await?[0].mail.id;
    let first = inbox.claim(player, id, 110, &bank).await?;
    assert_eq!(first, inbox.claim(player, id, 111, &bank).await?);
    assert_eq!(bank.balance(player, 1).await?, 20);
    assert!(inbox.delete(player, id).await?);
    println!("mail={id} receipt={first}");
    Ok(())
}
