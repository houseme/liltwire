//! Read-only operator tool. Supply a verified, decompressed provider export,
//! independent totals and an existing isolated merchant + SQL ledger replica.
use liltwire_app::{
    commerce::{
        Shop,
        statement::{Source, Statement, Totals},
    },
    economy::SqlBank,
    profile::Store,
    storage::{Database, PoolConfig},
};
use serde::Deserialize;
use std::{
    io::{self, ErrorKind, Read},
    path::Path,
    process::ExitCode,
    time::Duration,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Control {
    namespace: String,
    channel: String,
    merchant: String,
    app: Option<String>,
    day: String,
    rows: usize,
    charges: i64,
    refunds: i64,
    expected_orders: Vec<u64>,
}

fn read(path: &Path, limit: u64) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    std::fs::File::open(path)?
        .take(limit + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() as u64 > limit {
        return Err(ErrorKind::FileTooLarge.into());
    }
    Ok(bytes)
}

fn load() -> io::Result<(Control, Statement)> {
    let files = std::env::args_os().skip(1).collect::<Vec<_>>();
    let [config, input] = files.as_slice() else {
        return Err(ErrorKind::InvalidInput.into());
    };
    let data = read(Path::new(config), 4 * 1024 * 1024)?;
    let cfg: Control =
        toml::from_str(std::str::from_utf8(&data).map_err(|_| ErrorKind::InvalidInput)?)
            .map_err(|_| ErrorKind::InvalidInput)?;
    let source = match (cfg.channel.as_str(), cfg.app.as_deref()) {
        ("wechatpay", Some(app)) => Source::WechatPay {
            merchant: &cfg.merchant,
            app,
        },
        ("alipay", None) => Source::Alipay {
            account: &cfg.merchant,
        },
        _ => return Err(ErrorKind::InvalidInput.into()),
    };
    let bill = Statement::parse(
        source,
        &cfg.day,
        &read(Path::new(input), 16 * 1024 * 1024)?,
        Totals {
            rows: cfg.rows,
            charges: cfg.charges,
            refunds: cfg.refunds,
        },
    )?;
    Ok((cfg, bill))
}

async fn compare() -> io::Result<ExitCode> {
    let (cfg, bill) = tokio::task::spawn_blocking(load)
        .await
        .map_err(io::Error::other)??;
    let url = std::env::var("LILTWIRE_TEST_POSTGRES").map_err(|_| ErrorKind::InvalidInput)?;
    let db = Database::postgres(
        &url,
        &cfg.namespace,
        PoolConfig {
            create_table: false,
            ..Default::default()
        },
    )
    .await?;
    let shop = Shop::new(Store::database(db));
    let pool = sqlx::PgPool::connect(&url)
        .await
        .map_err(|_| ErrorKind::NotConnected)?;
    let bank = SqlBank::postgres(pool);
    let result = shop
        .compare_statement(&bill, &cfg.expected_orders, &bank)
        .await?;
    println!(
        "channel={} day={} rows={} local_index={} matched={} issues={}",
        result.channel,
        result.day,
        result.totals.rows,
        cfg.expected_orders.len(),
        result.matched,
        result.issues.len()
    );
    for item in &result.issues {
        // Refer to the input position without exposing order IDs or buyer data.
        println!("detail_row={:?} reason={:?}", item.row, item.reason);
    }
    Ok(if result.issues.is_empty() {
        ExitCode::SUCCESS
    } else {
        ExitCode::from(2)
    })
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    match tokio::time::timeout(Duration::from_secs(300), compare()).await {
        Ok(Ok(code)) => code,
        _ => {
            eprintln!(
                "statement check incomplete: verify CONTROL.toml, export and read-only test data"
            );
            ExitCode::FAILURE
        }
    }
}
