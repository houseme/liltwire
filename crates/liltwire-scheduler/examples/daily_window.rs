//! Replay a daily window.
use liltwire_profile::Store;
use liltwire_scheduler::{
    Cron, Engine, Job, JobOutcome, Policy, Scheduler, TaskDefinition, TaskRun,
};
struct Daily;
#[async_trait::async_trait]
impl Job for Daily {
    async fn prepare(&self, run: &TaskRun) -> std::io::Result<Vec<u8>> {
        // Return a plan. Post external effects only after successful commit.
        Ok(run.task.rule_version.to_le_bytes().to_vec())
    }
}
#[tokio::main(flavor = "current_thread")]
async fn main() -> std::io::Result<()> {
    let engine = Engine::with_clock(Store::memory(), Policy::default(), || 86400)?;
    let expr = "0 0 * * *";
    let window = Cron::parse(expr, "UTC")?.next_after(0)?;
    engine
        .register_task(TaskDefinition {
            id: "daily".into(),
            cron: expr.into(),
            timezone: "UTC".into(),
            enabled: true,
            rule_version: 1,
        })
        .await?;
    let first = engine
        .trigger("daily", window, &Daily, Default::default())
        .await?;
    assert!(matches!(first.outcome, JobOutcome::Succeeded(_)));
    assert_eq!(
        first,
        engine
            .trigger("daily", window, &Daily, Default::default())
            .await?
    );
    println!("settlement key={}", first.key());
    Ok(())
}
