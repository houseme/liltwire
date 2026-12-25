use liltwire_gateway::{
    Config, Gateway, GatewayLimits,
    discovery::Discovery,
    rollout::{Rollout, SplitBy, Variant},
    routing::RouteKey,
};
use std::io::ErrorKind;

fn config() -> Config {
    Config::parse(
        r#"
service="game"
revision=1
target="blue"
window_ms=3000
max_pause_ms=1000
parallelism=2
[backends.blue]
addr="127.0.0.1:8001"
capacity=10
[backends.green]
addr="127.0.0.1:8002"
capacity=10
[backends.spare]
addr="127.0.0.1:8003"
capacity=10
"#,
    )
    .unwrap()
}

fn policy(bps: u16) -> Rollout {
    Rollout {
        experiment: "combat-v2".into(),
        by: SplitBy::Account,
        stable: ["blue".into()].into(),
        candidate: ["green".into()].into(),
        candidate_bps: bps,
        include_accounts: [42].into(),
        exclude_accounts: [7].into(),
    }
}

fn health(names: &[&str]) -> Discovery {
    Discovery {
        healthy: names.iter().map(|n| n.to_string()).collect(),
        failure_threshold: 2,
        cooldown_ms: 5000,
    }
}

#[test]
fn accounts_are_sticky_across_replicas_and_monotonic_ramps() {
    let create = || {
        Gateway::new(config())
            .unwrap()
            .with_rollout(policy(500))
            .unwrap()
    };
    let gateway = create();
    let replica = create();
    assert!(gateway.check_admission(None).is_err());
    assert!(gateway.resolve_account(None, 0, None).is_err());
    assert_eq!(
        gateway.resolve_account(None, 42, None).unwrap().backend,
        "green"
    );
    assert_eq!(
        gateway.resolve_account(None, 7, None).unwrap().backend,
        "blue"
    );
    let before: Vec<_> = (1..=10000)
        .map(|account| {
            let decision = gateway.resolve_account(None, account, None).unwrap();
            assert_eq!(
                replica.resolve_account(None, account, None).unwrap(),
                decision
            );
            decision.variant
        })
        .collect();
    let selected = before
        .iter()
        .filter(|v| **v == Some(Variant::Candidate))
        .count();
    assert!((400..600).contains(&selected));
    gateway.set_share(1, 5000).unwrap();
    for (i, cohort) in before.into_iter().enumerate() {
        if cohort == Some(Variant::Candidate) {
            assert_eq!(
                gateway
                    .resolve_account(None, i as u64 + 1, None)
                    .unwrap()
                    .variant,
                cohort
            );
        }
    }
    assert!(gateway.set_share(1, 10000).is_err());
    assert_eq!(gateway.revision(), 2);
    assert_eq!(gateway.stats().admitted_sessions, 0);
    gateway.cutover(2, Variant::Candidate).unwrap();
    assert_eq!(
        gateway.resolve_account(None, 7, None).unwrap().backend,
        "green"
    );
    assert_eq!(
        gateway.probe_targets(None),
        (3, vec![config().backends["green"].addr])
    );
    gateway.cutover(3, Variant::Stable).unwrap();
    assert_eq!(
        gateway.resolve_account(None, 42, None).unwrap().backend,
        "blue"
    );
    assert_eq!(
        gateway.probe_targets(None),
        (4, vec![config().backends["blue"].addr])
    );
    assert!(!gateway.backend_stats(Some("green"))[0].eligible);
}

#[test]
fn scoped_candidates_never_escape_the_route_or_fail_over_to_control() {
    let key = RouteKey {
        region_id: 1,
        realm_id: 2,
        route: 7,
    };
    let groups: liltwire_gateway::routing::WorldRoutes = [
        (key, ["blue".into(), "green".into()].into()),
        (RouteKey { route: 0, ..key }, ["blue".into()].into()),
    ]
    .into();
    let g = Gateway::with_routes(
        config(),
        GatewayLimits::default(),
        health(&["blue", "green", "spare"]),
        groups.clone(),
    )
    .unwrap()
    .with_rollout(policy(0))
    .unwrap();
    assert_eq!(
        g.resolve_account(Some(key), 42, None).unwrap().backend,
        "green"
    );
    assert!(g.resolve_account(Some(key), 42, Some("blue")).is_err());
    assert!(
        g.resolve_account(Some(RouteKey { route: 8, ..key }), 42, None)
            .is_err()
    );
    let mut next = config();
    next.revision = 2;
    g.reload_routes(next, health(&["blue", "spare"]), groups)
        .unwrap();
    assert_eq!(
        g.resolve_account(Some(key), 42, None).unwrap_err().kind(),
        ErrorKind::WouldBlock
    );
    assert_eq!(
        g.resolve_account(Some(key), 7, None).unwrap().backend,
        "blue"
    );
    assert!(!g.backend_stats(Some("spare"))[0].eligible);
    assert!(
        g.prometheus()
            .contains("liltwire_gateway_rollout_candidate_bps 0")
    );
}

#[test]
fn invalid_policies_leave_the_live_revision_and_cohorts_untouched() {
    let g = Gateway::new(config())
        .unwrap()
        .with_rollout(policy(2000))
        .unwrap();
    for invalid in [
        policy(10001),
        Rollout {
            experiment: "".into(),
            ..policy(0)
        },
        Rollout {
            stable: Default::default(),
            ..policy(0)
        },
        Rollout {
            candidate: ["blue".into()].into(),
            ..policy(0)
        },
        Rollout {
            candidate: ["unknown".into()].into(),
            ..policy(0)
        },
        Rollout {
            include_accounts: [0].into(),
            ..policy(0)
        },
        Rollout {
            include_accounts: [7].into(),
            ..policy(0)
        },
        Rollout {
            by: SplitBy::Connection,
            ..policy(0)
        },
    ] {
        assert!(g.replace_rollout(1, invalid).is_err());
        assert_eq!(g.revision(), 1);
    }
    assert_eq!(g.resolve_account(None, 42, None).unwrap().backend, "green");
}

#[test]
fn discovery_cutover_refuses_withdrawn_targets_and_reloads_atomically() {
    let g = Gateway::with_discovery(config(), GatewayLimits::default(), health(&["blue"]))
        .unwrap()
        .with_rollout(Rollout {
            include_accounts: Default::default(),
            ..policy(0)
        })
        .unwrap();
    assert!(g.cutover(1, Variant::Candidate).is_err());
    let mut next = config();
    next.revision = 4;
    assert!(
        g.reload_rollout(next.clone(), Some(health(&["green"])), policy(10001))
            .is_err()
    );
    assert_eq!(g.revision(), 1);
    assert_eq!(g.probe_targets(None).1, [config().backends["blue"].addr]);
    g.reload_rollout(
        next,
        Some(health(&["green"])),
        Rollout {
            exclude_accounts: Default::default(),
            ..policy(10000)
        },
    )
    .unwrap();
    assert_eq!(g.resolve_account(None, 7, None).unwrap().backend, "green");
    assert!(g.cutover(4, Variant::Stable).is_err());
    assert_eq!(g.revision(), 4);
}

#[tokio::test]
async fn stale_preflight_cannot_attach_after_a_switch() {
    let g = Gateway::new(config())
        .unwrap()
        .with_rollout(policy(0))
        .unwrap();
    let old = g.resolve_account(None, 42, None).unwrap();
    g.cutover(1, Variant::Stable).unwrap();
    let (_, rx) = tokio::sync::mpsc::channel(1);
    let (tx, _) = tokio::sync::mpsc::channel(1);
    let (signal, attached) = tokio::sync::oneshot::channel();
    let result = g
        .serve_messages_with_placement(
            rx,
            tx,
            None,
            Some(old.placement()),
            tokio::time::Instant::now() + std::time::Duration::from_secs(2),
            signal,
        )
        .await;
    assert_eq!(result.unwrap_err().kind(), ErrorKind::InvalidInput);
    assert!(attached.await.is_err());
    assert!(g.sessions().is_empty());
    assert_eq!(g.stats().rejected_sessions, 1);
}

#[test]
fn concurrent_controllers_cannot_overwrite_the_same_revision() {
    let gateway = Gateway::new(config())
        .unwrap()
        .with_rollout(policy(0))
        .unwrap();
    let gate = std::sync::Barrier::new(2);
    let results = std::thread::scope(|scope| {
        [500, 2500]
            .map(|share| {
                let edit = &gateway;
                let ready = &gate;
                scope.spawn(move || {
                    ready.wait();
                    (share, edit.set_share(1, share))
                })
            })
            .map(|task| task.join().unwrap())
    });
    let winners: Vec<_> = results
        .into_iter()
        .filter_map(|(share, result)| result.ok().map(|revision| (revision, share)))
        .collect();
    let (revision, current) = gateway.rollout().unwrap();
    assert_eq!(revision, 2);
    assert_eq!(winners, [(revision, current.candidate_bps)]);
    assert_eq!(current.include_accounts, [42].into());
    assert_eq!(current.exclude_accounts, [7].into());
}

#[test]
fn group_selection_intersects_discovery_with_routes_and_exact_issuers() {
    let mut policy = policy(500);
    policy.candidate.insert("spare".into());
    let key = RouteKey {
        region_id: 7,
        realm_id: 1,
        route: 20,
    };
    let other = RouteKey { realm_id: 2, ..key };
    let routes = [
        (key, ["blue".into(), "spare".into()].into()),
        (other, ["blue".into(), "green".into()].into()),
    ]
    .into();
    let gateway = Gateway::with_routes(
        config(),
        GatewayLimits::default(),
        health(&["blue", "green", "spare"]),
        routes,
    )
    .unwrap()
    .with_rollout(policy)
    .unwrap();
    assert_eq!(
        gateway
            .resolve_account(Some(key), 42, None)
            .unwrap()
            .backend,
        "spare"
    );
    assert_eq!(
        gateway
            .resolve_account(Some(other), 42, None)
            .unwrap()
            .backend,
        "green"
    );
    assert!(
        gateway
            .resolve_account(Some(other), 42, Some("spare"))
            .is_err()
    );
    assert!(gateway.resolve_owner(Some(other), "spare").is_err());
    let pool = config();
    let mut replies = [pool.backends["blue"].addr, pool.backends["green"].addr].into();
    assert!(!gateway.probes_ready(Some(key.route), 1, &replies));
    replies.insert(pool.backends["spare"].addr);
    assert!(gateway.probes_ready(Some(key.route), 1, &replies));
    gateway.cutover(1, Variant::Stable).unwrap();
    assert!(!gateway.probes_ready(Some(key.route), 1, &replies));
    assert!(gateway.probes_ready(Some(key.route), 2, &[pool.backends["blue"].addr].into()));
    gateway.close_admissions();
    assert!(!gateway.probes_ready(Some(key.route), 2, &replies));
    assert_eq!(
        gateway
            .backend_stats(None)
            .iter()
            .map(|s| s.occupied)
            .sum::<usize>(),
        0
    );
}
