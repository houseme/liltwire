//! A cooperative encounter. Clients request actions. The simulation decides damage.
//!
//! Both server modes mount the same commands in one World. Follow [`Inspect`]
//! for a read from a published snapshot, or [`Hit`] for a change that needs
//! the room owner's decision. Only the latter waits for a simulation step.
//! The two development credentials identify players in this process. Restarting
//! the simulation creates a fresh target and loads the rules from disk.
use liltwire_app::config::ConfigReader;
use liltwire_app::prelude::*;
use serde::{Deserialize, Serialize};
use std::{collections::BTreeSet, io, time::Duration};
use subtle::ConstantTimeEq;
use tokio::sync::oneshot;
use zeroize::Zeroizing;

/// Shared result of a read or a hit, safe to return to either player.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Score {
    /// Simulation step that published this view.
    pub tick: u64,
    /// Remaining target health. Excess damage saturates at zero.
    pub health: u16,
}

/// Read the last published score without queueing an attack.
///
/// This does not wait for pending attacks. Use the score returned by [`Hit`]
/// to display the outcome of that attack.
pub struct Inspect;
impl Route for Inspect {
    const ID: u16 = 1;
    const NAME: &'static str = "encounter.inspect";
    type Request = ();
    type Response = Score;
}

/// Request one attack. The server decides identity, damage and timing.
///
/// All attacks processed in one tick receive the same final [`Score`]. Each
/// player contributes damage at most once in that tick. A retry in a later
/// tick counts as a new attack, even if the original reply was lost.
pub struct Hit;
impl Route for Hit {
    const ID: u16 = 2;
    const NAME: &'static str = "encounter.hit";
    type Request = ();
    type Response = Score;
}

/// The route waits on the receiver. Once queued, this input belongs to the room.
struct Attack {
    player: u64,
    result: oneshot::Sender<Score>,
}

/// State owned by the simulation task. Handlers share a room handle, never
/// a mutable reference to this state.
struct Encounter {
    score: Score,
    attacks: Vec<Attack>,
    rules: ConfigReader<Rules>,
}

#[derive(Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Rules {
    damage: u16,
}

fn validate(rules: &Rules) -> io::Result<()> {
    if !(1..=100).contains(&rules.damage) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "damage must be 1..=100",
        ));
    }
    Ok(())
}

impl Game for Encounter {
    type Command = Attack;
    type Snapshot = Score;

    fn apply(&mut self, attack: Attack) {
        self.attacks.push(attack);
    }

    fn tick(&mut self, tick: u64) {
        self.score.tick = tick;
        // Pin one damage value across the batch, even if a reload arrives mid-tick.
        let damage = self.rules.current().values.damage;
        let mut seen = BTreeSet::new();
        for attack in &self.attacks {
            if seen.insert(attack.player) {
                self.score.health = self.score.health.saturating_sub(damage);
            }
        }
        // Every request sees the same final score, including duplicates. A
        // disconnected caller cannot roll back damage already applied.
        for attack in self.attacks.drain(..) {
            let _ = attack.result.send(self.score.clone());
        }
    }

    fn snapshot(&self) -> Score {
        self.score.clone()
    }
}

struct Combat(Room<Encounter>);

impl Module for Combat {
    fn register(self, routes: &mut Routes) -> io::Result<()> {
        let room = self.0.clone();
        routes.register::<Inspect, _, _>(move |_, ()| {
            let score = room.subscribe().latest().state.clone();
            async move { Ok(score) }
        })?;
        routes.register::<Hit, _, _>(move |ctx, ()| {
            let room = self.0.clone();
            async move {
                let (result, reply) = oneshot::channel();
                room.try_send(Attack {
                    player: ctx.player,
                    result,
                })
                .map_err(|_| Failure::Busy)?;
                reply.await.map_err(|_| Failure::Internal)
            }
        })
    }
}

/// Read two distinct 32-byte local test credentials from the project directory.
/// Replace this verifier with your account integration before deployment.
pub fn keys() -> io::Result<Zeroizing<Vec<u8>>> {
    let keys = Zeroizing::new(std::fs::read("config/players.key")?);
    if keys.len() != 64 || bool::from(keys[..32].ct_eq(&keys[32..])) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid local player keys",
        ));
    }
    Ok(keys)
}

fn game(room: Room<Encounter>, capacity: usize) -> io::Result<World> {
    let players = keys()?;
    World::builder(1, move |credential| {
        let id = players
            .as_chunks::<32>()
            .0
            .iter()
            .position(|key| bool::from(key.as_slice().ct_eq(credential)))
            .ok_or(io::ErrorKind::PermissionDenied)?;
        Ok(VerifiedPlayer {
            player: id as u64 + 1,
            last_sequence: 0,
        })
    })
    .mount(Combat(room))?
    .build(capacity, Duration::from_secs(30))
}

#[cfg(test)]
fn encounter() -> Encounter {
    let initial = liltwire_app::config::Revision {
        revision: 1,
        values: Rules { damage: 1 },
    };
    new_encounter(ConfigCenter::new(initial, validate).unwrap().subscribe())
}

fn new_encounter(rules: ConfigReader<Rules>) -> Encounter {
    Encounter {
        rules,
        score: Score {
            tick: 0,
            health: 100,
        },
        attacks: Vec::new(),
    }
}

/// Configure this process's listener and independent diagnostics identity.
pub fn configure_listeners(mut server: Server) -> io::Result<Server> {
    use liltwire_app::gateway::tls::ServerTls;
    if let Some(path) = std::env::var_os("LILTWIRE_LISTENER_TLS") {
        server = server.with_tls(&ServerTls::load(path)?)?;
    }
    if let Some(path) = std::env::var_os("LILTWIRE_ADMIN_TLS") {
        server = server.with_admin_tls(&ServerTls::load(path)?)?;
    }
    Ok(server)
}

/// Run the room with direct clients or as a World behind the split gateway.
///
/// Start in the project directory. `game.toml` and the player keys are read
/// at startup. The rules poller keeps the last valid revision on reload errors.
/// A shutdown signal stops the server and the room drains accepted attacks.
///
/// # Errors
///
/// Invalid startup files, listener errors and unexpected room exit fail the
/// process. The in-memory score is discarded when the owner exits.
pub async fn run(monolith: bool) -> io::Result<()> {
    let config = AppConfig::load("game.toml")?;
    let mut rules = ConfigCenter::load("rules.toml", validate).await?;
    let (room, mut owner) = Room::spawn(new_encounter(rules.subscribe()), RoomConfig::default())?;
    let world = game(room.clone(), config.capacity)?;
    let server = if monolith {
        Server::monolith(&config, world).await?
    } else {
        Server::world(&config, world).await?
    };
    let server = configure_listeners(server)?;
    tracing::info!(
        "listening={} admin={}",
        server.local_addr()?,
        server.admin_addr()?
    );
    let mut exited = false;
    let result = server
        .run_until(async {
            tokio::select! {
                signal = liltwire_app::gateway::shutdown_signal() => signal,
                outcome = rules.watch("rules.toml", Duration::from_secs(1), |change| match change {
                    Ok(revision)=>tracing::info!("applied rules revision {revision}"),
                    Err(error)=>tracing::warn!(kind=?error.kind(), "rules unchanged"),
                }) => outcome,
                _ = &mut owner => {
                    exited = true;
                    Err(io::Error::other("simulation exited unexpectedly"))
                }
            }
        })
        .await;
    room.shutdown();
    // The owner may already have completed in the shutdown select above.
    if !exited {
        owner.await.map_err(io::Error::other)?;
    }
    result
}

#[test]
fn duplicates_share_the_final_tick_score_and_reload_keeps_last_valid_damage() {
    use liltwire_app::config::Revision;
    let mut rules = ConfigCenter::new(
        Revision {
            revision: 1,
            values: Rules { damage: 2 },
        },
        validate,
    )
    .unwrap();
    let mut game = new_encounter(rules.subscribe());
    let mut replies = [1, 1, 2].map(|player| {
        let (result, reply) = oneshot::channel();
        game.apply(Attack { player, result });
        reply
    });
    game.tick(1);
    for reply in &mut replies {
        let score = reply.try_recv().unwrap();
        assert_eq!((score.tick, score.health), (1, 96));
    }
    rules
        .publish(Revision {
            revision: 2,
            values: Rules { damage: 3 },
        })
        .unwrap();
    assert!(
        rules
            .publish(Revision {
                revision: 3,
                values: Rules { damage: 0 }
            })
            .is_err()
    );
    let (result, mut reply) = oneshot::channel();
    game.apply(Attack { player: 1, result });
    game.tick(2);
    assert_eq!(reply.try_recv().unwrap().health, 93);
}

#[tokio::test]
async fn two_players_share_authoritative_state() -> io::Result<()> {
    let (room, owner) = Room::spawn(encounter(), RoomConfig::default())?;
    let world = game(room.clone(), 2)?;
    let keys = keys()?;
    let mut one = world.local_client(&keys[..32]).await?;
    let mut two = world.local_client(&keys[32..]).await?;
    assert_eq!(one.call::<Hit>(()).await?.health, 99);
    assert_eq!(two.call::<Hit>(()).await?.health, 98);
    assert_eq!(one.call::<Inspect>(()).await?.health, 98);
    one.logout().await?;
    two.logout().await?;
    room.shutdown();
    owner.await.map_err(io::Error::other)?;
    Ok(())
}

/// Integration fixture for an opt-in domain module. The sample players.key
/// verifier used by the encounter carries no account or realm information.
#[cfg(all(test, feature = "profile"))]
#[tokio::test]
async fn authenticated_character_profile() -> io::Result<()> {
    use liltwire_app::{business::GetProfile, profile::{Profile, ProfileStore}};
    let store = ProfileStore::memory();
    assert!(store.put_compare_and_swap(None, &Profile::new((1, 1, 7), 9, 1)?).await?);
    let world = World::ticketed(1, TicketPolicy::default())
        .mount(store)?
        .build(4, Duration::from_secs(5))?;
    let ticket = world.issue_login(Identity {
        region_id: 1, realm_id: 1, user_id: 7, account_id: 9, generation: 1,
    }, 0)?;
    let mut client = world.local_client(ticket.as_bytes()).await?;
    assert_eq!(client.call::<GetProfile>(()).await?.player, 7);
    client.logout().await?;
    world.stop().await
}
