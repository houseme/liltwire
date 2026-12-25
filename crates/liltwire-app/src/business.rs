//! Optional typed routes and HTTP adapters for the same domain services.
//! Mount only in a ticketed World. Perform revocation and penalty checks
//! before admitting each session and before privileged writes.
use crate::{Failure, Module, Route, Routes, gateway::identity::Identity, profile::ProfileStore};
use serde::{Deserialize, Serialize};
use std::io;

fn player(id: Identity) -> crate::profile::Player {
    (id.region_id, id.realm_id, id.user_id)
}

/// Public subset of the caller's own profile.
#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ProfileView {
    /// Authenticated character identifier within the realm.
    pub player: u64,
    /// Version of the returned profile.
    pub revision: u64,
}

/// No player selector is accepted from the client.
pub struct GetProfile;
impl Route for GetProfile {
    const ID: u16 = 60001;
    const NAME: &'static str = "profile.get";
    type Request = ();
    type Response = ProfileView;
}

async fn owned_profile(store: &ProfileStore, id: Identity) -> Result<ProfileView, Failure> {
    let profile = store
        .get(player(id))
        .await
        .map_err(|_| Failure::Busy)?
        .filter(|p| p.account_id == id.account_id)
        .ok_or(Failure::Denied)?;
    Ok(ProfileView {
        player: profile.player_id,
        revision: profile.revision,
    })
}

impl Module for ProfileStore {
    fn register(self, routes: &mut Routes) -> io::Result<()> {
        routes.register::<GetProfile, _, _>(move |ctx, ()| {
            let store = self.clone();
            async move { owned_profile(&store, ctx.identity.ok_or(Failure::Denied)?).await }
        })
    }
}

#[cfg(feature = "api")]
pub use endpoints::*;
#[cfg(feature = "api")]
mod endpoints {
    use super::*;
    use crate::{
        World,
        api::{ApiError, ApiResponse, Authorize, Router, Session},
        economy::Economy,
        gateway::identity::LoginTicket,
        leaderboard::{Leaderboard, ScoreEntry},
        mailbox::{Claim, Mailbox, Message},
    };
    use async_trait::async_trait;
    use serde_json::json;
    use std::{sync::Arc, time::SystemTime};

    /// Use one instance per authorization scope. Season IDs must be scoped
    /// by the host to this board. Callers may read public scores on this board.
    pub struct Services {
        /// Authoritative character ownership and revision lookup.
        pub profiles: ProfileStore,
        /// Public scores in this service scope.
        pub leaderboard: Leaderboard,
        /// Inbox with immutable reward references.
        pub mailbox: Mailbox,
        /// Ledger shared by all claim paths.
        pub economy: Arc<dyn Economy>,
    }

    /// Claim an attachment by mail ID and return its original operation number.
    pub struct ClaimMail;
    impl Route for ClaimMail {
        const ID: u16 = 60002;
        const NAME: &'static str = "mail.claim";
        type Request = u64;
        type Response = u64;
    }
    /// Public leaderboard row. Excludes storage revision and internal timestamps.
    #[derive(Serialize, Deserialize)]
    pub struct ScoreView {
        /// Region, realm and character in the public standings.
        pub player: (u32, u32, u64),
        /// Score at the requested snapshot.
        pub score: i64,
    }
    /// Read a leaderboard page by season, offset and limit.
    pub struct Scores;
    impl Route for Scores {
        const ID: u16 = 60003;
        const NAME: &'static str = "leaderboard.page";
        type Request = (u64, u32, u16);
        type Response = Vec<ScoreView>;
    }

    /// Recipient view without player identifiers or internal gift references.
    #[derive(Serialize, Deserialize)]
    pub struct MailView {
        /// Stable ID within the authenticated player's inbox.
        pub mail_id: u64,
        /// Delivery subject.
        pub title: String,
        /// Private message text.
        pub body: String,
        /// Creation time in Unix seconds.
        pub created_at: u64,
        /// Exclusive deadline for new claims in Unix seconds.
        pub expires_at: u64,
        /// Whether the player has marked the message as read.
        pub read: bool,
        /// Whether a reward was attached at delivery.
        pub has_attachment: bool,
        /// An attempt needs reconciliation with the original mail ID.
        pub pending: bool,
        /// Confirmed ledger receipt if the reward has been posted.
        pub operation_id: Option<u64>,
    }

    impl From<Message> for MailView {
        fn from(Message { mail, read, claim }: Message) -> Self {
            Self {
                mail_id: mail.id,
                title: mail.title,
                body: mail.body,
                created_at: mail.created_at,
                expires_at: mail.expires_at,
                read,
                has_attachment: mail.attachment.is_some(),
                pending: claim == Claim::Pending,
                operation_id: match claim {
                    Claim::Posted(id) => Some(id),
                    _ => None,
                },
            }
        }
    }

    /// Page by exclusive mail ID and a limit of one to four. Start at zero.
    pub struct ListMail;
    impl Route for ListMail {
        const ID: u16 = 60004;
        const NAME: &'static str = "mail.list";
        type Request = (u64, u8);
        type Response = Vec<MailView>;
    }

    /// Mark a message read without claiming its attachment.
    pub struct ReadMail;
    impl Route for ReadMail {
        const ID: u16 = 60005;
        const NAME: &'static str = "mail.read";
        type Request = u64;
        type Response = MailView;
    }

    /// Delete by mail ID. Returns false when a deletion marker already exists.
    pub struct DeleteMail;
    impl Route for DeleteMail {
        const ID: u16 = 60006;
        const NAME: &'static str = "mail.delete";
        type Request = u64;
        type Response = bool;
    }

    fn now() -> Result<u64, ApiError> {
        SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .map_err(|_| ApiError::Unavailable)
    }

    fn error(e: io::Error) -> ApiError {
        match e.kind() {
            io::ErrorKind::PermissionDenied => ApiError::Denied,
            io::ErrorKind::NotFound => ApiError::Missing,
            io::ErrorKind::InvalidInput => ApiError::Invalid,
            io::ErrorKind::AlreadyExists => ApiError::Conflict,
            _ => ApiError::Unavailable,
        }
    }
    fn failure(e: ApiError) -> Failure {
        match e {
            ApiError::Missing | ApiError::Denied => Failure::Denied,
            ApiError::Invalid | ApiError::Conflict => Failure::Invalid,
            _ => Failure::Busy,
        }
    }

    impl Services {
        async fn verified(&self, identity: Option<Identity>) -> Result<Identity, Failure> {
            let id = identity.ok_or(Failure::Denied)?;
            owned_profile(&self.profiles, id).await?;
            Ok(id)
        }

        async fn scores(
            &self,
            season: u64,
            offset: usize,
            limit: usize,
        ) -> io::Result<Vec<ScoreView>> {
            let scores = self.leaderboard.top_n(season, offset, limit).await?;
            Ok(scores
                .into_iter()
                .map(|ScoreEntry { player, score, .. }| ScoreView { player, score })
                .collect())
        }
        async fn claim(&self, id: Identity, mail: u64) -> Result<u64, ApiError> {
            self.mailbox
                .claim(player(id), mail, now()?, &*self.economy)
                .await
                .map_err(error)
        }

        async fn list_mail(
            &self,
            id: Identity,
            after: u64,
            limit: u8,
        ) -> Result<Vec<MailView>, ApiError> {
            let page = self
                .mailbox
                .list(player(id), after, usize::from(limit), now()?)
                .await
                .map_err(error)?;
            Ok(page.into_iter().map(MailView::from).collect())
        }

        async fn read_mail(&self, id: Identity, mail: u64) -> Result<MailView, ApiError> {
            self.mailbox
                .read(player(id), mail, now()?)
                .await
                .map(MailView::from)
                .map_err(error)
        }

        async fn delete_mail(&self, id: Identity, mail: u64) -> Result<bool, ApiError> {
            self.mailbox.delete(player(id), mail).await.map_err(|e| {
                if e.kind() == io::ErrorKind::WouldBlock {
                    ApiError::Conflict
                } else {
                    error(e)
                }
            })
        }
    }
    impl Module for Arc<Services> {
        fn register(self, routes: &mut Routes) -> io::Result<()> {
            self.profiles.clone().register(routes)?;
            let services = self.clone();
            routes.register::<ClaimMail, _, _>(move |ctx, mail| {
                let services = services.clone();
                async move {
                    let id = services.verified(ctx.identity).await?;
                    services.claim(id, mail).await.map_err(failure)
                }
            })?;
            let services = self.clone();
            routes.register::<ListMail, _, _>(move |ctx, (after, limit)| {
                let services = services.clone();
                async move {
                    let id = services.verified(ctx.identity).await?;
                    services.list_mail(id, after, limit).await.map_err(failure)
                }
            })?;
            let services = self.clone();
            routes.register::<ReadMail, _, _>(move |ctx, mail| {
                let services = services.clone();
                async move {
                    let id = services.verified(ctx.identity).await?;
                    services.read_mail(id, mail).await.map_err(failure)
                }
            })?;
            let services = self.clone();
            routes.register::<DeleteMail, _, _>(move |ctx, mail| {
                let services = services.clone();
                async move {
                    let id = services.verified(ctx.identity).await?;
                    services.delete_mail(id, mail).await.map_err(failure)
                }
            })?;
            routes.register::<Scores, _, _>(move |ctx, (season, offset, limit)| {
                let services = self.clone();
                async move {
                    services.verified(ctx.identity).await?;
                    services
                        .scores(season, offset as usize, limit as usize)
                        .await
                        .map_err(|e| failure(error(e)))
                }
            })
        }
    }

    /// Bind the host's HTTP session verifier to the issuing World.
    /// The verifier checks scope and generation on every request.
    pub struct GameApi<A> {
        /// Host session and membership verifier.
        pub auth: A,
        /// Ticket issuer for the authorized room.
        pub world: World,
        /// Same domain instances mounted on the World.
        pub services: Arc<Services>,
    }

    #[async_trait]
    impl<A: Authorize> Authorize for GameApi<A> {
        async fn authorize(&self, bearer: &str) -> Result<Session, ApiError> {
            let session = self.auth.authorize(bearer).await?;
            session.identity.validate().map_err(|_| ApiError::Denied)?;
            #[cfg(feature = "adapters")]
            self.world
                .check_generation(session.identity)
                .await
                .map_err(error)?;
            owned_profile(&self.services.profiles, session.identity)
                .await
                .map_err(|e| {
                    if e == Failure::Denied {
                        ApiError::Denied
                    } else {
                        ApiError::Unavailable
                    }
                })?;
            Ok(session)
        }
    }

    #[async_trait]
    impl<A: Authorize> Router for GameApi<A> {
        async fn login(&self, session: Session) -> Result<LoginTicket, ApiError> {
            self.world
                .issue_checked(session.identity, session.last_sequence)
                .await
                .map_err(error)
        }
        async fn profile(&self, id: Identity) -> ApiResponse {
            let profile = owned_profile(&self.services.profiles, id)
                .await
                .map_err(|_| ApiError::Unavailable)?;
            Ok(json!(profile))
        }
        async fn leaderboard(
            &self,
            _: Identity,
            season: u64,
            offset: usize,
            limit: usize,
        ) -> ApiResponse {
            let page = self
                .services
                .scores(season, offset, limit)
                .await
                .map_err(error)?;
            Ok(json!(page))
        }
        async fn claim(&self, id: Identity, mail: u64) -> ApiResponse {
            Ok(json!({"operation_id":self.services.claim(id,mail).await?}))
        }
        async fn list_mail(&self, id: Identity, after: u64, limit: u8) -> ApiResponse {
            Ok(json!(self.services.list_mail(id, after, limit).await?))
        }
        async fn read_mail(&self, id: Identity, mail: u64) -> ApiResponse {
            Ok(json!(self.services.read_mail(id, mail).await?))
        }
        async fn delete_mail(&self, id: Identity, mail: u64) -> ApiResponse {
            Ok(json!({"deleted":self.services.delete_mail(id, mail).await?}))
        }
    }
}
