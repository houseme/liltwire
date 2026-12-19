//! Exercise the public provider API without sending credentials to external services.
#![cfg(feature = "identity")]

use liltwire_providers::{
    ProviderError, ProviderResult, StoreResult, async_trait,
    identity::{
        CodeCredential, CodeExchangeConfig, CodeExchangeProvider, DouyinIdentity, GuestCredential,
        GuestProvider, IdentityRegistry, OAuth2Config, OAuth2Provider, PasswordCredential,
        PasswordCredentialStore, PasswordProvider, PlatformIdentityConfig, Principal,
        QuickSdkCredential, QuickSdkIdentity, QuickSdkIdentityConfig, WechatIdentity,
        WechatMiniIdentity, hash_password,
    },
};
use serde_json::json;
use std::time::Duration;

#[tokio::test]
async fn guest_rotation_preserves_only_trusted_tokens() -> ProviderResult<()> {
    assert!(GuestProvider::new([1; 31]).is_err());
    let old = GuestProvider::new([1; 32])?.issue("device", Duration::from_secs(60))?;
    let registry = IdentityRegistry::new();
    registry.register(GuestProvider::new_rotating([2; 32], [[1; 32]])?)?;
    assert!(matches!(
        registry.register(GuestProvider::new([3; 32])?),
        Err(ProviderError::Config(_))
    ));
    let identity = registry
        .authenticate(" GUEST ", GuestCredential::new(&old))
        .await?;
    assert_eq!(identity.provider.as_str(), "guest");
    assert_eq!(identity.subject, "device");
    let extra = json!({"token": old, "subject": "another-device"});
    assert!(matches!(
        registry.authenticate("guest", extra).await,
        Err(ProviderError::InvalidCredentials)
    ));

    let retired = IdentityRegistry::new();
    retired.register(GuestProvider::new([2; 32])?)?;
    assert!(matches!(
        retired
            .authenticate("guest", GuestCredential::new(old))
            .await,
        Err(ProviderError::InvalidCredentials)
    ));
    Ok(())
}

struct Passwords(String);

#[async_trait]
impl PasswordCredentialStore for Passwords {
    async fn find_password_hash(&self, username: &str) -> StoreResult<Option<String>> {
        Ok((username == "alice").then(|| self.0.clone()))
    }

    async fn create_password_account(&self, _: &str, _: &str) -> StoreResult<Principal> {
        panic!("authentication must never create an account")
    }
}

#[tokio::test]
async fn passwords_use_normalized_lookup_and_uniform_denials() -> ProviderResult<()> {
    let password = "local test phrase";
    let registry = IdentityRegistry::new();
    registry.register(PasswordProvider::new(Passwords(hash_password(password)?))?)?;
    let credential = PasswordCredential::new(" Alice ", password);
    let identity = registry.authenticate("password", credential).await?;
    assert_eq!(identity.subject, "alice");
    for (name, phrase) in [("alice", "incorrect phrase"), ("unknown", password)] {
        let credential = PasswordCredential::new(name, phrase);
        assert!(matches!(
            registry.authenticate("password", credential).await,
            Err(ProviderError::InvalidCredentials)
        ));
    }
    Ok(())
}

#[test]
fn oauth_requires_https_and_sends_only_the_pkce_challenge() -> ProviderResult<()> {
    let mut config = OAuth2Config::new(
        "example",
        "client",
        "http://game.invalid/login",
        "https://id.invalid/auth",
        "https://id.invalid/token",
        "https://id.invalid/userinfo",
        "sub",
    );
    assert!(OAuth2Provider::new(config.clone()).is_err());
    config.redirect_uri = "https://game.invalid/login".into();
    let provider = OAuth2Provider::new(config)?;
    // RFC 7636, Appendix B.
    let verifier = "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk";
    let url = provider.authorization_url("state&next", verifier)?;
    assert!(url.contains("state=state%26next"));
    assert!(url.contains("code_challenge_method=S256"));
    assert!(url.contains("code_challenge=E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM"));
    assert!(!url.contains(verifier));
    assert!(provider.authorization_url("state", "short").is_err());
    Ok(())
}

#[tokio::test]
async fn platform_providers_reject_client_asserted_identity() -> ProviderResult<()> {
    let registry = IdentityRegistry::new();
    let platform = PlatformIdentityConfig::new("client", "fixture");
    registry.register(WechatIdentity::new(platform.clone())?)?;
    registry.register(WechatMiniIdentity::new(platform.clone())?)?;
    registry.register(DouyinIdentity::new(platform)?)?;
    registry.register(QuickSdkIdentity::new(QuickSdkIdentityConfig::new(
        "https://id.invalid/quicksdk",
    ))?)?;
    let mut exchange = CodeExchangeConfig::new(
        "company",
        "http://id.invalid/exchange",
        "client",
        "fixture",
        "subject",
    );
    assert!(CodeExchangeProvider::new(exchange.clone()).is_err());
    exchange.endpoint = "https://id.invalid/exchange".into();
    registry.register(CodeExchangeProvider::new(exchange)?)?;
    for provider in ["wechat", "wechat_mini", "douyin", "quicksdk", "company"] {
        let credential = json!({"subject": "alice", "access_token": "unverified"});
        assert!(matches!(
            registry.authenticate(provider, credential).await,
            Err(ProviderError::InvalidCredentials)
        ));
    }
    Ok(())
}

#[tokio::test]
async fn platform_exchange_normalizes_only_verified_fields()
-> Result<(), Box<dyn std::error::Error>> {
    use bytes::Bytes;
    use http_body_util::{BodyExt, Full};
    use hyper::{Request, Response, body::Incoming, server::conn::http1, service::service_fn};
    use hyper_util::rt::TokioIo;

    async fn respond(request: Request<Incoming>) -> Result<Response<Full<Bytes>>, hyper::Error> {
        let query = request.uri().query().unwrap_or_default();
        let (status, text) = match request.uri().path() {
            "/web" => {
                assert!(query.contains("&code=web-code&"));
                (
                    200,
                    r#"{"openid":"user","unionid":"group","access_token":"never-return"}"#,
                )
            }
            "/mini" => {
                assert!(query.contains("&js_code=mini-code&"));
                (
                    200,
                    r#"{"openid":"user","unionid":"group","session_key":"never-return"}"#,
                )
            }
            "/douyin" => {
                let body = request.into_body().collect().await?.to_bytes();
                let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
                assert_eq!(json["code"], "douyin-code");
                (
                    200,
                    r#"{"err_no":0,"data":{"openid":"user","unionid":"group"}}"#,
                )
            }
            "/quick" => {
                assert!(query.contains("token=fixture"));
                (200, "1")
            }
            "/busy" => (429, ""),
            "/denied" => (200, r#"{"errcode":1,"openid":"must-not-authenticate"}"#),
            "/oversize" => (200, r#"{"openid":"too-long"}"#),
            path => panic!("unexpected exchange endpoint {path}"),
        };
        Ok(Response::builder()
            .status(status)
            .body(Full::new(Bytes::from_static(text.as_bytes())))
            .unwrap())
    }

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let server = tokio::spawn(async move {
        for _ in 0..7 {
            let (stream, _) = listener.accept().await.unwrap();
            http1::Builder::new()
                .keep_alive(false)
                .serve_connection(TokioIo::new(stream), service_fn(respond))
                .await
                .unwrap();
        }
    });
    let config = |path: &str| {
        let mut config = PlatformIdentityConfig::new("game", "fixture");
        config.endpoint = format!("http://{address}/{path}");
        config.allow_insecure_endpoint = true; // The fixture listens only on loopback.
        config
    };
    let registry = IdentityRegistry::new();
    registry.register(WechatIdentity::new(config("web"))?)?;
    registry.register(WechatMiniIdentity::new(config("mini"))?)?;
    registry.register(DouyinIdentity::new(config("douyin"))?)?;
    for (name, code) in [
        ("wechat", "web-code"),
        ("wechat_mini", "mini-code"),
        ("douyin", "douyin-code"),
    ] {
        let identity = registry
            .authenticate(name, CodeCredential::new(code))
            .await?;
        assert_eq!(identity.subject, "user");
        assert_eq!(identity.union_id.as_deref(), Some("group"));
        assert!(identity.attributes.is_empty());
    }
    let mut quick = QuickSdkIdentityConfig::new(format!("http://{address}/quick"));
    quick.allow_insecure_endpoint = true;
    registry.register(QuickSdkIdentity::new(quick)?)?;
    let identity = registry
        .authenticate(
            "quicksdk",
            QuickSdkCredential {
                token: "fixture".into(),
                uid: "user".into(),
                channel_code: "channel".into(),
                product_code: None,
            },
        )
        .await?;
    assert_eq!(identity.subject, "channel:user");
    assert!(!identity.attributes.contains_key("token"));

    for (path, expected) in [
        ("busy", "provider_rate_limited"),
        ("denied", "invalid_credentials"),
        ("oversize", "invalid_provider_response"),
    ] {
        let registry = IdentityRegistry::new();
        let mut platform = config(path);
        if path == "oversize" {
            platform.max_response_bytes = 8;
        }
        registry.register(WechatIdentity::new(platform)?)?;
        let error = registry
            .authenticate("wechat", CodeCredential::new("test"))
            .await
            .unwrap_err();
        assert_eq!(error.code(), expected);
        assert_eq!(error.is_retryable(), path == "busy");
    }
    tokio::time::timeout(Duration::from_secs(3), server).await??;
    Ok(())
}

#[cfg(feature = "notification-alisms")]
#[tokio::test]
async fn alisms_requires_a_template_for_the_requested_purpose() -> ProviderResult<()> {
    use liltwire_providers::{
        identity::OtpSender,
        notification::{AliSmsConfig, AliSmsSender},
    };

    let mut config = AliSmsConfig::new("key", "local-test-secret", "Game", Default::default());
    assert!(AliSmsSender::new(config.clone()).is_err());
    config.templates.insert("login".into(), "SMS_LOGIN".into());
    config.endpoint = "https://sms.invalid/".into();
    let sender = AliSmsSender::new(config)?;
    assert!(matches!(
        sender
            .send_code("+12025550123", "123456", "bind_phone")
            .await,
        Err(ProviderError::Config(_))
    ));
    Ok(())
}
