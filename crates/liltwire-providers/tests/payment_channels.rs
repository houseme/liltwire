//! Offline protocol fixtures. Keys and trust roots are generated only for these tests.
#![cfg(any(
    feature = "payment-alipay",
    feature = "payment-apple",
    feature = "payment-douyin",
    feature = "payment-quicksdk",
    feature = "payment-wechat-mini",
    feature = "payment-wechat-pay",
))]

#[cfg(any(
    feature = "payment-alipay",
    feature = "payment-apple",
    feature = "payment-wechat-pay"
))]
use base64::{Engine, engine::general_purpose::STANDARD};
use liltwire_providers::{ProviderError, ProviderName, ProviderResult, payment::*};
#[cfg(any(feature = "payment-alipay", feature = "payment-wechat-pay"))]
use rcgen::{KeyPair, PKCS_RSA_SHA256, SigningKey};

async fn registered(
    name: &str,
    channel: impl PaymentProvider + 'static,
    mut expected: PaymentCapabilities,
) -> ProviderResult<PaymentRegistry> {
    let registry = PaymentRegistry::new();
    registry.register(channel)?;
    let info = registry.providers()?.pop().unwrap();
    expected.notification = true;
    assert_eq!(info.name.as_str(), name);
    assert_eq!(info.capabilities, expected);
    let refund = RefundRequest {
        payment: PaymentLookup::merchant("order-9"),
        merchant_refund_id: "refund-1".into(),
        amount: Money::new("CNY", 195)?,
        reason: None,
    };
    assert!(matches!(
        registry.refund(name, refund).await,
        Err(ProviderError::Unsupported)
    ));
    Ok(registry)
}

fn post(body: String) -> NotificationRequest {
    NotificationRequest::new(
        http::Method::POST,
        "/notify".parse().unwrap(),
        http::HeaderMap::new(),
        body,
    )
}

async fn check_callback(
    registry: &PaymentRegistry,
    channel: &str,
    callback: NotificationRequest,
) -> ProviderResult<()> {
    let replay = MemoryReplayProtectionStore::default();
    let verify = |request| {
        verify_order_notification(
            registry,
            channel,
            request,
            &replay,
            std::time::Duration::from_secs(60),
            async |_: &PaymentEvent| {
                Ok(ExpectedPayment {
                    provider: ProviderName::parse(channel)?,
                    merchant_order_id: "order-9".into(),
                    provider_order_id: Some("txn-5".into()),
                    amount: Money::new("CNY", 195)?,
                    quantity: 1,
                    product_id: matches!(channel, "apple" | "wechatmini").then(|| "cat".into()),
                })
            },
        )
    };
    let event = verify(callback.clone()).await?;
    assert_eq!(event.status, PaymentStatus::Succeeded);
    assert_eq!(event.merchant_order_id, "order-9");
    assert_eq!(event.provider_order_id, "txn-5");
    assert_eq!(event.amount, Money::new("CNY", 195)?);
    assert!(matches!(
        verify(callback).await,
        Err(ProviderError::AlreadyProcessed)
    ));
    Ok(())
}

#[cfg(feature = "payment-alipay")]
#[tokio::test]
async fn alipay_app_checkout_and_rsa2_notification() -> ProviderResult<()> {
    let merchant = KeyPair::generate_for(&PKCS_RSA_SHA256).unwrap();
    let platform = KeyPair::generate_for(&PKCS_RSA_SHA256).unwrap();
    let config =
        AlipayConfig::production("game", merchant.serialize_pem(), platform.public_key_pem());
    let registry = registered(
        "alipay",
        AlipayPayment::new(config)?,
        PaymentCapabilities {
            checkout: true,
            query: true,
            ..Default::default()
        },
    )
    .await?;
    let order = CheckoutRequest::new("order-9", Money::new("CNY", 195)?, "Cat");
    let ClientPayload::AppParameters(params) =
        registry.checkout("alipay", order).await?.client_payload
    else {
        panic!("expected a signed native app order");
    };
    assert!(params.contains("method=alipay.trade.app.pay") && params.contains("sign_type=RSA2"));
    let fields = "app_id=game&out_trade_no=order-9&total_amount=1.95&trade_no=txn-5&trade_status=TRADE_SUCCESS";
    let signature = STANDARD
        .encode(platform.sign(fields.as_bytes()).unwrap())
        .replace('+', "%2B");
    let body = format!("{fields}&sign_type=RSA2&sign={signature}");
    let altered = post(body.replace("1.95", "1.96"));
    assert!(matches!(
        registry
            .provider("alipay")?
            .verify_notification(altered)
            .await,
        Err(ProviderError::InvalidSignature)
    ));
    check_callback(&registry, "alipay", post(body)).await
}

#[cfg(feature = "payment-douyin")]
#[tokio::test]
async fn douyin_checks_the_original_message_bytes() -> ProviderResult<()> {
    let config = DouyinConfig::new("demo-callback-token-1", "game", "demo-app-secret");
    let registry = registered(
        "douyin",
        DouyinPayment::new(config)?,
        PaymentCapabilities {
            query: true,
            ..Default::default()
        },
    )
    .await?;
    // SHA-1 over the sorted timestamp, callback token, nonce and exact message.
    let body = serde_json::json!({
        "timestamp":"1730000000", "nonce":"wire",
        "msg":r#"{"appid":"game","cp_orderno":"order-9","order_no_channel":"txn-5","amount_cent":195}"#,
        "signature":"f63c9d693088d3fe61b7cacb9d555b6a9309c8f6"
    }).to_string();
    let altered = post(body.replace(":195", ": 195"));
    assert!(matches!(
        registry
            .provider("douyin")?
            .verify_notification(altered)
            .await,
        Err(ProviderError::InvalidSignature)
    ));
    check_callback(&registry, "douyin", post(body)).await
}

#[cfg(feature = "payment-quicksdk")]
#[tokio::test]
async fn quicksdk_decodes_the_callback_and_checks_its_environment() -> ProviderResult<()> {
    let xml = concat!(
        "<quicksdk_message><message><is_test>1</is_test><channel_uid>player</channel_uid>",
        "<game_order>order-9</game_order><order_no>txn-5</order_no>",
        "<amount>1.95</amount><status>0</status></message></quicksdk_message>"
    );
    let mut body = String::from("nt_data=");
    for byte in xml.bytes() {
        use std::fmt::Write;
        write!(body, "@{}", byte + 13).unwrap();
    }
    body.push_str("&sign=signed&md5Sign=f5d38cb35f2798f76cbd7fc426ab9423");
    let prod = QuickSdkPayment::new("demo-key", vec![13], false)?;
    assert!(matches!(
        prod.verify_notification(post(body.clone())).await,
        Err(ProviderError::InvalidResponse(_))
    ));
    let test = QuickSdkPayment::new("demo-key", vec![13], true)?;
    let registry = registered("quicksdk", test, PaymentCapabilities::default()).await?;
    check_callback(&registry, "quicksdk", post(body)).await
}

#[cfg(feature = "payment-wechat-mini")]
#[tokio::test]
async fn mini_game_uses_a_per_checkout_session_key_and_signed_delivery() -> ProviderResult<()> {
    let config = WechatMiniConfig::new("game", "demo-application-key", "offer");
    let registry = registered(
        "wechatmini",
        WechatMiniPayment::new(config)?,
        PaymentCapabilities {
            checkout: true,
            ..Default::default()
        },
    )
    .await?;
    let mut order = CheckoutRequest::new("order-9", Money::new("CNY", 195)?, "Cat");
    order.product_id = Some("cat".into());
    assert!(matches!(
        registry.checkout("wechatmini", order.clone()).await,
        Err(ProviderError::InvalidRequest(_))
    ));
    let order = order.with_provider_options(WechatMiniCheckoutOptions {
        session_key: "demo-session-key".into(),
        platform: "ios".into(),
        attach: None,
    })?;
    let ClientPayload::Json(payload) = registry.checkout("wechatmini", order).await?.client_payload
    else {
        panic!("expected Mini Game checkout data");
    };
    assert!(!payload.to_string().contains("demo-session-key"));
    assert_eq!(payload["signature"].as_str().unwrap().len(), 64);
    // HMAC-SHA256 of Event + "&" + Payload.
    let body = serde_json::json!({
        "Event": "xpay_goods_deliver_notify",
        "MiniGame": {
            "Payload": r#"{"GoodsInfo":{"ProductId":"cat","Quantity":1,"ActualPrice":195},"WeChatPayInfo":{"MchOrderNo":"order-9","TransactionId":"txn-5"}}"#,
            "PayEventSig": "460d5dba17e3a5b1039fca0d1fe9dfae80691bec6fe66121ddf8c06ef3b95263"
        }
    });
    check_callback(&registry, "wechatmini", post(body.to_string())).await
}

#[cfg(feature = "payment-wechat-pay")]
#[tokio::test]
async fn wechat_pay_verifies_the_signature_and_decrypts_the_resource() -> ProviderResult<()> {
    use aws_lc_rs::aead::{AES_256_GCM, Aad, LessSafeKey, Nonce, UnboundKey};
    let merchant = KeyPair::generate_for(&PKCS_RSA_SHA256).unwrap();
    let platform = KeyPair::generate_for(&PKCS_RSA_SHA256).unwrap();
    let key = "0123456789abcdef0123456789abcdef";
    let config = WechatPayConfig::new("merchant", "game", "https://example.invalid/notify")
        .with_merchant_identity("merchant-key", key, merchant.serialize_pem())
        .with_wechat_identity("platform-key", platform.public_key_pem());
    let registry = registered(
        "wechatpay",
        WechatPayPayment::new(config)?,
        PaymentCapabilities {
            checkout: true,
            query: true,
            ..Default::default()
        },
    )
    .await?;
    let mut encrypted = serde_json::json!({
        "appid":"game", "mchid":"merchant", "out_trade_no":"order-9", "transaction_id":"txn-5",
        "trade_state":"SUCCESS", "amount": {"total":195, "currency":"CNY"}
    })
    .to_string()
    .into_bytes();
    let cipher = LessSafeKey::new(UnboundKey::new(&AES_256_GCM, key.as_bytes()).unwrap());
    cipher
        .seal_in_place_append_tag(
            Nonce::assume_unique_for_key(*b"nonce-123456"),
            Aad::from(b"transaction"),
            &mut encrypted,
        )
        .unwrap();
    let body = serde_json::json!({"id":"event", "resource":{
        "associated_data":"transaction", "nonce":"nonce-123456", "ciphertext":STANDARD.encode(encrypted)
    }}).to_string();
    let signed = platform
        .sign(format!("1730000000\nwire\n{body}\n").as_bytes())
        .unwrap();
    let mut callback = post(body);
    callback
        .headers
        .insert("wechatpay-timestamp", "1730000000".parse().unwrap());
    callback
        .headers
        .insert("wechatpay-nonce", "wire".parse().unwrap());
    callback.headers.insert(
        "wechatpay-signature",
        STANDARD.encode(signed).parse().unwrap(),
    );
    callback
        .headers
        .insert("wechatpay-serial", "old-key".parse().unwrap());
    assert!(matches!(
        registry
            .provider("wechatpay")?
            .verify_notification(callback.clone())
            .await,
        Err(ProviderError::InvalidSignature)
    ));
    callback
        .headers
        .insert("wechatpay-serial", "platform-key".parse().unwrap());
    check_callback(&registry, "wechatpay", callback).await
}

#[cfg(feature = "payment-apple")]
#[tokio::test]
async fn apple_purchase_and_nested_notification_use_the_trust_root() -> ProviderResult<()> {
    use aws_lc_rs::{
        rand::SystemRandom,
        signature::{ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair},
    };
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use rcgen::{
        BasicConstraints, CertificateParams, CertifiedIssuer, CustomExtension, DnType, IsCa,
        PKCS_ECDSA_P256_SHA256,
    };
    use serde_json::json;

    // The test issuer and the app's signing key are independent.
    let p256 = || rcgen::KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256).unwrap();
    let mut root = CertificateParams::default();
    root.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    root.distinguished_name
        .push(DnType::CommonName, "Test Root");
    let untrusted = CertifiedIssuer::self_signed(root.clone(), p256()).unwrap();
    let ca = CertifiedIssuer::self_signed(root, p256()).unwrap();
    let mut intermediate = CertificateParams::default();
    intermediate.is_ca = IsCa::Ca(BasicConstraints::Constrained(0));
    intermediate
        .distinguished_name
        .push(DnType::CommonName, "Test WWDR");
    intermediate
        .custom_extensions
        .push(CustomExtension::from_oid_content(
            &[1, 2, 840, 113635, 100, 6, 2, 1],
            vec![5, 0],
        ));
    let issuer = CertifiedIssuer::signed_by(intermediate, p256(), &ca).unwrap();
    let leaf_key = p256();
    let mut params = CertificateParams::default();
    let other = params.clone().signed_by(&leaf_key, &issuer).unwrap();
    params
        .custom_extensions
        .push(CustomExtension::from_oid_content(
            &[1, 2, 840, 113635, 100, 6, 11, 1],
            vec![5, 0],
        ));
    let leaf = params.signed_by(&leaf_key, &issuer).unwrap();
    let key = EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, leaf_key.serialized_der())
        .unwrap();
    let jws = |cert: &rcgen::Certificate, value: &serde_json::Value| {
        let header = json!({"alg":"ES256", "x5c":[
            STANDARD.encode(cert.der()), STANDARD.encode(issuer.der()), STANDARD.encode(ca.der())]});
        let message = format!(
            "{}.{}",
            URL_SAFE_NO_PAD.encode(header.to_string()),
            URL_SAFE_NO_PAD.encode(value.to_string())
        );
        let sig = key.sign(&SystemRandom::new(), message.as_bytes()).unwrap();
        format!("{message}.{}", URL_SAFE_NO_PAD.encode(sig.as_ref()))
    };
    let config = AppleConfig::new(
        "issuer",
        "test.game",
        "app-key",
        p256().serialize_pem(),
        AppleEnvironment::Production,
    )
    .with_app_apple_id(1);
    assert!(matches!(
        ApplePayment::new(config.clone()),
        Err(ProviderError::Config(_))
    ));
    let wrong_root = ApplePayment::new(
        config
            .clone()
            .with_trusted_roots(vec![untrusted.der().to_vec()]),
    )?;
    let channel = ApplePayment::new(config.with_trusted_roots(vec![ca.der().to_vec()]))?;
    let registry = registered(
        "apple",
        channel,
        PaymentCapabilities {
            purchase: true,
            ..Default::default()
        },
    )
    .await?;
    let transaction = jws(
        &leaf,
        &json!({
            "transactionId":"txn-5", "productId":"cat", "bundleId":"test.game", "environment":"Production",
            "storefront":"CHN", "quantity":1, "price":1950, "currency":"CNY"
        }),
    );
    let purchase = registry
        .verify_purchase(
            "apple",
            PurchaseRequest {
                merchant_order_id: "order-9".into(),
                product_id: Some("cat".into()),
                purchase_token: transaction.clone(),
            },
        )
        .await?;
    assert_eq!(purchase.provider_order_id, "txn-5");
    assert_eq!(purchase.amount, Money::new("CNY", 195)?);
    let mut claims = json!({
        "notificationType":"ONE_TIME_CHARGE", "notificationUUID":"event", "signedDate":1730000000000_i64,
        "data":{"appAppleId":1, "bundleId":"test.game", "environment":"Production", "signedTransactionInfo":transaction}
    });
    let callback = |signed: String| post(json!({"signedPayload":signed}).to_string());
    let apple = registry.provider("apple")?;
    assert!(matches!(
        apple
            .verify_notification(callback(jws(&other, &claims)))
            .await,
        Err(ProviderError::InvalidSignature)
    ));
    let signed = jws(&leaf, &claims);
    let good = callback(signed.clone());
    assert!(matches!(
        wrong_root.verify_notification(good.clone()).await,
        Err(ProviderError::InvalidSignature)
    ));
    let (message, _) = signed.rsplit_once('.').unwrap();
    let tampered = callback(format!("{message}.{}", URL_SAFE_NO_PAD.encode([0_u8; 64])));
    assert!(matches!(
        apple.verify_notification(tampered).await,
        Err(ProviderError::InvalidSignature)
    ));
    claims["data"]["appAppleId"] = json!(2);
    assert!(matches!(
        apple
            .verify_notification(callback(jws(&leaf, &claims)))
            .await,
        Err(ProviderError::InvalidResponse(_))
    ));
    claims["data"]["appAppleId"] = json!(1);
    claims["data"]["signedTransactionInfo"] = json!("123456");
    assert!(matches!(
        apple
            .verify_notification(callback(jws(&leaf, &claims)))
            .await,
        Err(ProviderError::InvalidSignature)
    ));
    check_callback(&registry, "apple", good).await
}
