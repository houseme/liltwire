//! StoreKit transaction notifications use the signed field `notificationUUID`.
//! The original JWS must be verified before decoding that field or its nested transaction.

use super::{
    AppleConfig, AppleEnvironment, NotificationRequest, PaymentCapabilities, PaymentEvent,
    PaymentProvider, PaymentStatus, Purchase, PurchaseRequest,
};
use crate::{ProviderError, ProviderResult, async_trait};
use aws_lc_rs::signature::{ECDSA_P256_SHA256_FIXED, UnparsedPublicKey};
use base64::{
    Engine,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use serde::Deserialize;
use std::time::{Duration, UNIX_EPOCH};
use x509_parser::{asn1_rs::oid, prelude::*};

/// App Store purchases and transaction-bearing V2 notifications.
///
/// Configure only Apple StoreKit trust roots. Client-supplied JWS and
/// notifications require a currently valid signing chain. Verification is
/// offline (no OCSP). Explicit purchase lookups by transaction ID use the
/// App Store API. The transaction decoder supports CNY purchases in CHN.
pub struct ApplePayment {
    transactions: elura_providers::payment::ApplePayment,
    roots: Vec<Vec<u8>>,
    bundle_id: String,
    app_id: Option<i64>,
    environment: &'static str,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Notification {
    #[serde(rename = "notificationUUID")]
    id: String,
    notification_type: String,
    signed_date: u64,
    data: Data,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Data {
    app_apple_id: Option<i64>,
    bundle_id: String,
    environment: String,
    signed_transaction_info: String,
}

impl ApplePayment {
    /// Validate the application, App Store API key, and pinned DER roots.
    pub fn new(config: AppleConfig) -> ProviderResult<Self> {
        let environment = match config.environment {
            AppleEnvironment::Production => "Production",
            AppleEnvironment::Sandbox => "Sandbox",
            _ => return Err(ProviderError::Unsupported),
        };
        Ok(Self {
            environment,
            roots: config.trusted_roots_der.clone(),
            bundle_id: config.bundle_id.clone(),
            app_id: config.app_apple_id,
            transactions: elura_providers::payment::ApplePayment::new(config)?,
        })
    }

    // Require the StoreKit leaf and WWDR intermediate profiles, not just
    // any certificates issued under a trusted Apple root.
    fn signing_key(&self, encoded: &str) -> ProviderResult<Vec<u8>> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Header {
            alg: String,
            x5c: [String; 3],
        }
        let invalid = || ProviderError::InvalidSignature;
        let bytes = URL_SAFE_NO_PAD.decode(encoded).map_err(|_| invalid())?;
        let header: Header = serde_json::from_slice(&bytes).map_err(|_| invalid())?;
        if header.alg != "ES256" {
            return Err(invalid());
        }
        let [leaf, issuer, root] = header
            .x5c
            .map(|value| STANDARD.decode(value).map_err(|_| invalid()));
        let (leaf, issuer, root) = (leaf?, issuer?, root?);
        if !self.roots.contains(&root) {
            return Err(invalid());
        }
        let [leaf, issuer, root] = [&leaf, &issuer, &root].map(|der| {
            let (tail, cert) = X509Certificate::from_der(der).map_err(|_| invalid())?;
            if !tail.is_empty() || !cert.validity().is_valid() {
                return Err(invalid());
            }
            Ok(cert)
        });
        let (leaf, issuer, root) = (leaf?, issuer?, root?);
        if leaf.is_ca()
            || !issuer.is_ca()
            || !root.is_ca()
            || leaf.issuer() != issuer.subject()
            || issuer.issuer() != root.subject()
            || leaf
                .get_extension_unique(&oid!(1.2.840.113635.100.6.11.1))
                .ok()
                .flatten()
                .is_none()
            || issuer
                .get_extension_unique(&oid!(1.2.840.113635.100.6.2.1))
                .ok()
                .flatten()
                .is_none()
            || leaf
                .key_usage()
                .map_err(|_| invalid())?
                .is_some_and(|ext| !ext.value.digital_signature())
            || issuer
                .key_usage()
                .map_err(|_| invalid())?
                .is_some_and(|ext| !ext.value.key_cert_sign())
        {
            return Err(invalid());
        }
        issuer
            .verify_signature(Some(root.public_key()))
            .map_err(|_| invalid())?;
        leaf.verify_signature(Some(issuer.public_key()))
            .map_err(|_| invalid())?;
        Ok(leaf.public_key().subject_public_key.data.to_vec())
    }

    fn notification(&self, token: &str) -> ProviderResult<Notification> {
        let (message, signature) = token
            .rsplit_once('.')
            .ok_or(ProviderError::InvalidSignature)?;
        let (header, payload) = message
            .split_once('.')
            .ok_or(ProviderError::InvalidSignature)?;
        let signature = URL_SAFE_NO_PAD
            .decode(signature)
            .map_err(|_| ProviderError::InvalidSignature)?;
        UnparsedPublicKey::new(&ECDSA_P256_SHA256_FIXED, self.signing_key(header)?)
            .verify(message.as_bytes(), &signature)
            .map_err(|_| ProviderError::InvalidSignature)?;
        let bytes = URL_SAFE_NO_PAD
            .decode(payload)
            .map_err(|_| ProviderError::InvalidSignature)?;
        let event: Notification = serde_json::from_slice(&bytes)
            .map_err(|_| ProviderError::InvalidResponse("invalid App Store notification".into()))?;
        if event.id.trim().is_empty()
            || event.id.len() > 512
            || event.data.bundle_id != self.bundle_id
            || event.data.environment != self.environment
            || self
                .app_id
                .is_some_and(|id| Some(id) != event.data.app_apple_id)
        {
            return Err(ProviderError::InvalidResponse(
                "App Store notification mismatch".into(),
            ));
        }
        Ok(event)
    }
}

#[async_trait]
impl PaymentProvider for ApplePayment {
    fn name(&self) -> &str {
        "apple"
    }

    fn capabilities(&self) -> PaymentCapabilities {
        self.transactions.capabilities()
    }

    async fn verify_purchase(&self, request: PurchaseRequest) -> ProviderResult<Purchase> {
        request.validate()?;
        let token = request.purchase_token.trim();
        if let Some((header, _)) = token.split_once('.') {
            if token.split('.').count() != 3 {
                return Err(ProviderError::InvalidSignature);
            }
            self.signing_key(header)?;
        } else if !token.bytes().all(|b| b.is_ascii_digit()) {
            return Err(ProviderError::InvalidRequest(
                "invalid transaction ID".into(),
            ));
        }
        self.transactions.verify_purchase(request).await
    }

    async fn verify_notification(
        &self,
        request: NotificationRequest,
    ) -> ProviderResult<PaymentEvent> {
        #[derive(Deserialize)]
        struct Body {
            #[serde(rename = "signedPayload")]
            signed_payload: String,
        }
        request.validate()?;
        let body: Body = serde_json::from_slice(&request.body)
            .map_err(|_| ProviderError::InvalidRequest("invalid App Store body".into()))?;
        let event = self.notification(&body.signed_payload)?;
        let token = event.data.signed_transaction_info;
        // A notification must carry a signed transaction. Never interpret
        // nested data as a request to fetch a transaction over the network.
        if !token.contains('.') {
            return Err(ProviderError::InvalidSignature);
        }
        let purchase = self
            .verify_purchase(PurchaseRequest {
                merchant_order_id: event.id.clone(),
                product_id: None,
                purchase_token: token,
            })
            .await?;
        let status = match event.notification_type.as_str() {
            _ if purchase.status == PaymentStatus::Refunded => PaymentStatus::Refunded,
            "ONE_TIME_CHARGE" | "SUBSCRIBED" | "DID_RENEW" => PaymentStatus::Succeeded,
            "REFUND" | "REVOKE" => PaymentStatus::Refunded,
            "EXPIRED" | "GRACE_PERIOD_EXPIRED" => PaymentStatus::Closed,
            "DID_FAIL_TO_RENEW" => PaymentStatus::Failed,
            _ => PaymentStatus::Pending,
        };
        Ok(PaymentEvent {
            event_id: event.id,
            merchant_order_id: String::new(),
            provider_order_id: purchase.provider_order_id,
            original_provider_order_id: purchase.original_provider_order_id,
            payer_id: purchase.app_account_token,
            product_id: Some(purchase.product_id),
            quantity: purchase.quantity,
            amount: purchase.amount,
            status,
            environment: Some(purchase.environment),
            occurred_at: UNIX_EPOCH.checked_add(Duration::from_millis(event.signed_date)),
        })
    }
}
