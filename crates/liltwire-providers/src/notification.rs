//! Single-recipient OTP delivery through Alibaba Cloud SendSms (ACS3).
//! Disable URL logging in the HTTP stack and proxies. RPC query parameters
//! include both the phone number and the code. A timeout leaves delivery unknown.

use crate::{ProviderError, ProviderResult, async_trait, identity::OtpSender};
use hmac::{Hmac, KeyInit, Mac};
use http::{HeaderMap, HeaderValue, StatusCode, header::AUTHORIZATION};
use reqwest::{Client, Response, Url};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{collections::HashMap, time::Duration};
use zeroize::Zeroizing;

const MAX_RESPONSE: usize = 64 * 1024;

/// Server-side credentials and approved templates. Use one entry per OTP
/// purpose. Each template must accept a single string variable named `code`.
#[derive(Clone)]
pub struct AliSmsConfig {
    access_key_id: String,
    access_key_secret: Zeroizing<String>,
    /// Trusted HTTPS origin for the SendSms API, without a path or query.
    pub endpoint: String,
    /// Alibaba Cloud region identifier.
    pub region_id: String,
    /// Approved SMS signature name.
    pub sign_name: String,
    /// Purpose to template code, for example `login` to `SMS_123456789`.
    pub templates: HashMap<String, String>,
    /// Total timeout including connection and response reads.
    pub timeout: Duration,
}

impl AliSmsConfig {
    /// Use the China endpoint in Hangzhou and a ten-second request timeout.
    pub fn new(
        access_key_id: impl Into<String>,
        access_key_secret: impl Into<String>,
        sign_name: impl Into<String>,
        templates: HashMap<String, String>,
    ) -> Self {
        Self {
            access_key_id: access_key_id.into(),
            access_key_secret: Zeroizing::new(access_key_secret.into()),
            endpoint: "https://dysmsapi.aliyuncs.com/".into(),
            region_id: "cn-hangzhou".into(),
            sign_name: sign_name.into(),
            templates,
            timeout: Duration::from_secs(10),
        }
    }
}

/// Reusable HTTPS sender. A successful send means acceptance by Alibaba Cloud.
/// SendSms has no automatic retries here because it is not idempotent.
pub struct AliSmsSender {
    config: AliSmsConfig,
    endpoint: Url,
    client: Client,
}

impl AliSmsSender {
    /// Validate configuration before any network operation.
    pub fn new(config: AliSmsConfig) -> ProviderResult<Self> {
        let endpoint = Url::parse(&config.endpoint)
            .map_err(|_| ProviderError::Config("invalid SMS endpoint".into()))?;
        let identifier = |s: &str| {
            !s.is_empty()
                && s.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
        };
        if endpoint.scheme() != "https"
            || !endpoint.username().is_empty()
            || endpoint.password().is_some()
            || endpoint.path() != "/"
            || endpoint.query().is_some()
            || endpoint.fragment().is_some()
            || !identifier(&config.access_key_id)
            || config.access_key_secret.len() < 16
            || !config
                .access_key_secret
                .bytes()
                .all(|b| b.is_ascii_graphic())
            || !identifier(&config.region_id)
            || config.sign_name.trim().is_empty()
            || config.sign_name.chars().any(char::is_control)
            || config.templates.is_empty()
            || config.templates.iter().any(|(purpose, code)| {
                purpose.len() > 64 || !identifier(purpose) || !identifier(code)
            })
            || config.timeout.is_zero()
            || std::time::Instant::now()
                .checked_add(config.timeout)
                .is_none()
        {
            return Err(ProviderError::Config("invalid SMS configuration".into()));
        }
        let client = Client::builder()
            .https_only(true)
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .timeout(config.timeout)
            .build()
            .map_err(|_| ProviderError::Unavailable)?;
        Ok(Self {
            config,
            endpoint,
            client,
        })
    }

    fn sms_url(&self, phone: &str, code: &str, purpose: &str) -> ProviderResult<Url> {
        if !(8..=16).contains(&phone.len())
            || !phone.starts_with('+')
            || phone.starts_with("+0")
            || !phone[1..].bytes().all(|b| b.is_ascii_digit())
            || !(4..=10).contains(&code.len())
            || !code.bytes().all(|b| b.is_ascii_digit())
        {
            return Err(ProviderError::InvalidCredentials);
        }
        let template = self
            .config
            .templates
            .get(purpose)
            .ok_or_else(|| ProviderError::Config("missing SMS template".into()))?;
        let mut url = self.endpoint.clone();
        // Keep names in ASCII order and convert form encoding to RFC 3986
        // before signing the exact bytes used on the wire.
        url.query_pairs_mut()
            .append_pair("PhoneNumbers", phone)
            .append_pair("RegionId", &self.config.region_id)
            .append_pair("SignName", &self.config.sign_name)
            .append_pair("TemplateCode", template)
            .append_pair("TemplateParam", &format!(r#"{{"code":"{code}"}}"#));
        let query = url
            .query()
            .unwrap_or_default()
            .replace('+', "%20")
            .replace('*', "%2A")
            .replace("%7E", "~");
        url.set_query(Some(&query));
        Ok(url)
    }

    // Canonical RPC POST with all business parameters in the query and an empty body.
    fn signed_headers(
        &self,
        url: &Url,
        action: &str,
        version: &str,
        date: &str,
        nonce: &str,
    ) -> ProviderResult<HeaderMap> {
        let empty = hex::encode(Sha256::digest([]));
        let fields = [
            ("host", url.authority()),
            ("x-acs-action", action),
            ("x-acs-content-sha256", &empty),
            ("x-acs-date", date),
            ("x-acs-signature-nonce", nonce),
            ("x-acs-version", version),
        ];
        let names = fields.map(|(name, _)| name).join(";");
        let mut headers = HeaderMap::new();
        let mut canonical = Sha256::new();
        canonical.update(b"POST\n/\n");
        canonical.update(url.query().unwrap_or_default());
        canonical.update(b"\n");
        for (name, value) in fields {
            canonical.update(format!("{name}:{value}\n"));
            headers.insert(
                name,
                HeaderValue::from_str(value).map_err(|_| ProviderError::Unavailable)?,
            );
        }
        canonical.update(format!("\n{names}\n{empty}"));
        let mut mac = Hmac::<Sha256>::new_from_slice(self.config.access_key_secret.as_bytes())
            .map_err(|_| ProviderError::Unavailable)?;
        mac.update(b"ACS3-HMAC-SHA256\n");
        mac.update(hex::encode(canonical.finalize()).as_bytes());
        let signature = hex::encode(mac.finalize().into_bytes());
        let mut authorization = HeaderValue::from_str(&format!(
            "ACS3-HMAC-SHA256 Credential={},SignedHeaders={names},Signature={signature}",
            self.config.access_key_id
        ))
        .map_err(|_| ProviderError::Unavailable)?;
        authorization.set_sensitive(true);
        headers.insert(AUTHORIZATION, authorization);
        Ok(headers)
    }
}

#[async_trait]
impl OtpSender for AliSmsSender {
    async fn send_code(&self, phone: &str, code: &str, purpose: &str) -> ProviderResult<()> {
        let url = self.sms_url(phone, code, purpose)?;
        let mut nonce = [0u8; 16];
        getrandom::fill(&mut nonce).map_err(|_| ProviderError::Unavailable)?;
        let headers = self.signed_headers(
            &url,
            "SendSms",
            "2017-05-25",
            &format!("{:.0}", jiff::Timestamp::now()),
            &hex::encode(nonce),
        )?;
        let response = self
            .client
            .post(url)
            .headers(headers)
            .send()
            .await
            .map_err(|_| ProviderError::Unavailable)?;
        check_response(response).await
    }
}

async fn check_response(mut response: Response) -> ProviderResult<()> {
    #[derive(Deserialize)]
    struct Reply {
        #[serde(rename = "Code")]
        code: String,
    }
    let status = response.status();
    let limited = ProviderError::RateLimited { retry_after: None };
    if status == StatusCode::TOO_MANY_REQUESTS {
        return Err(limited);
    }
    if status.is_server_error() || status == StatusCode::REQUEST_TIMEOUT {
        return Err(ProviderError::Unavailable);
    }
    let invalid = || ProviderError::InvalidResponse("invalid SMS response".into());
    if response
        .content_length()
        .is_some_and(|size| size > MAX_RESPONSE as u64)
    {
        return Err(invalid());
    }
    let mut body = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| ProviderError::Unavailable)?
    {
        if chunk.len() > MAX_RESPONSE - body.len() {
            return Err(invalid());
        }
        body.extend_from_slice(&chunk);
    }
    let reply: Reply = serde_json::from_slice(&body).map_err(|_| invalid())?;
    match reply.code.as_str() {
        "OK" if status.is_success() => Ok(()),
        "isv.BUSINESS_LIMIT_CONTROL"
        | "isv.DAY_LIMIT_CONTROL"
        | "isv.MONTH_LIMIT_CONTROL"
        | "Throttling" => Err(limited),
        code if code.starts_with("Throttling.") => Err(limited),
        "isp.SYSTEM_ERROR" => Err(ProviderError::Unavailable),
        _ => Err(ProviderError::Rejected("SMS request rejected".into())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config() -> AliSmsConfig {
        AliSmsConfig::new(
            "YourAccessKeyId",
            "YourAccessKeySecret",
            "云 *~",
            HashMap::from([("login".into(), "SMS_1".into())]),
        )
    }

    #[test]
    fn signs_the_published_acs3_rpc_vector() -> ProviderResult<()> {
        // https://help.aliyun.com/zh/sdk/product-overview/v3-request-structure-and-signature
        let url = Url::parse(concat!(
            "https://ecs.cn-shanghai.aliyuncs.com/?",
            "ImageId=win2019_1809_x64_dtc_zh-cn_40G_alibase_20230811.vhd&RegionId=cn-shanghai"
        ))
        .unwrap();
        let sender = AliSmsSender::new(config())?;
        let headers = sender.signed_headers(
            &url,
            "RunInstances",
            "2014-05-26",
            "2023-10-26T10:22:32Z",
            "3156853299f313e23d1673dc12e1703d",
        )?;
        assert!(headers[AUTHORIZATION].is_sensitive());
        assert!(headers[AUTHORIZATION].to_str().unwrap().ends_with(
            "Signature=06563a9e1b43f5dfe96b81484da74bceab24a1d853912eee15083a6f0f3283c0"
        ));
        Ok(())
    }

    #[test]
    fn sender_requires_https_origin_and_encodes_a_single_recipient() -> ProviderResult<()> {
        for endpoint in [
            "http://sms.invalid",
            "https://user@sms.invalid",
            "https://sms.invalid/other",
            "https://sms.invalid/?param=1",
        ] {
            let mut config = config();
            config.endpoint = endpoint.into();
            assert!(AliSmsSender::new(config).is_err());
        }
        let sender = AliSmsSender::new(config())?;
        assert!(
            sender
                .sms_url("+12025550123,+12025550124", "123456", "login")
                .is_err()
        );
        let url = sender.sms_url("+12025550123", "012345", "login")?;
        assert_eq!(
            url.query(),
            Some(concat!(
                "PhoneNumbers=%2B12025550123&RegionId=cn-hangzhou&SignName=%E4%BA%91%20%2A~",
                "&TemplateCode=SMS_1&TemplateParam=%7B%22code%22%3A%22012345%22%7D"
            ))
        );
        Ok(())
    }

    #[tokio::test]
    async fn response_requires_success_and_redacts_upstream_messages() {
        let reply = |status: u16, body: &'static str| {
            check_response(
                http::Response::builder()
                    .status(status)
                    .body(body)
                    .unwrap()
                    .into(),
            )
        };
        let success = r#"{"Code":"OK"}"#;
        assert!(reply(200, success).await.is_ok());
        assert!(reply(400, success).await.is_err());
        assert!(reply(503, success).await.unwrap_err().is_retryable());
        assert!(reply(200, "bad JSON").await.is_err());
        for (status, body) in [
            (429, ""),
            (400, r#"{"Code":"Throttling.User"}"#),
            (200, r#"{"Code":"isv.BUSINESS_LIMIT_CONTROL"}"#),
        ] {
            assert!(matches!(
                reply(status, body).await,
                Err(ProviderError::RateLimited { .. })
            ));
        }
        let err = reply(200, r#"{"Code":"invalid-123456","Message":"123456"}"#)
            .await
            .unwrap_err();
        assert!(!err.is_retryable());
        assert!(!format!("{err:?}").contains("123456"));
    }

    #[tokio::test]
    async fn streamed_reply_stops_at_limit_before_decoding() {
        let chunks = futures_util::stream::iter([
            Ok::<_, std::io::Error>(vec![b' '; MAX_RESPONSE]),
            Ok(br#"{"Code":"OK"}"#.to_vec()),
            Err(std::io::Error::other("must not read the next chunk")),
        ]);
        let response = http::Response::new(reqwest::Body::wrap_stream(chunks));
        assert!(matches!(
            check_response(response.into()).await,
            Err(ProviderError::InvalidResponse(_))
        ));
    }
}
