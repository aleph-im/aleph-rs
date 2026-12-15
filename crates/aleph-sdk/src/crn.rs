use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use crate::confidential::SEVMeasurement;

use aleph_types::account::{Account, SignError};
use aleph_types::item_hash::ItemHash;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use chrono::Utc;
use futures_util::{SinkExt, Stream, StreamExt};
use p256::ecdsa::{SigningKey, signature::Signer};
use serde::{Deserialize, Serialize};
use tokio_tungstenite::tungstenite::Message as WsMessage;
use url::Url;

/// Response from POST /control/allocation/notify.
#[derive(Debug, Clone, Deserialize)]
pub struct AllocationResponse {
    /// Whether zero VMs failed (i.e. `failing` is empty).
    pub success: bool,
    /// Whether the requested VM started successfully.
    pub successful: bool,
    pub failing: Vec<String>,
    pub errors: HashMap<String, String>,
}

/// Parse the body of a `/control/allocation/notify` response.
///
/// aleph-vm tags several non-success paths with 200/207/503 but returns
/// `{"error": "<message>"}` instead of the structured [`AllocationResponse`] -
/// notably a 503 "Insufficient capacity" from its allocation admission gate.
/// When the structured parse fails, surface that message (or the raw body) so
/// callers get the real reason rather than an opaque serde `missing field`.
fn parse_allocation_response(status: u16, body: String) -> Result<AllocationResponse, CrnError> {
    match serde_json::from_str::<AllocationResponse>(&body) {
        Ok(resp) => Ok(resp),
        Err(_) => Err(CrnError::Api {
            status,
            body: crn_error_message(body),
        }),
    }
}

/// Pull the message out of an aleph-vm `{"error": "<message>"}` body, falling
/// back to the raw body when it isn't shaped that way.
fn crn_error_message(body: String) -> String {
    #[derive(Deserialize)]
    struct ErrorBody {
        error: String,
    }
    match serde_json::from_str::<ErrorBody>(&body) {
        Ok(parsed) => parsed.error,
        Err(_) => body,
    }
}

/// A log entry from the stream_logs WebSocket.
#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct LogEntry {
    #[serde(rename = "type")]
    pub log_type: LogType,
    pub message: String,
}

#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum LogType {
    Stdout,
    Stderr,
    System,
}

/// Options for `CrnClient::create_backup`. Defaults to `false` for both fields.
#[derive(Debug, Clone, Default)]
pub struct CreateBackupOpts {
    /// Include persistent volumes in the backup archive.
    pub include_volumes: bool,
    /// Skip the QEMU guest agent filesystem freeze. Faster, less consistent.
    pub skip_fsfreeze: bool,
}

/// Backup metadata returned by the CRN once a backup is complete.
///
/// `expires_at` is kept as a `String` (ISO 8601) rather than a typed timestamp
/// so the SDK doesn't take a transitive dep on chrono/time for one passthrough
/// field. Callers needing typed time parse at the call site.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BackupMetadata {
    pub backup_id: String,
    pub size: u64,
    pub checksum: String,
    pub expires_at: String,
    pub download_url: String,
    #[serde(default)]
    pub volumes: Vec<String>,
    #[serde(flatten)]
    pub extra: serde_json::Map<String, serde_json::Value>,
}

/// Result of `POST /control/machine/<vm>/backup`. 200 -> Complete; 202 -> Started.
#[derive(Debug, Clone)]
pub enum CreateBackup {
    Started,
    Complete(BackupMetadata),
}

/// Result of `GET /control/machine/<vm>/backup`. 202 -> InProgress; 200 -> Complete; 404 -> NotFound.
#[derive(Debug, Clone)]
pub enum BackupStatus {
    InProgress,
    Complete(BackupMetadata),
    NotFound,
}

/// Response from `POST /control/machine/<vm>/restore`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RestoreResponse {
    pub status: String,
    pub vm_hash: String,
    #[serde(default)]
    pub old_rootfs_backup: Option<String>,
    #[serde(flatten)]
    pub extra: serde_json::Map<String, serde_json::Value>,
}

/// Signed URL + auth headers for driving a multipart POST to
/// `/control/machine/<vm>/restore` from outside the SDK.
#[derive(Debug, Clone)]
pub struct RestoreEndpoint {
    pub url: Url,
    pub headers: Vec<(&'static str, String)>,
}

/// Networking info for a running VM, returned by `/about/executions/list`.
///
/// `ipv6` is a CIDR like `"fc00:1:2:3:1:abcd:1234:5670/124"` - the prefix
/// assigned to the VM's interface, not the address you `ssh` to directly.
#[derive(Debug, Clone, Deserialize)]
pub struct ExecutionNetworking {
    #[serde(default)]
    pub ipv4: Option<String>,
    #[serde(default)]
    pub ipv6: Option<String>,
}

/// A running VM execution on a CRN, as returned by `/about/executions/list`.
/// Only the fields used by aleph-cli are modeled.
#[derive(Debug, Clone, Deserialize)]
pub struct ExecutionInfo {
    #[serde(default)]
    pub networking: Option<ExecutionNetworking>,
}

/// Subset of the `/v2/about/executions/list` response shape on a CRN.
///
/// Only the fields actually consumed by the CLI are modeled. Unknown fields
/// on the wire are silently ignored so CRN response shape evolution does not
/// break us.
#[derive(Debug, Clone, Deserialize)]
pub struct ActiveVmList(pub HashMap<ItemHash, ActiveVm>);

#[derive(Debug, Clone, Deserialize)]
pub struct ActiveVm {
    #[serde(default)]
    pub networking: Option<ActiveVmNetworking>,
    /// Supervisor state: `defined`, `booting`, `running`, `stopping`,
    /// `stopped`, or `failed`. Absent on CRNs that predate the field.
    #[serde(default)]
    pub state: Option<String>,
    /// Older alias of `state == "running"`, kept because some CRNs only send
    /// this flag.
    #[serde(default)]
    pub running: bool,
    /// Agent-side allocation phase for a VM the supervisor does not know yet
    /// (or knows dead). Absent once the supervisor owns the VM's state.
    #[serde(default)]
    pub allocation: Option<ActiveVmAllocation>,
}

/// The agent's phase for a VM it is still bringing up.
///
/// `state` is one of `planned`, `resolving`, `downloading`, or `failed`;
/// `error` is set only for `failed` and carries a closed-vocabulary code plus
/// its public sentence. The full reason stays in the node's log.
#[derive(Debug, Clone, Deserialize)]
pub struct ActiveVmAllocation {
    #[serde(default)]
    pub state: Option<String>,
    #[serde(default)]
    pub error: Option<AllocationError>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct AllocationError {
    #[serde(default)]
    pub code: Option<String>,
    #[serde(default)]
    pub message: Option<String>,
    #[serde(flatten)]
    pub extra: HashMap<String, serde_json::Value>,
}

/// Per-VM networking from a CRN's `/v2/about/executions/list`.
///
/// The v2 field names differ from the v1 `/about/executions/list` shape
/// modeled by [`ExecutionNetworking`]: v2 reports the concrete assigned
/// addresses (`ipv6_ip`, `ipv4_ip`) alongside the subnet CIDRs
/// (`ipv6_network`, `ipv4_network`) and the CRN host's public IPv4
/// (`host_ipv4`). An earlier version of this struct read `ipv4`/`ipv6`,
/// which never appear on the v2 wire, so every address silently
/// deserialized to `None` (see `instance show --verbose` showing `-`).
#[derive(Debug, Clone, Deserialize)]
pub struct ActiveVmNetworking {
    #[serde(default)]
    pub mapped_ports: BTreeMap<u16, MappedPort>,
    /// The VM's directly-routable IPv6 address, e.g. `2a01:…:7db1`.
    #[serde(default)]
    pub ipv6_ip: Option<String>,
    /// The VM's IPv6 subnet (a `/124`), e.g. `2a01:…:7db0/124`.
    #[serde(default)]
    pub ipv6_network: Option<String>,
    /// The VM's private, NAT'd IPv4 address, e.g. `172.16.7.2`.
    #[serde(default)]
    pub ipv4_ip: Option<String>,
    /// The VM's IPv4 subnet, e.g. `172.16.7.0/24`.
    #[serde(default)]
    pub ipv4_network: Option<String>,
    /// The CRN host's public IPv4, shared across VMs via `mapped_ports`.
    #[serde(default)]
    pub host_ipv4: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct MappedPort {
    pub host: u16,
    /// Forward-compat for fields the CRN may add (e.g. protocol filters).
    #[serde(flatten)]
    pub extra: HashMap<String, serde_json::Value>,
}

#[derive(Debug, thiserror::Error)]
pub enum CrnError {
    #[error(transparent)]
    Http(#[from] reqwest::Error),

    #[error("CRN returned HTTP {status}: {body}")]
    Api { status: u16, body: String },

    #[error("WebSocket error: {0}")]
    WebSocket(Box<tokio_tungstenite::tungstenite::Error>),

    #[error("Signing error: {0}")]
    Sign(#[from] SignError),

    #[error("VM not found: {0}")]
    VmNotFound(ItemHash),

    #[error("Unauthorized: {0}")]
    Unauthorized(String),

    #[error("Payment required: {0}")]
    PaymentRequired(String),

    #[error("JSON parse error: {0}")]
    Json(#[from] serde_json::Error),
}

impl From<tokio_tungstenite::tungstenite::Error> for CrnError {
    fn from(e: tokio_tungstenite::tungstenite::Error) -> Self {
        CrnError::WebSocket(Box::new(e))
    }
}

fn p256_pubkey_to_jwk(key: &p256::ecdsa::VerifyingKey) -> serde_json::Value {
    let point = key.to_encoded_point(false); // uncompressed
    let x = URL_SAFE_NO_PAD.encode(point.x().unwrap());
    let y = URL_SAFE_NO_PAD.encode(point.y().unwrap());
    serde_json::json!({
        "kty": "EC",
        "crv": "P-256",
        "x": x,
        "y": y,
    })
}

fn sign_operation(ephemeral_key: &SigningKey, domain: &str, method: &str, path: &str) -> String {
    let time = Utc::now().format("%Y-%m-%dT%H:%M:%S.%6fZ").to_string();

    let payload = serde_json::json!({
        "time": time,
        "method": method,
        "path": path,
        "domain": domain,
    });

    let payload_bytes = serde_json::to_vec(&payload).unwrap();
    let payload_hex = hex::encode(&payload_bytes);
    let signature: p256::ecdsa::Signature = ephemeral_key.sign(&payload_bytes);
    let sig_hex = hex::encode(signature.to_bytes());

    serde_json::to_string(&serde_json::json!({
        "payload": payload_hex,
        "signature": sig_hex,
    }))
    .unwrap()
}

pub struct CrnClient {
    http_client: reqwest::Client,
    crn_url: Url,
    domain: String,
    ephemeral_key: SigningKey,
    signed_pubkey_header: String,
}

impl CrnClient {
    pub fn new(account: &impl Account, crn_url: Url) -> Result<Self, CrnError> {
        let domain = crn_url
            .host_str()
            .ok_or_else(|| CrnError::Api {
                status: 0,
                body: format!("CRN URL has no host: {crn_url}"),
            })?
            .to_string();

        let ephemeral_key = SigningKey::random(&mut p256::elliptic_curve::rand_core::OsRng);
        let signed_pubkey_header = build_signed_pubkey_header(account, &domain, &ephemeral_key)?;

        Ok(Self {
            http_client: reqwest::Client::new(),
            crn_url,
            domain,
            ephemeral_key,
            signed_pubkey_header,
        })
    }

    /// Borrow the underlying HTTP client. Useful when a caller needs to drive
    /// a request that isn't a standard CRN method (e.g. the multipart restore
    /// upload, which the SDK doesn't model as a single call) but wants to
    /// share any future client-level configuration (timeouts, TLS, etc.).
    pub fn http_client(&self) -> &reqwest::Client {
        &self.http_client
    }

    /// Start a VM that its owner stopped.
    ///
    /// Calls the authenticated `/control/machine/{ref}/start` route, falling
    /// back to the legacy `/control/allocation/notify` push on 404 for CRNs
    /// that predate aleph-vm 2.1. A 404 from a 2.1 CRN ("VM not on this
    /// node") triggers the same fallback, so [`CrnError::VmNotFound`]
    /// intentionally never surfaces from this method.
    pub async fn start_instance(&self, vm_id: &ItemHash) -> Result<AllocationResponse, CrnError> {
        let path = format!("/control/machine/{vm_id}/start");
        let url = self.crn_url.join(&path).expect("valid path");
        let headers = self.auth_headers("POST", &path);

        let mut request = self.http_client.post(url);
        for (name, value) in &headers {
            request = request.header(*name, value);
        }

        let response = request.send().await?;
        let status = response.status().as_u16();
        if status == 404 {
            return self.start_instance_allocation(vm_id).await;
        }
        match status {
            // aleph-vm #1245 answers exactly 200 for success ("started" and
            // "already running" alike); everything else is an error status.
            200 => Ok(AllocationResponse {
                success: true,
                successful: true,
                failing: Vec::new(),
                errors: HashMap::new(),
            }),
            402 => {
                let body = response.text().await?;
                Err(CrnError::PaymentRequired(body))
            }
            403 => Err(CrnError::Unauthorized(response.text().await?)),
            _ => {
                let body = response.text().await?;
                Err(CrnError::Api { status, body })
            }
        }
    }

    /// Start a VM through the legacy `/control/allocation/notify` push.
    pub async fn start_instance_allocation(
        &self,
        vm_id: &ItemHash,
    ) -> Result<AllocationResponse, CrnError> {
        let url = self
            .crn_url
            .join("/control/allocation/notify")
            .expect("valid path");

        let response = self
            .http_client
            .post(url)
            .json(&serde_json::json!({ "instance": vm_id.to_string() }))
            .send()
            .await?;

        let status = response.status().as_u16();
        match status {
            // 200 = all ok, 207 = partial success, 503 = all failed. These
            // usually carry the structured AllocationResponse, but aleph-vm also
            // returns `{"error": "..."}` for some paths it tags 503 (e.g. the
            // "Insufficient capacity" admission gate), so fall back gracefully.
            200 | 207 | 503 => parse_allocation_response(status, response.text().await?),
            402 => {
                let body = response.text().await?;
                Err(CrnError::PaymentRequired(body))
            }
            _ => {
                let body = response.text().await?;
                Err(CrnError::Api { status, body })
            }
        }
    }

    fn auth_headers(&self, method: &str, path: &str) -> [(&'static str, String); 2] {
        let signed_op = sign_operation(&self.ephemeral_key, &self.domain, method, path);
        [
            ("X-SignedPubKey", self.signed_pubkey_header.clone()),
            ("X-SignedOperation", signed_op),
        ]
    }

    async fn perform_operation(&self, vm_id: &ItemHash, operation: &str) -> Result<(), CrnError> {
        let path = format!("/control/machine/{vm_id}/{operation}");
        let url = self.crn_url.join(&path).expect("valid path");
        let headers = self.auth_headers("POST", &path);

        let mut request = self.http_client.post(url);
        for (name, value) in &headers {
            request = request.header(*name, value);
        }

        let response = request.send().await?;
        let status = response.status().as_u16();
        match status {
            200 => Ok(()),
            402 => Err(CrnError::PaymentRequired(response.text().await?)),
            403 => Err(CrnError::Unauthorized(response.text().await?)),
            404 => Err(CrnError::VmNotFound(vm_id.clone())),
            _ => Err(CrnError::Api {
                status,
                body: response.text().await?,
            }),
        }
    }

    pub async fn stop_instance(&self, vm_id: &ItemHash) -> Result<(), CrnError> {
        self.perform_operation(vm_id, "stop").await
    }

    pub async fn reboot_instance(&self, vm_id: &ItemHash) -> Result<(), CrnError> {
        self.perform_operation(vm_id, "reboot").await
    }

    pub async fn erase_instance(&self, vm_id: &ItemHash) -> Result<(), CrnError> {
        self.perform_operation(vm_id, "erase").await
    }

    /// Reinstall an instance from its original OS image.
    ///
    /// `erase_volumes` controls how far the reset goes: `true` erases the
    /// rootfs *and* all persistent data volumes; `false` resets only the
    /// rootfs and preserves persistent data. Either way the rootfs is wiped
    /// and reinstalled from the image in the INSTANCE message.
    ///
    /// `erase_volumes` is sent as a query parameter, not part of the signed
    /// path - the CRN signs `/control/machine/<vm>/reinstall` only, same as
    /// the `include_volumes`/`skip_fsfreeze` flags on `create_backup`.
    pub async fn reinstall_instance(
        &self,
        vm_id: &ItemHash,
        erase_volumes: bool,
    ) -> Result<(), CrnError> {
        let path = format!("/control/machine/{vm_id}/reinstall");
        let url = self.crn_url.join(&path).expect("valid path");
        let headers = self.auth_headers("POST", &path);

        let mut request = self.http_client.post(url).query(&[(
            "erase_volumes",
            if erase_volumes { "true" } else { "false" },
        )]);
        for (name, value) in &headers {
            request = request.header(*name, value);
        }

        let response = request.send().await?;
        let status = response.status().as_u16();
        match status {
            200 => Ok(()),
            402 => Err(CrnError::PaymentRequired(response.text().await?)),
            403 => Err(CrnError::Unauthorized(response.text().await?)),
            404 => Err(CrnError::VmNotFound(vm_id.clone())),
            _ => Err(CrnError::Api {
                status,
                body: response.text().await?,
            }),
        }
    }

    /// Ask the CRN to re-read the sender's `port-forwarding` aggregate and apply
    /// it to `vm_id` immediately. The CRN normally refreshes on its own schedule;
    /// this is the explicit prod.
    ///
    /// The endpoint is unauthenticated (no `X-SignedOperation` header). It is
    /// safe for anyone to ask the CRN to refresh; the actual configuration
    /// comes from the per-sender aggregate stored on the CCN.
    ///
    /// 2xx -> `Ok(())`. 404 -> [`CrnError::VmNotFound`]. Other statuses
    /// -> [`CrnError::Api`] with the body.
    pub async fn update_instance_config(&self, vm_id: &ItemHash) -> Result<(), CrnError> {
        let path = format!("/control/machine/{vm_id}/update");
        let url = self.crn_url.join(&path).expect("valid path");

        let response = self.http_client.post(url).send().await?;
        let status = response.status().as_u16();
        match status {
            200..=299 => Ok(()),
            404 => Err(CrnError::VmNotFound(vm_id.clone())),
            _ => Err(CrnError::Api {
                status,
                body: response.text().await?,
            }),
        }
    }

    /// GET /about/certificates - returns the platform certificate chain
    /// bundle (PEM, matches `sevctl export` output). Unsigned; public endpoint.
    pub async fn get_platform_certificate(&self) -> Result<Vec<u8>, CrnError> {
        fetch_platform_certificate(&self.http_client, &self.crn_url).await
    }

    /// `POST /control/machine/<vm>/confidential/initialize`
    ///
    /// multipart/form-data body with two byte parts: `session` and `godh`.
    /// Signed with the same ephemeral-key X-SignedPubKey / X-SignedOperation
    /// headers as the other /control/machine endpoints.
    pub async fn initialize_confidential(
        &self,
        vm_id: &ItemHash,
        session: &[u8],
        godh: &[u8],
    ) -> Result<(), CrnError> {
        let path = format!("/control/machine/{vm_id}/confidential/initialize");
        let url = self.crn_url.join(&path).expect("valid path");
        // The CRN reads each part via aiohttp's `post.get(...).file`, which only
        // exists for parts carrying a filename in their Content-Disposition. A
        // filename-less part decodes to a plain string server-side and the
        // handler 500s with `'str' object has no attribute 'file'`. The server
        // ignores the filename value (it writes to fixed vm_session.b64 /
        // vm_godh.b64 paths), so the names below are only for the disposition.
        let form = reqwest::multipart::Form::new()
            .part(
                "session",
                reqwest::multipart::Part::bytes(session.to_vec()).file_name("vm_session.b64"),
            )
            .part(
                "godh",
                reqwest::multipart::Part::bytes(godh.to_vec()).file_name("vm_godh.b64"),
            );

        let mut request = self.http_client.post(url).multipart(form);
        for (name, value) in self.auth_headers("POST", &path) {
            request = request.header(name, value);
        }
        let response = request.send().await?;

        let status = response.status().as_u16();
        match status {
            200..=299 => Ok(()),
            402 => Err(CrnError::PaymentRequired(response.text().await?)),
            403 => Err(CrnError::Unauthorized(response.text().await?)),
            404 => Err(CrnError::VmNotFound(vm_id.clone())),
            _ => Err(CrnError::Api {
                status,
                body: response.text().await?,
            }),
        }
    }

    /// `GET /control/machine/<vm>/confidential/measurement`
    ///
    /// Returns the SEV launch measurement (HMAC measure + nonce, plus sev_info).
    /// Signed.
    pub async fn get_measurement(&self, vm_id: &ItemHash) -> Result<SEVMeasurement, CrnError> {
        let path = format!("/control/machine/{vm_id}/confidential/measurement");
        let url = self.crn_url.join(&path).expect("valid path");

        let mut request = self.http_client.get(url);
        for (name, value) in self.auth_headers("GET", &path) {
            request = request.header(name, value);
        }
        let response = request.send().await?;

        let status = response.status().as_u16();
        match status {
            200..=299 => Ok(response.json::<SEVMeasurement>().await?),
            402 => Err(CrnError::PaymentRequired(response.text().await?)),
            403 => Err(CrnError::Unauthorized(response.text().await?)),
            404 => Err(CrnError::VmNotFound(vm_id.clone())),
            _ => Err(CrnError::Api {
                status,
                body: response.text().await?,
            }),
        }
    }

    /// `POST /control/machine/<vm>/confidential/inject_secret`
    ///
    /// JSON body `{packet_header, secret}` (both base64 strings). Signed.
    pub async fn inject_secret(
        &self,
        vm_id: &ItemHash,
        packet_header: &str,
        secret: &str,
    ) -> Result<(), CrnError> {
        let path = format!("/control/machine/{vm_id}/confidential/inject_secret");
        let url = self.crn_url.join(&path).expect("valid path");
        let body = serde_json::json!({
            "packet_header": packet_header,
            "secret": secret,
        });

        let mut request = self.http_client.post(url).json(&body);
        for (name, value) in self.auth_headers("POST", &path) {
            request = request.header(name, value);
        }
        let response = request.send().await?;

        let status = response.status().as_u16();
        match status {
            200..=299 => Ok(()),
            402 => Err(CrnError::PaymentRequired(response.text().await?)),
            403 => Err(CrnError::Unauthorized(response.text().await?)),
            404 => Err(CrnError::VmNotFound(vm_id.clone())),
            _ => Err(CrnError::Api {
                status,
                body: response.text().await?,
            }),
        }
    }

    /// List the VMs currently active on this CRN, indexed by item hash.
    ///
    /// Calls `GET /v2/about/executions/list`. The v1 fallback that the Python
    /// SDK does (on 404) is intentionally not implemented here - users on
    /// v1-only CRNs will see `external_port` as `N/A` in `aleph instance
    /// port-forward list`, same graceful degradation as an unreachable CRN.
    ///
    /// No auth; this endpoint is public.
    pub async fn get_active_vms(&self) -> Result<ActiveVmList, CrnError> {
        let url = self
            .crn_url
            .join("/v2/about/executions/list")
            .expect("valid path");
        let response = self.http_client.get(url).send().await?;
        let status = response.status().as_u16();
        if !(200..=299).contains(&status) {
            return Err(CrnError::Api {
                status,
                body: response.text().await?,
            });
        }
        Ok(response.json::<ActiveVmList>().await?)
    }

    pub async fn create_backup(
        &self,
        vm_id: &ItemHash,
        opts: CreateBackupOpts,
    ) -> Result<CreateBackup, CrnError> {
        let path = format!("/control/machine/{vm_id}/backup");
        let url = self.crn_url.join(&path).expect("valid path");
        let headers = self.auth_headers("POST", &path);

        let mut request = self.http_client.post(url);
        for (name, value) in &headers {
            request = request.header(*name, value);
        }
        let mut query: Vec<(&str, &str)> = Vec::new();
        if opts.include_volumes {
            query.push(("include_volumes", "true"));
        }
        if opts.skip_fsfreeze {
            query.push(("skip_fsfreeze", "true"));
        }
        if !query.is_empty() {
            request = request.query(&query);
        }

        let response = request.send().await?;
        let status = response.status().as_u16();
        match status {
            202 => Ok(CreateBackup::Started),
            200 => Ok(CreateBackup::Complete(response.json().await?)),
            402 => Err(CrnError::PaymentRequired(response.text().await?)),
            403 => Err(CrnError::Unauthorized(response.text().await?)),
            404 => Err(CrnError::VmNotFound(vm_id.clone())),
            _ => Err(CrnError::Api {
                status,
                body: response.text().await?,
            }),
        }
    }

    pub async fn get_backup(&self, vm_id: &ItemHash) -> Result<BackupStatus, CrnError> {
        let path = format!("/control/machine/{vm_id}/backup");
        let url = self.crn_url.join(&path).expect("valid path");
        let headers = self.auth_headers("GET", &path);

        let mut request = self.http_client.get(url);
        for (name, value) in &headers {
            request = request.header(*name, value);
        }

        let response = request.send().await?;
        let status = response.status().as_u16();
        match status {
            200 => Ok(BackupStatus::Complete(response.json().await?)),
            202 => Ok(BackupStatus::InProgress),
            404 => Ok(BackupStatus::NotFound),
            403 => Err(CrnError::Unauthorized(response.text().await?)),
            _ => Err(CrnError::Api {
                status,
                body: response.text().await?,
            }),
        }
    }

    pub async fn delete_backup(&self, vm_id: &ItemHash, backup_id: &str) -> Result<(), CrnError> {
        let path = format!("/control/machine/{vm_id}/backup/{backup_id}");
        let url = self.crn_url.join(&path).expect("valid path");
        let headers = self.auth_headers("DELETE", &path);

        let mut request = self.http_client.delete(url);
        for (name, value) in &headers {
            request = request.header(*name, value);
        }

        let response = request.send().await?;
        let status = response.status().as_u16();
        match status {
            200 => Ok(()),
            403 => Err(CrnError::Unauthorized(response.text().await?)),
            _ => Err(CrnError::Api {
                status,
                body: response.text().await?,
            }),
        }
    }

    pub async fn restore_from_volume(
        &self,
        vm_id: &ItemHash,
        volume_ref: &str,
    ) -> Result<RestoreResponse, CrnError> {
        let path = format!("/control/machine/{vm_id}/restore");
        let url = self.crn_url.join(&path).expect("valid path");
        let headers = self.auth_headers("POST", &path);

        let mut request = self.http_client.post(url);
        for (name, value) in &headers {
            request = request.header(*name, value);
        }

        let response = request
            .json(&serde_json::json!({ "volume_ref": volume_ref }))
            .send()
            .await?;
        let status = response.status().as_u16();
        match status {
            200 => Ok(response.json().await?),
            402 => Err(CrnError::PaymentRequired(response.text().await?)),
            403 => Err(CrnError::Unauthorized(response.text().await?)),
            404 => Err(CrnError::VmNotFound(vm_id.clone())),
            _ => Err(CrnError::Api {
                status,
                body: response.text().await?,
            }),
        }
    }

    /// Returns the URL and auth headers the caller needs to drive a multipart
    /// POST to `/control/machine/<vm>/restore` themselves. Used by
    /// `aleph instance backup restore --file`, which streams a QCOW2 from disk.
    pub fn restore_endpoint(&self, vm_id: &ItemHash) -> Result<RestoreEndpoint, CrnError> {
        let path = format!("/control/machine/{vm_id}/restore");
        let url = self.crn_url.join(&path).expect("valid path");
        let headers = self
            .auth_headers("POST", &path)
            .into_iter()
            .collect::<Vec<_>>();
        Ok(RestoreEndpoint { url, headers })
    }

    pub async fn expire_instance(
        &self,
        vm_id: &ItemHash,
        timeout: Duration,
    ) -> Result<(), CrnError> {
        let path = format!("/control/machine/{vm_id}/expire");
        let url = self.crn_url.join(&path).expect("valid path");
        let headers = self.auth_headers("POST", &path);

        let mut request = self.http_client.post(url);
        for (name, value) in &headers {
            request = request.header(*name, value);
        }

        let response = request
            .json(&serde_json::json!({ "timeout": timeout.as_secs_f64() }))
            .send()
            .await?;

        let status = response.status().as_u16();
        match status {
            200 => Ok(()),
            402 => Err(CrnError::PaymentRequired(response.text().await?)),
            403 => Err(CrnError::Unauthorized(response.text().await?)),
            404 => Err(CrnError::VmNotFound(vm_id.clone())),
            _ => Err(CrnError::Api {
                status,
                body: response.text().await?,
            }),
        }
    }

    pub async fn stream_logs(
        &self,
        vm_id: &ItemHash,
    ) -> Result<impl Stream<Item = Result<LogEntry, CrnError>>, CrnError> {
        let path = format!("/control/machine/{vm_id}/stream_logs");

        // Build WebSocket URL
        let mut ws_url = self.crn_url.clone();
        let scheme = match ws_url.scheme() {
            "https" => "wss",
            _ => "ws",
        };
        ws_url.set_scheme(scheme).expect("valid scheme");
        ws_url.set_path(&path);

        // Build auth message
        let signed_op = sign_operation(&self.ephemeral_key, &self.domain, "GET", &path);
        let signed_pubkey: serde_json::Value = serde_json::from_str(&self.signed_pubkey_header)?;
        let signed_op_value: serde_json::Value = serde_json::from_str(&signed_op)?;

        let auth_message = serde_json::json!({
            "auth": {
                "X-SignedPubKey": signed_pubkey,
                "X-SignedOperation": signed_op_value,
            }
        });

        // Connect
        let mut ws_stream = crate::ws::connect(ws_url.as_str())
            .await
            .map_err(CrnError::WebSocket)?;

        // Send auth
        ws_stream
            .send(WsMessage::text(serde_json::to_string(&auth_message)?))
            .await?;

        // Read the auth response
        let auth_response = ws_stream.next().await;
        match auth_response {
            Some(Ok(WsMessage::Text(text))) => {
                let value: serde_json::Value = serde_json::from_str(&text)?;
                if value["status"] == "failed" {
                    let reason = value["reason"].as_str().unwrap_or("unknown").to_string();
                    return Err(CrnError::Unauthorized(reason));
                }
                // "connected" — proceed
            }
            Some(Ok(msg)) => {
                return Err(CrnError::Api {
                    status: 0,
                    body: format!("unexpected auth response: {msg}"),
                });
            }
            Some(Err(e)) => return Err(CrnError::WebSocket(Box::new(e))),
            None => {
                return Err(CrnError::Api {
                    status: 0,
                    body: "WebSocket closed before auth response".into(),
                });
            }
        }

        // Return a stream that yields LogEntry items
        Ok(async_stream::stream! {
            while let Some(msg) = ws_stream.next().await {
                match msg {
                    Ok(WsMessage::Text(text)) => {
                        match serde_json::from_str::<LogEntry>(&text) {
                            Ok(entry) => yield Ok(entry),
                            Err(e) => yield Err(CrnError::Json(e)),
                        }
                    }
                    Ok(WsMessage::Close(_)) => break,
                    Ok(_) => {} // ignore ping/pong/binary
                    Err(e) => {
                        yield Err(CrnError::WebSocket(Box::new(e)));
                        break;
                    }
                }
            }
        })
    }
}

/// Fetch the list of active VM executions from a CRN's
/// `/v2/about/executions/list` endpoint. Unauthenticated.
///
/// Keys of the returned map are VM item hashes. Mirrors `fetch_executions`
/// but uses the v2 endpoint, which carries both mapped ports and IPv4/IPv6
/// addresses per VM.
pub async fn fetch_active_vms(
    http: &reqwest::Client,
    crn_url: &Url,
) -> Result<ActiveVmList, CrnError> {
    let mut url = crn_url.clone();
    url.set_path("/v2/about/executions/list");
    let resp = http.get(url).send().await?;
    if !resp.status().is_success() {
        let status = resp.status().as_u16();
        let body = resp.text().await.unwrap_or_default();
        return Err(CrnError::Api { status, body });
    }
    Ok(resp.json::<ActiveVmList>().await?)
}

/// Free-function variant of `CrnClient::get_platform_certificate`. Useful for
/// tests that don't need to construct a full `CrnClient`.
pub async fn fetch_platform_certificate(
    http: &reqwest::Client,
    crn_url: &Url,
) -> Result<Vec<u8>, CrnError> {
    let url = crn_url.join("/about/certificates").expect("valid path");
    let response = http.get(url).send().await?;
    let status = response.status().as_u16();
    if !(200..=299).contains(&status) {
        return Err(CrnError::Api {
            status,
            body: response.text().await?,
        });
    }
    Ok(response.bytes().await?.to_vec())
}

/// Fetch the list of running VM executions from a CRN's
/// `/about/executions/list` endpoint. Unauthenticated.
///
/// Keys of the returned map are VM item hashes (hex-encoded).
pub async fn fetch_executions(
    http: &reqwest::Client,
    crn_url: &Url,
) -> Result<HashMap<String, ExecutionInfo>, CrnError> {
    let mut url = crn_url.clone();
    url.set_path("/about/executions/list");
    let resp = http.get(url).send().await?;
    if !resp.status().is_success() {
        let status = resp.status().as_u16();
        let body = resp.text().await.unwrap_or_default();
        return Err(CrnError::Api { status, body });
    }
    Ok(resp.json().await?)
}

fn build_signed_pubkey_header(
    account: &impl Account,
    domain: &str,
    ephemeral_key: &SigningKey,
) -> Result<String, CrnError> {
    let jwk = p256_pubkey_to_jwk(ephemeral_key.verifying_key());
    let expires = (Utc::now() + chrono::Duration::hours(24))
        .format("%Y-%m-%dT%H:%M:%S.%6fZ")
        .to_string();

    // The CRN's ephemeral-key auth only accepts "ETH" or "SOL" here, and the
    // signature it verifies (EIP-191 secp256k1 / Ed25519) is identical across
    // every chain in a family, so we normalize to the family label rather than
    // sending the account's concrete chain (e.g. "BASE"), which the CRN rejects
    // with "Invalid X-SignedPubKey data". Mirrors aleph-sdk-python's VmClient.
    let auth_chain = if account.chain().is_svm() {
        "SOL"
    } else {
        "ETH"
    };
    let payload = serde_json::json!({
        "pubkey": jwk,
        "alg": "ECDSA",
        "domain": domain,
        "address": account.address().to_string(),
        "expires": expires,
        "chain": auth_chain,
    });

    // The Python SDK signs the raw JSON bytes (not the hex string).
    // encode_defunct(hexstr=H) decodes hex -> JSON bytes, then sign_raw
    // applies EIP-191 to those bytes. Our sign_raw also applies EIP-191
    // internally, so we pass the JSON bytes directly.
    let payload_json = serde_json::to_string(&payload).unwrap();
    let payload_hex = hex::encode(payload_json.as_bytes());
    let signature = account.sign_raw(payload_json.as_bytes())?;

    Ok(serde_json::to_string(&serde_json::json!({
        "sender": account.address().to_string(),
        "payload": payload_hex,
        "signature": signature.as_str(),
        "content": { "domain": domain },
    }))
    .unwrap())
}

#[cfg(test)]
mod tests {
    use super::*;
    use aleph_types::chain::Chain;

    #[test]
    fn deserialize_allocation_response_success() {
        let json = r#"{
            "success": true,
            "successful": true,
            "failing": [],
            "errors": {}
        }"#;
        let resp: AllocationResponse = serde_json::from_str(json).unwrap();
        assert!(resp.success);
        assert!(resp.successful);
        assert!(resp.failing.is_empty());
        assert!(resp.errors.is_empty());
    }

    #[test]
    fn deserialize_allocation_response_partial_failure() {
        let json = r#"{
            "success": false,
            "successful": false,
            "failing": ["abc123"],
            "errors": {"abc123": "RuntimeError('boom')"}
        }"#;
        let resp: AllocationResponse = serde_json::from_str(json).unwrap();
        assert!(!resp.success);
        assert_eq!(resp.failing, vec!["abc123"]);
        assert_eq!(resp.errors["abc123"], "RuntimeError('boom')");
    }

    #[test]
    fn parse_allocation_response_accepts_structured_body() {
        let body = r#"{"success":true,"successful":true,"failing":[],"errors":{}}"#;
        let resp = parse_allocation_response(200, body.to_string()).unwrap();
        assert!(resp.success);
        assert!(resp.successful);
    }

    #[test]
    fn parse_allocation_response_surfaces_error_body() {
        // aleph-vm's allocation admission gate refuses with a 503 whose body is
        // `{"error": "..."}`, not the structured object. The old code fed this
        // to serde and produced an opaque `missing field \`success\`` error.
        let body = r#"{"error": "This CRN cannot host the requested instance at this time."}"#;
        let err = parse_allocation_response(503, body.to_string()).unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("This CRN cannot host the requested instance at this time."),
            "expected the CRN's message, got: {msg}"
        );
        assert!(
            !msg.contains("missing field"),
            "should not leak a serde error, got: {msg}"
        );
    }

    #[test]
    fn parse_allocation_response_falls_back_to_raw_body() {
        // A body that is neither the structured object nor `{"error": ...}`
        // (e.g. a plain-text gateway error) is surfaced verbatim.
        let err = parse_allocation_response(502, "upstream timeout".to_string()).unwrap_err();
        assert!(err.to_string().contains("upstream timeout"));
    }

    #[test]
    fn deserialize_log_entry_stdout() {
        let json = r#"{"type": "stdout", "message": "hello world"}"#;
        let entry: LogEntry = serde_json::from_str(json).unwrap();
        assert_eq!(entry.log_type, LogType::Stdout);
        assert_eq!(entry.message, "hello world");
    }

    #[test]
    fn deserialize_log_entry_system() {
        let json = r#"{"type": "system", "message": "VM is starting"}"#;
        let entry: LogEntry = serde_json::from_str(json).unwrap();
        assert_eq!(entry.log_type, LogType::System);
    }

    #[test]
    fn deserialize_backup_metadata_minimal() {
        let json = r#"{
            "backup_id": "abc_123",
            "size": 12345,
            "checksum": "sha256:deadbeef",
            "expires_at": "2026-05-24T12:00:00.000000Z",
            "download_url": "https://crn.example/control/machine/abc/backup/abc_123?signature=x&expires=1"
        }"#;
        let meta: BackupMetadata = serde_json::from_str(json).unwrap();
        assert_eq!(meta.backup_id, "abc_123");
        assert_eq!(meta.size, 12345);
        assert_eq!(meta.checksum, "sha256:deadbeef");
        assert!(meta.volumes.is_empty());
        assert!(meta.extra.is_empty());
    }

    #[test]
    fn deserialize_backup_metadata_with_volumes_and_extra() {
        let json = r#"{
            "backup_id": "abc_123",
            "size": 12345,
            "checksum": "sha256:deadbeef",
            "expires_at": "2026-05-24T12:00:00.000000Z",
            "download_url": "https://crn.example/path",
            "volumes": ["data", "cache"],
            "future_field": "ignored-but-preserved"
        }"#;
        let meta: BackupMetadata = serde_json::from_str(json).unwrap();
        assert_eq!(meta.volumes, vec!["data".to_string(), "cache".to_string()]);
        assert_eq!(meta.extra["future_field"], "ignored-but-preserved");
        assert_eq!(
            meta.extra.len(),
            1,
            "extra should only contain unknown fields, not absorb known ones"
        );
    }

    #[test]
    fn p256_pubkey_to_jwk_format() {
        let signing_key = SigningKey::random(&mut p256::elliptic_curve::rand_core::OsRng);
        let verifying_key = signing_key.verifying_key();
        let jwk = p256_pubkey_to_jwk(verifying_key);

        assert_eq!(jwk["kty"], "EC");
        assert_eq!(jwk["crv"], "P-256");
        // x and y are base64url-no-pad strings of 32 bytes -> 43 chars
        assert_eq!(jwk["x"].as_str().unwrap().len(), 43);
        assert_eq!(jwk["y"].as_str().unwrap().len(), 43);
        // Must not contain padding
        assert!(!jwk["x"].as_str().unwrap().contains('='));
    }

    #[test]
    fn sign_operation_header_structure() {
        let signing_key = SigningKey::random(&mut p256::elliptic_curve::rand_core::OsRng);
        let domain = "node.example.com";
        let method = "POST";
        let path = "/control/machine/abc123/stop";

        let header = sign_operation(&signing_key, domain, method, path);

        let parsed: serde_json::Value = serde_json::from_str(&header).unwrap();
        let payload_hex = parsed["payload"].as_str().unwrap();
        let sig_hex = parsed["signature"].as_str().unwrap();

        // Payload is hex-encoded JSON
        let payload_bytes = hex::decode(payload_hex).unwrap();
        let payload: serde_json::Value = serde_json::from_slice(&payload_bytes).unwrap();
        assert_eq!(payload["method"], "POST");
        assert_eq!(payload["path"], "/control/machine/abc123/stop");
        assert_eq!(payload["domain"], "node.example.com");
        assert!(payload["time"].as_str().unwrap().ends_with("Z"));

        // Signature is hex-encoded and non-empty
        assert!(!sig_hex.is_empty());
        let sig_bytes = hex::decode(sig_hex).unwrap();
        assert!(!sig_bytes.is_empty());
    }

    #[test]
    fn sign_operation_signature_verifies() {
        use p256::ecdsa::{Signature, signature::Verifier};

        let signing_key = SigningKey::random(&mut p256::elliptic_curve::rand_core::OsRng);
        let verifying_key = signing_key.verifying_key();
        let header = sign_operation(&signing_key, "example.com", "POST", "/test");

        let parsed: serde_json::Value = serde_json::from_str(&header).unwrap();
        let payload_hex = parsed["payload"].as_str().unwrap();
        let sig_hex = parsed["signature"].as_str().unwrap();

        let payload_bytes = hex::decode(payload_hex).unwrap();
        let sig_bytes = hex::decode(sig_hex).unwrap();
        let signature = Signature::from_der(&sig_bytes)
            .or_else(|_| Signature::from_slice(&sig_bytes))
            .unwrap();

        verifying_key.verify(&payload_bytes, &signature).unwrap();
    }

    #[test]
    fn update_instance_config_url_format() {
        // We can't easily mock reqwest here without bringing in wiremock; this
        // pin documents the URL path that the method uses. The runtime test
        // would otherwise just duplicate what the implementation says.
        let base = Url::parse("https://crn.example.com").unwrap();
        let vm_id_str = "1111111111111111111111111111111111111111111111111111111111111111";
        let joined = base
            .join(&format!("/control/machine/{vm_id_str}/update"))
            .unwrap();
        assert_eq!(
            joined.path(),
            "/control/machine/1111111111111111111111111111111111111111111111111111111111111111/update"
        );
    }

    #[test]
    fn deserialize_active_vm_list_full_shape() {
        let json = serde_json::json!({
            "1111111111111111111111111111111111111111111111111111111111111111": {
                "networking": {
                    "mapped_ports": {
                        "80":  { "host": 24001 },
                        "443": { "host": 24002, "protocol": "tcp" }
                    }
                },
                "irrelevant_field": "ignored"
            }
        });
        let list: ActiveVmList = serde_json::from_value(json).unwrap();
        assert_eq!(list.0.len(), 1);
        let (_, vm) = list.0.iter().next().unwrap();
        let net = vm.networking.as_ref().unwrap();
        assert_eq!(net.mapped_ports.get(&80).unwrap().host, 24001);
        assert_eq!(net.mapped_ports.get(&443).unwrap().host, 24002);
        assert_eq!(
            net.mapped_ports.get(&443).unwrap().extra.get("protocol"),
            Some(&serde_json::json!("tcp"))
        );
    }

    #[test]
    fn deserialize_active_vm_list_missing_networking() {
        let json = serde_json::json!({
            "1111111111111111111111111111111111111111111111111111111111111111": {}
        });
        let list: ActiveVmList = serde_json::from_value(json).unwrap();
        let (_, vm) = list.0.iter().next().unwrap();
        assert!(vm.networking.is_none());
        assert!(vm.state.is_none());
        assert!(!vm.running);
        assert!(vm.allocation.is_none());
    }

    #[test]
    fn deserialize_active_vm_stage_fields() {
        let json = serde_json::json!({
            "1111111111111111111111111111111111111111111111111111111111111111": {
                "state": "booting",
                "running": false,
                "allocation": { "state": "downloading" }
            },
            "2222222222222222222222222222222222222222222222222222222222222222": {
                "allocation": {
                    "state": "failed",
                    "error": {
                        "code": "download_failed",
                        "message": "A resource this VM needs could not be downloaded"
                    }
                }
            }
        });
        let list: ActiveVmList = serde_json::from_value(json).unwrap();
        let booting: ItemHash = "1111111111111111111111111111111111111111111111111111111111111111"
            .parse()
            .unwrap();
        let vm = list.0.get(&booting).unwrap();
        assert_eq!(vm.state.as_deref(), Some("booting"));
        assert!(!vm.running);
        assert_eq!(
            vm.allocation.as_ref().unwrap().state.as_deref(),
            Some("downloading")
        );

        let failed_hash: ItemHash =
            "2222222222222222222222222222222222222222222222222222222222222222"
                .parse()
                .unwrap();
        let failed = list.0.get(&failed_hash).unwrap();
        let error = failed.allocation.as_ref().unwrap().error.as_ref().unwrap();
        assert_eq!(error.code.as_deref(), Some("download_failed"));
        assert_eq!(
            error.message.as_deref(),
            Some("A resource this VM needs could not be downloaded")
        );
    }

    #[test]
    fn deserialize_active_vm_list_empty() {
        let json = serde_json::json!({});
        let list: ActiveVmList = serde_json::from_value(json).unwrap();
        assert!(list.0.is_empty());
    }

    #[tokio::test]
    async fn fetch_active_vms_decodes_response() {
        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("GET"))
            .and(wiremock::matchers::path("/v2/about/executions/list"))
            .respond_with(
                // Mirrors the real CRN `/v2/about/executions/list` shape:
                // concrete `*_ip` addresses plus `*_network` CIDRs and the
                // host's public IPv4, not the v1 `ipv4`/`ipv6` keys.
                wiremock::ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "a41fb91c3e68370759b72338dd1947f18e2ed883837aec5dc731d5f427f90564": {
                        "networking": {
                            "mapped_ports": { "22": { "host": 24221, "tcp": true, "udp": false } },
                            "ipv4_network": "172.16.7.0/24",
                            "host_ipv4": "37.27.143.174",
                            "ipv6_network": "fc00:1:2:3:1:abcd:1234:5670/124",
                            "ipv6_ip": "fc00:1:2:3:1:abcd:1234:5671",
                            "ipv4_ip": "172.16.7.2"
                        }
                    }
                })),
            )
            .mount(&server)
            .await;

        let http = reqwest::Client::new();
        let url = url::Url::parse(&server.uri()).unwrap();
        let list = super::fetch_active_vms(&http, &url).await.expect("ok");

        let vm_id: ItemHash = "a41fb91c3e68370759b72338dd1947f18e2ed883837aec5dc731d5f427f90564"
            .parse()
            .unwrap();
        let entry = list.0.get(&vm_id).expect("vm present");
        let net = entry.networking.as_ref().expect("networking present");
        assert_eq!(net.ipv6_ip.as_deref(), Some("fc00:1:2:3:1:abcd:1234:5671"));
        assert_eq!(
            net.ipv6_network.as_deref(),
            Some("fc00:1:2:3:1:abcd:1234:5670/124")
        );
        assert_eq!(net.ipv4_ip.as_deref(), Some("172.16.7.2"));
        assert_eq!(net.ipv4_network.as_deref(), Some("172.16.7.0/24"));
        assert_eq!(net.host_ipv4.as_deref(), Some("37.27.143.174"));
        assert_eq!(net.mapped_ports.len(), 1);
        assert_eq!(net.mapped_ports.get(&22).map(|m| m.host), Some(24221));
    }

    #[cfg(feature = "account-evm")]
    #[test]
    fn crn_client_new_succeeds() {
        use aleph_types::account::EvmAccount;

        let account = EvmAccount::new(Chain::Ethereum, &[1u8; 32]).unwrap();
        let url = Url::parse("https://node.example.com").unwrap();
        let client = CrnClient::new(&account, url).unwrap();

        assert_eq!(client.domain, "node.example.com");
    }

    #[cfg(feature = "account-evm")]
    #[test]
    fn build_signed_pubkey_header_structure() {
        use aleph_types::account::EvmAccount;

        let account = EvmAccount::new(Chain::Ethereum, &[1u8; 32]).unwrap();
        let domain = "node.example.com";
        let signing_key = SigningKey::random(&mut p256::elliptic_curve::rand_core::OsRng);

        let header = build_signed_pubkey_header(&account, domain, &signing_key).unwrap();

        let parsed: serde_json::Value = serde_json::from_str(&header).unwrap();
        assert_eq!(parsed["sender"], account.address().to_string());
        assert!(!parsed["payload"].as_str().unwrap().is_empty());
        assert!(parsed["signature"].as_str().unwrap().starts_with("0x"));
        assert_eq!(parsed["content"]["domain"], domain);

        // The payload is hex-encoded JSON -- decode and verify structure
        let payload_hex = parsed["payload"].as_str().unwrap();
        let payload_bytes = hex::decode(payload_hex).unwrap();
        let payload: serde_json::Value = serde_json::from_slice(&payload_bytes).unwrap();
        assert_eq!(payload["alg"], "ECDSA");
        assert_eq!(payload["domain"], domain);
        assert_eq!(payload["address"], account.address().to_string());
        assert_eq!(payload["chain"], "ETH");
        assert!(payload["pubkey"]["kty"] == "EC");
        assert!(payload["expires"].as_str().unwrap().ends_with("Z"));
    }

    #[cfg(feature = "account-evm")]
    #[test]
    fn build_signed_pubkey_header_normalizes_evm_chain_to_eth() {
        use aleph_types::account::EvmAccount;

        // A non-ETH EVM account (e.g. migrated with chain=BASE) must still send
        // "ETH" in the auth payload -- the CRN only accepts ETH/SOL and rejects
        // anything else with "Invalid X-SignedPubKey data". Regression for that.
        let account = EvmAccount::new(Chain::Base, &[1u8; 32]).unwrap();
        let signing_key = SigningKey::random(&mut p256::elliptic_curve::rand_core::OsRng);

        let header =
            build_signed_pubkey_header(&account, "node.example.com", &signing_key).unwrap();

        let parsed: serde_json::Value = serde_json::from_str(&header).unwrap();
        let payload_bytes = hex::decode(parsed["payload"].as_str().unwrap()).unwrap();
        let payload: serde_json::Value = serde_json::from_slice(&payload_bytes).unwrap();
        assert_eq!(payload["chain"], "ETH");
    }

    #[test]
    fn deserialize_restore_response() {
        let json = r#"{
            "status": "restored",
            "vm_hash": "abc123",
            "old_rootfs_backup": "/var/lib/aleph/backups/abc123-old.qcow2"
        }"#;
        let resp: RestoreResponse = serde_json::from_str(json).unwrap();
        assert_eq!(resp.status, "restored");
        assert_eq!(resp.vm_hash, "abc123");
        assert_eq!(
            resp.old_rootfs_backup.as_deref(),
            Some("/var/lib/aleph/backups/abc123-old.qcow2")
        );
    }

    #[cfg(feature = "account-evm")]
    #[tokio::test]
    async fn create_backup_returns_started_on_202() {
        use aleph_types::account::EvmAccount;
        use wiremock::matchers::{method, path, query_param};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        let vm = "5a586d6f59f6c2e6862f155204626dcf01a6ec1107e7aba67063cd48ffe41d99";
        Mock::given(method("POST"))
            .and(path(format!("/control/machine/{vm}/backup")))
            .and(query_param("include_volumes", "true"))
            .and(query_param("skip_fsfreeze", "true"))
            .respond_with(ResponseTemplate::new(202).set_body_string(""))
            .mount(&server)
            .await;

        let account = EvmAccount::new(Chain::Ethereum, &[1u8; 32]).unwrap();
        let url = Url::parse(&server.uri()).unwrap();
        let client = CrnClient::new(&account, url).unwrap();
        let result = client
            .create_backup(
                &vm.parse().unwrap(),
                CreateBackupOpts {
                    include_volumes: true,
                    skip_fsfreeze: true,
                },
            )
            .await
            .unwrap();
        assert!(matches!(result, CreateBackup::Started));
    }

    #[cfg(feature = "account-evm")]
    #[tokio::test]
    async fn create_backup_returns_complete_on_200() {
        use aleph_types::account::EvmAccount;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        let vm = "5a586d6f59f6c2e6862f155204626dcf01a6ec1107e7aba67063cd48ffe41d99";
        Mock::given(method("POST"))
            .and(path(format!("/control/machine/{vm}/backup")))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "backup_id": "abc_1",
                "size": 100,
                "checksum": "sha256:deadbeef",
                "expires_at": "2026-05-24T12:00:00.000000Z",
                "download_url": "https://crn.example/path"
            })))
            .mount(&server)
            .await;

        let account = EvmAccount::new(Chain::Ethereum, &[1u8; 32]).unwrap();
        let url = Url::parse(&server.uri()).unwrap();
        let client = CrnClient::new(&account, url).unwrap();
        let result = client
            .create_backup(&vm.parse().unwrap(), CreateBackupOpts::default())
            .await
            .unwrap();
        match result {
            CreateBackup::Complete(meta) => {
                assert_eq!(meta.backup_id, "abc_1");
                assert_eq!(meta.size, 100);
            }
            CreateBackup::Started => panic!("expected Complete"),
        }
    }

    #[cfg(feature = "account-evm")]
    #[tokio::test]
    async fn get_backup_in_progress_on_202() {
        use aleph_types::account::EvmAccount;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        let vm = "5a586d6f59f6c2e6862f155204626dcf01a6ec1107e7aba67063cd48ffe41d99";
        Mock::given(method("GET"))
            .and(path(format!("/control/machine/{vm}/backup")))
            .respond_with(ResponseTemplate::new(202))
            .mount(&server)
            .await;
        let account = EvmAccount::new(Chain::Ethereum, &[1u8; 32]).unwrap();
        let client = CrnClient::new(&account, Url::parse(&server.uri()).unwrap()).unwrap();
        let result = client.get_backup(&vm.parse().unwrap()).await.unwrap();
        assert!(matches!(result, BackupStatus::InProgress));
    }

    #[cfg(feature = "account-evm")]
    #[tokio::test]
    async fn get_backup_complete_on_200() {
        use aleph_types::account::EvmAccount;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        let vm = "5a586d6f59f6c2e6862f155204626dcf01a6ec1107e7aba67063cd48ffe41d99";
        Mock::given(method("GET"))
            .and(path(format!("/control/machine/{vm}/backup")))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "backup_id": "abc_1",
                "size": 100,
                "checksum": "sha256:beef",
                "expires_at": "2026-05-24T12:00:00.000000Z",
                "download_url": "https://crn.example/path"
            })))
            .mount(&server)
            .await;
        let account = EvmAccount::new(Chain::Ethereum, &[1u8; 32]).unwrap();
        let client = CrnClient::new(&account, Url::parse(&server.uri()).unwrap()).unwrap();
        match client.get_backup(&vm.parse().unwrap()).await.unwrap() {
            BackupStatus::Complete(meta) => assert_eq!(meta.backup_id, "abc_1"),
            other => panic!("expected Complete, got {other:?}"),
        }
    }

    #[cfg(feature = "account-evm")]
    #[tokio::test]
    async fn get_backup_not_found_on_404() {
        use aleph_types::account::EvmAccount;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        let vm = "5a586d6f59f6c2e6862f155204626dcf01a6ec1107e7aba67063cd48ffe41d99";
        Mock::given(method("GET"))
            .and(path(format!("/control/machine/{vm}/backup")))
            .respond_with(ResponseTemplate::new(404))
            .mount(&server)
            .await;
        let account = EvmAccount::new(Chain::Ethereum, &[1u8; 32]).unwrap();
        let client = CrnClient::new(&account, Url::parse(&server.uri()).unwrap()).unwrap();
        let result = client.get_backup(&vm.parse().unwrap()).await.unwrap();
        assert!(matches!(result, BackupStatus::NotFound));
    }

    #[cfg(feature = "account-evm")]
    #[tokio::test]
    async fn start_instance_returns_success_on_200() {
        use aleph_types::account::EvmAccount;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        let vm = "5a586d6f59f6c2e6862f155204626dcf01a6ec1107e7aba67063cd48ffe41d99";
        Mock::given(method("POST"))
            .and(path(format!("/control/machine/{vm}/start")))
            .respond_with(ResponseTemplate::new(200))
            .mount(&server)
            .await;
        let account = EvmAccount::new(Chain::Ethereum, &[1u8; 32]).unwrap();
        let client = CrnClient::new(&account, Url::parse(&server.uri()).unwrap()).unwrap();
        let result = client.start_instance(&vm.parse().unwrap()).await.unwrap();
        assert!(result.success);
        assert!(result.successful);
        assert!(result.failing.is_empty());
        assert!(result.errors.is_empty());
    }

    #[cfg(feature = "account-evm")]
    #[tokio::test]
    async fn start_instance_maps_402_to_payment_required() {
        use aleph_types::account::EvmAccount;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        let vm = "5a586d6f59f6c2e6862f155204626dcf01a6ec1107e7aba67063cd48ffe41d99";
        Mock::given(method("POST"))
            .and(path(format!("/control/machine/{vm}/start")))
            .respond_with(ResponseTemplate::new(402))
            .mount(&server)
            .await;
        let account = EvmAccount::new(Chain::Ethereum, &[1u8; 32]).unwrap();
        let client = CrnClient::new(&account, Url::parse(&server.uri()).unwrap()).unwrap();
        let err = client
            .start_instance(&vm.parse().unwrap())
            .await
            .unwrap_err();
        assert!(matches!(err, CrnError::PaymentRequired(_)));
    }

    #[cfg(feature = "account-evm")]
    #[tokio::test]
    async fn start_instance_maps_403_to_unauthorized() {
        use aleph_types::account::EvmAccount;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        let vm = "5a586d6f59f6c2e6862f155204626dcf01a6ec1107e7aba67063cd48ffe41d99";
        Mock::given(method("POST"))
            .and(path(format!("/control/machine/{vm}/start")))
            .respond_with(ResponseTemplate::new(403).set_body_string("Unauthorized sender"))
            .mount(&server)
            .await;
        let account = EvmAccount::new(Chain::Ethereum, &[1u8; 32]).unwrap();
        let client = CrnClient::new(&account, Url::parse(&server.uri()).unwrap()).unwrap();
        let err = client
            .start_instance(&vm.parse().unwrap())
            .await
            .unwrap_err();
        assert!(matches!(err, CrnError::Unauthorized(body) if body == "Unauthorized sender"));
    }

    #[cfg(feature = "account-evm")]
    #[tokio::test]
    async fn start_instance_falls_back_to_notify_on_404() {
        use aleph_types::account::EvmAccount;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        let vm = "5a586d6f59f6c2e6862f155204626dcf01a6ec1107e7aba67063cd48ffe41d99";
        Mock::given(method("POST"))
            .and(path(format!("/control/machine/{vm}/start")))
            .respond_with(ResponseTemplate::new(404))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/control/allocation/notify"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "success": true,
                "successful": true,
                "failing": [],
                "errors": {},
            })))
            // Panics on drop if the fallback never hit the notify path.
            .expect(1)
            .mount(&server)
            .await;
        let account = EvmAccount::new(Chain::Ethereum, &[1u8; 32]).unwrap();
        let client = CrnClient::new(&account, Url::parse(&server.uri()).unwrap()).unwrap();
        let result = client.start_instance(&vm.parse().unwrap()).await.unwrap();
        assert!(result.success);
        assert!(result.successful);
    }

    #[cfg(feature = "account-evm")]
    #[tokio::test]
    async fn start_instance_allocation_parses_notify_response() {
        use aleph_types::account::EvmAccount;
        use wiremock::matchers::{body_json, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        let vm = "5a586d6f59f6c2e6862f155204626dcf01a6ec1107e7aba67063cd48ffe41d99";
        let vm_hash: ItemHash = vm.parse().unwrap();
        Mock::given(method("POST"))
            .and(path("/control/allocation/notify"))
            .and(body_json(serde_json::json!({ "instance": vm })))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "success": true,
                "successful": true,
                "failing": [],
                "errors": {},
            })))
            .mount(&server)
            .await;
        let account = EvmAccount::new(Chain::Ethereum, &[1u8; 32]).unwrap();
        let client = CrnClient::new(&account, Url::parse(&server.uri()).unwrap()).unwrap();
        let result = client.start_instance_allocation(&vm_hash).await.unwrap();
        assert!(result.success);
        assert!(result.successful);
    }

    #[cfg(feature = "account-evm")]
    #[tokio::test]
    async fn delete_backup_succeeds_on_200() {
        use aleph_types::account::EvmAccount;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        let vm = "5a586d6f59f6c2e6862f155204626dcf01a6ec1107e7aba67063cd48ffe41d99";
        let backup_id = "abc_1";
        Mock::given(method("DELETE"))
            .and(path(format!("/control/machine/{vm}/backup/{backup_id}")))
            .respond_with(ResponseTemplate::new(200))
            .mount(&server)
            .await;
        let account = EvmAccount::new(Chain::Ethereum, &[1u8; 32]).unwrap();
        let client = CrnClient::new(&account, Url::parse(&server.uri()).unwrap()).unwrap();
        client
            .delete_backup(&vm.parse().unwrap(), backup_id)
            .await
            .unwrap();
    }

    #[cfg(feature = "account-evm")]
    #[tokio::test]
    async fn restore_from_volume_posts_json_and_decodes_response() {
        use aleph_types::account::EvmAccount;
        use wiremock::matchers::{body_json, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        let vm = "5a586d6f59f6c2e6862f155204626dcf01a6ec1107e7aba67063cd48ffe41d99";
        let volume_ref = "d704be0b15e2fb600c5998581cb9af01bd74a9cf61b586ccc849ad78e0709d77";
        Mock::given(method("POST"))
            .and(path(format!("/control/machine/{vm}/restore")))
            .and(body_json(serde_json::json!({ "volume_ref": volume_ref })))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "status": "restored",
                "vm_hash": vm,
                "old_rootfs_backup": "/var/lib/aleph/backups/old.qcow2"
            })))
            .mount(&server)
            .await;
        let account = EvmAccount::new(Chain::Ethereum, &[1u8; 32]).unwrap();
        let client = CrnClient::new(&account, Url::parse(&server.uri()).unwrap()).unwrap();
        let resp = client
            .restore_from_volume(&vm.parse().unwrap(), volume_ref)
            .await
            .unwrap();
        assert_eq!(resp.status, "restored");
        assert_eq!(resp.vm_hash, vm);
    }

    #[cfg(feature = "account-evm")]
    #[test]
    fn restore_endpoint_returns_url_and_two_auth_headers() {
        use aleph_types::account::EvmAccount;
        let account = EvmAccount::new(Chain::Ethereum, &[1u8; 32]).unwrap();
        let url = Url::parse("https://crn.example/").unwrap();
        let client = CrnClient::new(&account, url).unwrap();
        let vm = "5a586d6f59f6c2e6862f155204626dcf01a6ec1107e7aba67063cd48ffe41d99"
            .parse()
            .unwrap();
        let endpoint = client.restore_endpoint(&vm).unwrap();
        assert_eq!(
            endpoint.url.as_str(),
            "https://crn.example/control/machine/5a586d6f59f6c2e6862f155204626dcf01a6ec1107e7aba67063cd48ffe41d99/restore"
        );
        let names: Vec<&str> = endpoint.headers.iter().map(|(n, _)| *n).collect();
        assert!(names.contains(&"X-SignedPubKey"));
        assert!(names.contains(&"X-SignedOperation"));
        for (_, value) in &endpoint.headers {
            assert!(!value.is_empty());
        }
    }

    #[cfg(feature = "account-evm")]
    #[tokio::test]
    async fn delete_backup_surfaces_404_as_api_error() {
        use aleph_types::account::EvmAccount;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        let vm = "5a586d6f59f6c2e6862f155204626dcf01a6ec1107e7aba67063cd48ffe41d99";
        let backup_id = "abc_1";
        Mock::given(method("DELETE"))
            .and(path(format!("/control/machine/{vm}/backup/{backup_id}")))
            .respond_with(ResponseTemplate::new(404).set_body_string("no such backup"))
            .mount(&server)
            .await;
        let account = EvmAccount::new(Chain::Ethereum, &[1u8; 32]).unwrap();
        let client = CrnClient::new(&account, Url::parse(&server.uri()).unwrap()).unwrap();
        let err = client
            .delete_backup(&vm.parse().unwrap(), backup_id)
            .await
            .unwrap_err();
        match err {
            CrnError::Api { status, body } => {
                assert_eq!(status, 404);
                assert!(body.contains("no such backup"));
            }
            other => panic!("expected Api error, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn fetch_platform_certificate_returns_bytes() {
        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("GET"))
            .and(wiremock::matchers::path("/about/certificates"))
            .respond_with(
                wiremock::ResponseTemplate::new(200).set_body_bytes(b"PEM-bytes-here".to_vec()),
            )
            .mount(&server)
            .await;

        let http = reqwest::Client::new();
        let url = url::Url::parse(&server.uri()).unwrap();
        let bytes = super::fetch_platform_certificate(&http, &url)
            .await
            .unwrap();
        assert_eq!(bytes, b"PEM-bytes-here");
    }

    #[tokio::test]
    async fn fetch_platform_certificate_surfaces_non_200() {
        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("GET"))
            .and(wiremock::matchers::path("/about/certificates"))
            .respond_with(
                wiremock::ResponseTemplate::new(503).set_body_string("temporarily unavailable"),
            )
            .mount(&server)
            .await;

        let http = reqwest::Client::new();
        let url = url::Url::parse(&server.uri()).unwrap();
        let err = super::fetch_platform_certificate(&http, &url)
            .await
            .unwrap_err();
        assert!(matches!(err, crate::crn::CrnError::Api { status: 503, .. }));
    }

    #[cfg(feature = "account-evm")]
    #[tokio::test]
    async fn initialize_confidential_posts_signed_multipart() {
        use aleph_types::account::EvmAccount;
        use aleph_types::chain::Chain;

        let server = wiremock::MockServer::start().await;
        let captured_body = std::sync::Arc::new(std::sync::Mutex::new(Vec::<u8>::new()));
        let captured_ct = std::sync::Arc::new(std::sync::Mutex::new(String::new()));
        let captured_has_pubkey = std::sync::Arc::new(std::sync::Mutex::new(false));
        let captured_has_op = std::sync::Arc::new(std::sync::Mutex::new(false));

        let body_handle = captured_body.clone();
        let ct_handle = captured_ct.clone();
        let pk_handle = captured_has_pubkey.clone();
        let op_handle = captured_has_op.clone();

        wiremock::Mock::given(wiremock::matchers::method("POST"))
            .and(wiremock::matchers::path(
                "/control/machine/1111111111111111111111111111111111111111111111111111111111111111/confidential/initialize",
            ))
            .respond_with(move |req: &wiremock::Request| {
                *body_handle.lock().unwrap() = req.body.clone();
                *ct_handle.lock().unwrap() = req
                    .headers
                    .get("content-type")
                    .map(|v| v.to_str().unwrap_or_default().to_string())
                    .unwrap_or_default();
                *pk_handle.lock().unwrap() = req.headers.contains_key("x-signedpubkey");
                *op_handle.lock().unwrap() = req.headers.contains_key("x-signedoperation");
                wiremock::ResponseTemplate::new(200)
            })
            .mount(&server)
            .await;

        let account = EvmAccount::new(Chain::Ethereum, &[1u8; 32]).unwrap();
        let client = CrnClient::new(&account, server.uri().parse().unwrap()).unwrap();
        let vm_id: ItemHash = "1111111111111111111111111111111111111111111111111111111111111111"
            .parse()
            .unwrap();

        client
            .initialize_confidential(&vm_id, b"session-bytes", b"godh-bytes")
            .await
            .unwrap();

        assert!(
            captured_ct
                .lock()
                .unwrap()
                .starts_with("multipart/form-data")
        );
        assert!(*captured_has_pubkey.lock().unwrap());
        assert!(*captured_has_op.lock().unwrap());
        let body = captured_body.lock().unwrap();
        let body_str = std::str::from_utf8(&body).unwrap_or_default();
        assert!(body_str.contains("name=\"session\""));
        assert!(body_str.contains("name=\"godh\""));
        assert!(body_str.contains("session-bytes"));
        assert!(body_str.contains("godh-bytes"));
    }

    #[cfg(feature = "account-evm")]
    #[tokio::test]
    async fn get_measurement_deserializes_response() {
        use crate::confidential::SEVInfo;
        use aleph_types::account::EvmAccount;
        use aleph_types::chain::Chain;

        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("GET"))
            .and(wiremock::matchers::path(
                "/control/machine/1111111111111111111111111111111111111111111111111111111111111111/confidential/measurement",
            ))
            .respond_with(
                wiremock::ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "sev_info": {
                        "api_major": 1,
                        "api_minor": 55,
                        "build_id": 24,
                        "policy": 1
                    },
                    "launch_measure": "ls2jv10V3HVShVI/RHCo/a43WO0soLZf0huU9ZZstIxRFA2okCqH/Z6nh2uPH9e8"
                })),
            )
            .mount(&server)
            .await;

        let account = EvmAccount::new(Chain::Ethereum, &[1u8; 32]).unwrap();
        let client = CrnClient::new(&account, server.uri().parse().unwrap()).unwrap();
        let vm_id: ItemHash = "1111111111111111111111111111111111111111111111111111111111111111"
            .parse()
            .unwrap();

        let measurement = client.get_measurement(&vm_id).await.unwrap();
        assert_eq!(
            measurement.sev_info,
            SEVInfo {
                api_major: 1,
                api_minor: 55,
                build_id: 24,
                policy: 1
            }
        );
        assert!(measurement.launch_measure.starts_with("ls2jv10"));
    }

    #[cfg(feature = "account-evm")]
    #[tokio::test]
    async fn get_measurement_returns_vm_not_found_on_404() {
        use aleph_types::account::EvmAccount;
        use aleph_types::chain::Chain;

        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("GET"))
            .and(wiremock::matchers::path(
                "/control/machine/1111111111111111111111111111111111111111111111111111111111111111/confidential/measurement",
            ))
            .respond_with(wiremock::ResponseTemplate::new(404).set_body_string("not found"))
            .mount(&server)
            .await;

        let account = EvmAccount::new(Chain::Ethereum, &[1u8; 32]).unwrap();
        let client = CrnClient::new(&account, server.uri().parse().unwrap()).unwrap();
        let vm_id: ItemHash = "1111111111111111111111111111111111111111111111111111111111111111"
            .parse()
            .unwrap();

        let err = client.get_measurement(&vm_id).await.unwrap_err();
        assert!(matches!(err, CrnError::VmNotFound(_)));
    }

    #[cfg(feature = "account-evm")]
    #[tokio::test]
    async fn inject_secret_posts_signed_json() {
        use aleph_types::account::EvmAccount;
        use aleph_types::chain::Chain;

        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("POST"))
            .and(wiremock::matchers::path(
                "/control/machine/1111111111111111111111111111111111111111111111111111111111111111/confidential/inject_secret",
            ))
            .and(wiremock::matchers::body_json(serde_json::json!({
                "packet_header": "AAAA",
                "secret": "BBBB"
            })))
            .and(wiremock::matchers::header_exists("x-signedpubkey"))
            .and(wiremock::matchers::header_exists("x-signedoperation"))
            .respond_with(wiremock::ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
            .mount(&server)
            .await;

        let account = EvmAccount::new(Chain::Ethereum, &[1u8; 32]).unwrap();
        let client = CrnClient::new(&account, server.uri().parse().unwrap()).unwrap();
        let vm_id: ItemHash = "1111111111111111111111111111111111111111111111111111111111111111"
            .parse()
            .unwrap();

        client.inject_secret(&vm_id, "AAAA", "BBBB").await.unwrap();
    }

    #[cfg(feature = "account-evm")]
    #[tokio::test]
    async fn inject_secret_surfaces_400_as_api_error() {
        use aleph_types::account::EvmAccount;
        use aleph_types::chain::Chain;

        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("POST"))
            .and(wiremock::matchers::path(
                "/control/machine/1111111111111111111111111111111111111111111111111111111111111111/confidential/inject_secret",
            ))
            .respond_with(wiremock::ResponseTemplate::new(400).set_body_string("invalid packet"))
            .mount(&server)
            .await;

        let account = EvmAccount::new(Chain::Ethereum, &[1u8; 32]).unwrap();
        let client = CrnClient::new(&account, server.uri().parse().unwrap()).unwrap();
        let vm_id: ItemHash = "1111111111111111111111111111111111111111111111111111111111111111"
            .parse()
            .unwrap();

        let err = client
            .inject_secret(&vm_id, "AAAA", "BBBB")
            .await
            .unwrap_err();
        assert!(matches!(err, CrnError::Api { status: 400, .. }));
    }

    #[cfg(feature = "account-evm")]
    #[tokio::test]
    async fn reinstall_instance_erase_volumes_sends_true() {
        use aleph_types::account::EvmAccount;
        use wiremock::matchers::{header_exists, method, path, query_param};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        let vm = "5a586d6f59f6c2e6862f155204626dcf01a6ec1107e7aba67063cd48ffe41d99";
        Mock::given(method("POST"))
            .and(path(format!("/control/machine/{vm}/reinstall")))
            .and(query_param("erase_volumes", "true"))
            .and(header_exists("x-signedpubkey"))
            .and(header_exists("x-signedoperation"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&server)
            .await;

        let account = EvmAccount::new(Chain::Ethereum, &[1u8; 32]).unwrap();
        let client = CrnClient::new(&account, Url::parse(&server.uri()).unwrap()).unwrap();
        client
            .reinstall_instance(&vm.parse().unwrap(), true)
            .await
            .unwrap();
    }

    #[cfg(feature = "account-evm")]
    #[tokio::test]
    async fn reinstall_instance_keep_data_sends_false() {
        use aleph_types::account::EvmAccount;
        use wiremock::matchers::{method, path, query_param};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        let vm = "5a586d6f59f6c2e6862f155204626dcf01a6ec1107e7aba67063cd48ffe41d99";
        Mock::given(method("POST"))
            .and(path(format!("/control/machine/{vm}/reinstall")))
            .and(query_param("erase_volumes", "false"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&server)
            .await;

        let account = EvmAccount::new(Chain::Ethereum, &[1u8; 32]).unwrap();
        let client = CrnClient::new(&account, Url::parse(&server.uri()).unwrap()).unwrap();
        client
            .reinstall_instance(&vm.parse().unwrap(), false)
            .await
            .unwrap();
    }

    #[cfg(feature = "account-evm")]
    #[tokio::test]
    async fn reinstall_instance_surfaces_404_as_vm_not_found() {
        use aleph_types::account::EvmAccount;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        let vm = "5a586d6f59f6c2e6862f155204626dcf01a6ec1107e7aba67063cd48ffe41d99";
        Mock::given(method("POST"))
            .and(path(format!("/control/machine/{vm}/reinstall")))
            .respond_with(ResponseTemplate::new(404).set_body_string("unknown vm"))
            .mount(&server)
            .await;

        let account = EvmAccount::new(Chain::Ethereum, &[1u8; 32]).unwrap();
        let client = CrnClient::new(&account, Url::parse(&server.uri()).unwrap()).unwrap();
        let err = client
            .reinstall_instance(&vm.parse().unwrap(), true)
            .await
            .unwrap_err();
        assert!(matches!(err, CrnError::VmNotFound(_)));
    }
}
