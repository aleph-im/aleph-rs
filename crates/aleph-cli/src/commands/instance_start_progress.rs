//! Stage-level progress for starting an instance on a CRN.
//!
//! aleph-vm does not expose byte-level download progress to owners: the
//! allocation block in `/v2/about/executions/list` covers scheduler plans, and
//! an owner start downloads inside the request handler. What we can observe is
//! the stage: absent from the CRN while its image is fetched, then
//! `defined`/`booting`, then `running`.
//!
//! A 504 from the CRN's reverse proxy is haproxy's five-minute server timeout,
//! not a failed start: the handler keeps downloading server-side. The caller
//! keeps polling instead of reporting the 504 as fatal.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use aleph_sdk::crn::{
    ActiveVm, AllocationResponse, CrnClient, CrnError, fetch_active_vms, fetch_executions,
};
use aleph_types::item_hash::ItemHash;
use anyhow::{Result, bail};
use url::Url;

/// Interval between polls of the CRN's execution list while a start is in
/// flight or recovering from a gateway timeout.
pub(crate) const START_PROGRESS_POLL_INTERVAL: Duration = Duration::from_secs(2);

/// How long to keep polling after the CRN's proxy answers 504 before giving
/// up. The download continues on the host, so this is deliberately generous.
pub(crate) const START_RECOVERY_TIMEOUT: Duration = Duration::from_secs(30 * 60);

/// One observable phase of an in-flight start.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum StartStage {
    /// The execution list could not be read yet.
    Contacting,
    /// The CRN is reading and verifying the instance message.
    Resolving,
    /// The CRN is fetching the instance image (or waiting on a shared one).
    Downloading,
    /// The supervisor has the VM and is booting it.
    Starting,
    /// The supervisor reports the VM running.
    Running,
    /// The CRN reports a terminal failure for the start.
    Failed {
        code: Option<String>,
        message: Option<String>,
    },
    /// The reverse proxy timed out waiting for the start response, but the
    /// host may still be working on the VM.
    GatewayTimeout,
}

/// Map one execution-list entry to the stage it represents.
///
/// `recovering` is set once the start request itself has ended with a 504:
/// from then on a `failed` supervisor state is terminal rather than the
/// momentary state a create leaves behind.
pub(crate) fn stage_from_entry(entry: Option<&ActiveVm>, recovering: bool) -> StartStage {
    let Some(entry) = entry else {
        return pending_stage(recovering);
    };

    if let Some(allocation) = &entry.allocation {
        match allocation.state.as_deref() {
            Some("planned" | "resolving") => return StartStage::Resolving,
            Some("downloading") => return StartStage::Downloading,
            Some("failed") => {
                let (code, message) = allocation
                    .error
                    .as_ref()
                    .map(|error| (error.code.clone(), error.message.clone()))
                    .unwrap_or((None, None));
                return StartStage::Failed { code, message };
            }
            _ => {}
        }
    }

    match entry.state.as_deref() {
        Some("running") => return StartStage::Running,
        Some("defined" | "booting" | "stopping" | "stopped") => return StartStage::Starting,
        Some("failed") if recovering => {
            return StartStage::Failed {
                code: None,
                message: None,
            };
        }
        Some("failed") => return StartStage::Starting,
        Some(_) => {}
        None if entry.running => return StartStage::Running,
        None => {}
    }

    // Older CRNs only sent `running`/networking for live VMs.
    if entry.running || entry.networking.is_some() {
        return StartStage::Running;
    }
    StartStage::Starting
}

/// Human-readable description of a stage, without the elapsed-time suffix.
pub(crate) fn describe(stage: &StartStage) -> String {
    match stage {
        StartStage::Contacting => "contacting the CRN".to_string(),
        StartStage::Resolving => "resolving the instance message".to_string(),
        StartStage::Downloading => {
            "preparing the instance (image download may take minutes)".to_string()
        }
        StartStage::Starting => "starting the VM".to_string(),
        StartStage::Running => "VM is running".to_string(),
        StartStage::Failed { code, .. } => match code {
            Some(code) => format!("start failed ({code})"),
            None => "start failed".to_string(),
        },
        StartStage::GatewayTimeout => "gateway timed out; the host is still working".to_string(),
    }
}

/// Format an elapsed duration compactly (e.g. `45s`, `2m 13s`, `1h 04m`).
pub(crate) fn format_elapsed(elapsed: Duration) -> String {
    let secs = elapsed.as_secs();
    if secs < 60 {
        format!("{secs}s")
    } else if secs < 3600 {
        format!("{}m {:02}s", secs / 60, secs % 60)
    } else {
        format!("{}h {:02}m", secs / 3600, (secs % 3600) / 60)
    }
}

/// Renders the current stage on one overwriting stderr line.
///
/// Disabled under `--json` so machine output stays clean.
pub(crate) struct StartProgress {
    enabled: bool,
}

impl StartProgress {
    pub(crate) fn new(enabled: bool) -> Self {
        Self { enabled }
    }

    pub(crate) fn update(&mut self, stage: &StartStage, elapsed: Duration) {
        if !self.enabled {
            return;
        }
        eprint!(
            "\r  CRN: {}... {}",
            describe(stage),
            format_elapsed(elapsed)
        );
    }

    /// Terminate the progress line. No-op when progress is disabled.
    pub(crate) fn finish(&mut self) {
        if self.enabled {
            eprintln!();
        }
    }
}

async fn fetch_stage(
    http: &reqwest::Client,
    crn_url: &Url,
    vm_id: &ItemHash,
    recovering: bool,
) -> StartStage {
    match fetch_active_vms(http, crn_url).await {
        Ok(list) => stage_from_entry(list.0.get(vm_id), recovering),
        Err(CrnError::Api { status: 404, .. }) => {
            // The CRN predates the v2 execution list. The v1 list only knows
            // running VMs, which is still enough to detect completion.
            match fetch_executions(http, crn_url).await {
                Ok(executions) if executions.contains_key(&vm_id.to_string()) => {
                    StartStage::Running
                }
                Ok(_) => pending_stage(recovering),
                Err(_) => StartStage::Contacting,
            }
        }
        Err(_) => StartStage::Contacting,
    }
}

fn pending_stage(recovering: bool) -> StartStage {
    if recovering {
        StartStage::GatewayTimeout
    } else {
        StartStage::Downloading
    }
}

/// Start the VM while polling the CRN for the stage it has reached.
///
/// Returns the start response on success. A 504 is not surfaced: it means the
/// proxy stopped waiting, so the recovery loop polls until the CRN reports
/// the VM running (or fails/times out).
pub(crate) async fn start_with_progress(
    client: &CrnClient,
    http: &reqwest::Client,
    crn_url: &Url,
    vm_id: &ItemHash,
    progress: &mut StartProgress,
    poll_interval: Duration,
    recovery_timeout: Duration,
) -> Result<AllocationResponse> {
    let started_at = Instant::now();
    let start = client.start_instance(vm_id);
    tokio::pin!(start);

    let mut interval = tokio::time::interval(poll_interval);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // The first interval tick is immediate; the start deserves a moment first.
    interval.tick().await;

    let result = loop {
        tokio::select! {
            result = &mut start => break result,
            _ = interval.tick() => {
                let stage = fetch_stage(http, crn_url, vm_id, false).await;
                progress.update(&stage, started_at.elapsed());
            }
        }
    };

    match result {
        Ok(response) => Ok(response),
        Err(CrnError::Api { status: 504, .. }) => {
            progress.update(&StartStage::GatewayTimeout, started_at.elapsed());
            recover_after_gateway_timeout(
                http,
                crn_url,
                vm_id,
                progress,
                started_at,
                recovery_timeout,
                poll_interval,
            )
            .await?;
            Ok(AllocationResponse {
                success: true,
                successful: true,
                failing: Vec::new(),
                errors: HashMap::new(),
            })
        }
        Err(error) => Err(error.into()),
    }
}

async fn recover_after_gateway_timeout(
    http: &reqwest::Client,
    crn_url: &Url,
    vm_id: &ItemHash,
    progress: &mut StartProgress,
    started_at: Instant,
    timeout: Duration,
    poll_interval: Duration,
) -> Result<()> {
    let fetch_http = http.clone();
    let fetch_url = crn_url.clone();
    let fetch_vm = vm_id.clone();
    poll_until_started(
        move || {
            let http = fetch_http.clone();
            let url = fetch_url.clone();
            let vm = fetch_vm.clone();
            async move { fetch_stage(&http, &url, &vm, true).await }
        },
        tokio::time::sleep,
        timeout,
        poll_interval,
        move |stage| progress.update(stage, started_at.elapsed()),
    )
    .await
}

/// Poll `fetch` until it reports [`StartStage::Running`], the stage fails, or
/// `timeout` elapses. The injectable fetch and sleep keep this testable.
pub(crate) async fn poll_until_started<F, Fut, S, SFut, P>(
    mut fetch: F,
    mut sleep: S,
    timeout: Duration,
    poll_interval: Duration,
    mut on_stage: P,
) -> Result<()>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = StartStage>,
    S: FnMut(Duration) -> SFut,
    SFut: std::future::Future<Output = ()>,
    P: FnMut(&StartStage),
{
    let started_at = Instant::now();
    loop {
        let stage = fetch().await;
        on_stage(&stage);
        match &stage {
            StartStage::Running => return Ok(()),
            StartStage::Failed { code, message } => {
                let mut reason = String::from("CRN failed to start the instance");
                if let Some(code) = code {
                    reason.push_str(&format!(" ({code})"));
                }
                if let Some(message) = message {
                    reason.push_str(&format!(": {message}"));
                }
                bail!("{reason}");
            }
            _ => {}
        }
        if started_at.elapsed() >= timeout {
            bail!(
                "CRN did not report the instance as running within {}; \
                 it may still be downloading. Check the CRN logs or \
                 `aleph instance show` for its current state.",
                format_elapsed(timeout)
            );
        }
        sleep(poll_interval).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::cell::RefCell;

    fn active_vm(value: serde_json::Value) -> ActiveVm {
        serde_json::from_value(value).expect("valid active VM fixture")
    }

    #[test]
    fn absent_vm_is_downloading_while_the_request_is_in_flight() {
        assert_eq!(stage_from_entry(None, false), StartStage::Downloading);
    }

    #[test]
    fn absent_vm_is_a_gateway_timeout_after_the_504() {
        assert_eq!(stage_from_entry(None, true), StartStage::GatewayTimeout);
    }

    #[test]
    fn allocation_phases_take_precedence() {
        let vm = active_vm(json!({
            "state": "defined",
            "allocation": { "state": "resolving" }
        }));
        assert_eq!(stage_from_entry(Some(&vm), false), StartStage::Resolving);

        let vm = active_vm(json!({
            "state": "defined",
            "allocation": { "state": "downloading" }
        }));
        assert_eq!(stage_from_entry(Some(&vm), false), StartStage::Downloading);
    }

    #[test]
    fn allocation_failure_carries_the_public_error() {
        let vm = active_vm(json!({
            "allocation": {
                "state": "failed",
                "error": {
                    "code": "download_failed",
                    "message": "A resource this VM needs could not be downloaded"
                }
            }
        }));
        assert_eq!(
            stage_from_entry(Some(&vm), false),
            StartStage::Failed {
                code: Some("download_failed".to_string()),
                message: Some("A resource this VM needs could not be downloaded".to_string()),
            }
        );
    }

    #[test]
    fn supervisor_states_map_to_stages() {
        for state in ["defined", "booting", "stopping", "stopped"] {
            let vm = active_vm(json!({ "state": state }));
            assert_eq!(
                stage_from_entry(Some(&vm), false),
                StartStage::Starting,
                "{state} should be reported as starting"
            );
        }

        let vm = active_vm(json!({ "state": "running" }));
        assert_eq!(stage_from_entry(Some(&vm), false), StartStage::Running);
    }

    #[test]
    fn supervisor_failure_is_transient_in_flight_and_terminal_when_recovering() {
        let vm = active_vm(json!({ "state": "failed" }));
        assert_eq!(stage_from_entry(Some(&vm), false), StartStage::Starting);
        assert_eq!(
            stage_from_entry(Some(&vm), true),
            StartStage::Failed {
                code: None,
                message: None
            }
        );
    }

    #[test]
    fn older_crns_infer_running_from_networking() {
        let vm = active_vm(json!({
            "networking": { "host_ipv4": "203.0.113.7" }
        }));
        assert_eq!(stage_from_entry(Some(&vm), false), StartStage::Running);
    }

    #[test]
    fn elapsed_durations_are_compact() {
        assert_eq!(format_elapsed(Duration::from_secs(45)), "45s");
        assert_eq!(format_elapsed(Duration::from_secs(133)), "2m 13s");
        assert_eq!(format_elapsed(Duration::from_secs(3900)), "1h 05m");
    }

    #[tokio::test]
    async fn poll_returns_when_the_vm_runs() {
        let stages = RefCell::new(vec![
            StartStage::GatewayTimeout,
            StartStage::Downloading,
            StartStage::Starting,
            StartStage::Running,
        ]);
        let seen = RefCell::new(Vec::new());

        poll_until_started(
            || {
                let stage = stages.borrow_mut().remove(0);
                async move { stage }
            },
            |_| async {},
            Duration::from_secs(1),
            Duration::from_millis(1),
            |stage| seen.borrow_mut().push(stage.clone()),
        )
        .await
        .expect("poll should succeed");

        assert_eq!(seen.borrow().last(), Some(&StartStage::Running));
    }

    #[tokio::test]
    async fn poll_stops_on_a_terminal_failure() {
        let error = poll_until_started(
            || async {
                StartStage::Failed {
                    code: Some("download_failed".to_string()),
                    message: Some("could not download".to_string()),
                }
            },
            |_| async {},
            Duration::from_secs(60),
            Duration::from_millis(1),
            |_| {},
        )
        .await
        .expect_err("a failed start must not poll forever");

        assert!(error.to_string().contains("download_failed"));
        assert!(error.to_string().contains("could not download"));
    }

    #[tokio::test]
    async fn poll_gives_up_at_the_deadline() {
        let error = poll_until_started(
            || async { StartStage::Downloading },
            |_| async {},
            Duration::from_millis(5),
            Duration::from_millis(1),
            |_| {},
        )
        .await
        .expect_err("a start that never finishes must time out");

        assert!(
            error
                .to_string()
                .contains("did not report the instance as running")
        );
    }

    const TEST_KEY_HEX: &str = "ac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efbba0f2d1db744ce06";
    const TEST_VM_HASH: &str = "a41fb91c3e68370759b72338dd1947f18e2ed883837aec5dc731d5f427f90564";

    fn test_client(crn_url: &Url) -> CrnClient {
        use aleph_types::account::EvmAccount;
        use aleph_types::chain::Chain;

        let key = hex::decode(TEST_KEY_HEX).expect("valid test key");
        let account = EvmAccount::new(Chain::Ethereum, &key).expect("valid account");
        CrnClient::new(&account, crn_url.clone()).expect("valid CRN client")
    }

    #[tokio::test]
    async fn gateway_timeout_keeps_polling_until_the_vm_runs() {
        use wiremock::matchers::{method, path_regex};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path_regex(r"^/control/machine/.*/start$"))
            .respond_with(ResponseTemplate::new(504))
            .mount(&server)
            .await;
        let mut executions = serde_json::Map::new();
        executions.insert(
            TEST_VM_HASH.to_string(),
            json!({ "state": "running", "running": true }),
        );
        Mock::given(method("GET"))
            .and(path_regex(r"^/v2/about/executions/list$"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(serde_json::Value::Object(executions)),
            )
            .mount(&server)
            .await;

        let crn_url = Url::parse(&server.uri()).unwrap();
        let client = test_client(&crn_url);
        let vm_id: ItemHash = TEST_VM_HASH.parse().unwrap();
        let http = reqwest::Client::new();
        let mut progress = StartProgress::new(false);

        let response = start_with_progress(
            &client,
            &http,
            &crn_url,
            &vm_id,
            &mut progress,
            Duration::from_millis(10),
            Duration::from_secs(5),
        )
        .await
        .expect("a 504 followed by a running VM is a success");

        assert!(response.success);
        assert!(response.successful);
    }

    #[tokio::test]
    async fn gateway_timeout_falls_back_to_the_v1_execution_list() {
        use wiremock::matchers::{method, path, path_regex};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path_regex(r"^/control/machine/.*/start$"))
            .respond_with(ResponseTemplate::new(504))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/v2/about/executions/list"))
            .respond_with(ResponseTemplate::new(404))
            .mount(&server)
            .await;
        let mut executions = serde_json::Map::new();
        executions.insert(TEST_VM_HASH.to_string(), json!({ "networking": {} }));
        Mock::given(method("GET"))
            .and(path("/about/executions/list"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(serde_json::Value::Object(executions)),
            )
            .mount(&server)
            .await;

        let crn_url = Url::parse(&server.uri()).unwrap();
        let client = test_client(&crn_url);
        let vm_id: ItemHash = TEST_VM_HASH.parse().unwrap();
        let http = reqwest::Client::new();
        let mut progress = StartProgress::new(false);

        start_with_progress(
            &client,
            &http,
            &crn_url,
            &vm_id,
            &mut progress,
            Duration::from_millis(10),
            Duration::from_secs(5),
        )
        .await
        .expect("the v1 list should be enough to detect a running VM");
    }

    #[tokio::test]
    async fn gateway_timeout_gives_up_when_the_vm_never_runs() {
        use wiremock::matchers::{method, path_regex};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path_regex(r"^/control/machine/.*/start$"))
            .respond_with(ResponseTemplate::new(504))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path_regex(r"^/v2/about/executions/list$"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({})))
            .mount(&server)
            .await;

        let crn_url = Url::parse(&server.uri()).unwrap();
        let client = test_client(&crn_url);
        let vm_id: ItemHash = TEST_VM_HASH.parse().unwrap();
        let http = reqwest::Client::new();
        let mut progress = StartProgress::new(false);

        let error = start_with_progress(
            &client,
            &http,
            &crn_url,
            &vm_id,
            &mut progress,
            Duration::from_millis(10),
            Duration::from_millis(40),
        )
        .await
        .expect_err("a 504 without a running VM must time out");

        assert!(
            error
                .to_string()
                .contains("did not report the instance as running")
        );
    }
}
