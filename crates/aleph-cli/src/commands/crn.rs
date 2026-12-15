use aleph_sdk::crn::CrnClient;
use anyhow::{Context, Result, bail};
use futures_util::StreamExt;
use url::Url;

use crate::cli::{CrnArgs, CrnStartArgs, InstanceReinstallArgs, SigningArgs};
use crate::commands::instance_start_progress::{
    START_PROGRESS_POLL_INTERVAL, START_RECOVERY_TIMEOUT, StartProgress, start_with_progress,
};
use crate::commands::instance_target::{VmKind, resolve_target, resolve_target_for};
use crate::common::{confirm_action, resolve_account};

fn build_client(crn_url: &Url, signing: &SigningArgs) -> Result<CrnClient> {
    let account = resolve_account(&signing.identity)?;
    Ok(CrnClient::new(&account, crn_url.clone())?)
}

pub async fn handle_start(scheduler_url: Url, json: bool, args: CrnStartArgs) -> Result<()> {
    let (vm_id, crn_url) = resolve_target(&scheduler_url, &args.vm_id, args.crn.as_deref()).await?;
    let client = build_client(&crn_url, &args.signing)?;

    // A long rootfs download can outlive the CRN proxy's response timeout.
    // Poll the execution list in parallel so the user sees the stage instead
    // of a silent wait, and keep polling if the proxy gives up with a 504.
    let progress_http = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(10))
        .build()
        .context("building the progress HTTP client")?;
    if !json {
        eprintln!("Starting instance {vm_id} on {crn_url}...");
    }
    let mut progress = StartProgress::new(!json);
    let response = start_with_progress(
        &client,
        &progress_http,
        &crn_url,
        &vm_id,
        &mut progress,
        START_PROGRESS_POLL_INTERVAL,
        START_RECOVERY_TIMEOUT,
    )
    .await;
    progress.finish();
    let response = response?;

    if json {
        println!(
            "{}",
            serde_json::to_string_pretty(&serde_json::json!({
                "success": response.success,
                "successful": response.successful,
                "failing": response.failing,
                "errors": response.errors,
            }))?
        );
    } else if response.successful {
        eprintln!("Instance {vm_id} started on {crn_url}");
    } else {
        eprintln!("Instance {vm_id} failed to start");
        if !response.failing.is_empty() {
            eprintln!("  Failing: {}", response.failing.join(", "));
        }
        for (id, err) in &response.errors {
            eprintln!("  {id}: {err}");
        }
    }

    // After a successful start, optionally poll until the VM is reachable and
    // print its connectivity plus an SSH hint.
    if let Some(secs) = args.wait
        && response.successful
    {
        use crate::commands::instance_wait::{WaitOutcome, report_ready, report_timeout};
        let timeout = std::time::Duration::from_secs(secs);
        match crate::commands::instance_wait::wait_until_ready(&scheduler_url, &vm_id, timeout)
            .await?
        {
            WaitOutcome::Ready(conn) => report_ready(&conn, &vm_id, json),
            WaitOutcome::Timeout => report_timeout(&vm_id, json),
        }
    }

    Ok(())
}

pub async fn handle_operation(
    scheduler_url: Url,
    json: bool,
    args: CrnArgs,
    operation: &str,
) -> Result<()> {
    let (vm_id, crn_url) = resolve_target(&scheduler_url, &args.vm_id, args.crn.as_deref()).await?;
    let client = build_client(&crn_url, &args.signing)?;

    match operation {
        "stop" => client.stop_instance(&vm_id).await?,
        "reboot" => client.reboot_instance(&vm_id).await?,
        "erase" => client.erase_instance(&vm_id).await?,
        _ => unreachable!(),
    }

    if json {
        println!(
            "{}",
            serde_json::to_string_pretty(&serde_json::json!({
                "vm_id": vm_id.to_string(),
                "operation": operation,
                "status": "ok",
            }))?
        );
    } else {
        let past_tense = match operation {
            "stop" => "stopped",
            "reboot" => "rebooted",
            "erase" => "erased",
            _ => unreachable!(),
        };
        eprintln!("Instance {vm_id} {past_tense} on {crn_url}");
    }

    Ok(())
}

pub async fn handle_reinstall(
    scheduler_url: Url,
    json: bool,
    args: InstanceReinstallArgs,
) -> Result<()> {
    let (vm_id, crn_url) = resolve_target(&scheduler_url, &args.vm_id, args.crn.as_deref()).await?;

    let prompt = if args.keep_data {
        format!(
            "Reinstall instance {vm_id}? The rootfs will be erased and reinstalled \
             from its original image; persistent data volumes are preserved."
        )
    } else {
        format!(
            "Reinstall instance {vm_id}? The rootfs AND all persistent data volumes \
             will be erased. This is irreversible."
        )
    };
    if !confirm_action(&prompt, args.yes)? {
        bail!("aborted");
    }

    let client = build_client(&crn_url, &args.signing)?;
    client.reinstall_instance(&vm_id, !args.keep_data).await?;

    if json {
        println!(
            "{}",
            serde_json::to_string_pretty(&serde_json::json!({
                "vm_id": vm_id.to_string(),
                "operation": "reinstall",
                "keep_data": args.keep_data,
                "status": "ok",
            }))?
        );
    } else if args.keep_data {
        eprintln!("Instance {vm_id} reinstalled on {crn_url} (data volumes preserved)");
    } else {
        eprintln!("Instance {vm_id} reinstalled on {crn_url}");
    }

    Ok(())
}

/// Strip ANSI escape sequences and control characters from log output.
/// QEMU serial console output contains terminal mode changes, cursor movement,
/// etc. that corrupt the user's terminal if forwarded raw.
fn sanitize_log(s: &str) -> String {
    let mut result = String::with_capacity(s.len());
    let mut chars = s.chars();
    while let Some(c) = chars.next() {
        match c {
            '\x1b' => {
                if let Some(next) = chars.next()
                    && next == '['
                {
                    for c in chars.by_ref() {
                        if ('\x40'..='\x7e').contains(&c) {
                            break;
                        }
                    }
                }
            }
            '\n' | '\t' => result.push(c),
            c if c.is_control() => {}
            c => result.push(c),
        }
    }
    result
}

/// Stream a VM's logs from its CRN. `kind` selects the scheduler `vm_type`
/// used to expand a hash prefix (instances and V-Programs share the same
/// CRN log endpoint and owner-auth; only the lookup differs).
pub async fn handle_logs(
    scheduler_url: Url,
    json: bool,
    args: CrnArgs,
    kind: VmKind,
) -> Result<()> {
    let (vm_id, crn_url) =
        resolve_target_for(&scheduler_url, &args.vm_id, args.crn.as_deref(), kind).await?;
    let client = build_client(&crn_url, &args.signing)?;
    let mut stream = std::pin::pin!(client.stream_logs(&vm_id).await?);

    while let Some(result) = stream.next().await {
        let entry = result?;
        if json {
            println!(
                "{}",
                serde_json::to_string(&serde_json::json!({
                    "type": format!("{:?}", entry.log_type).to_lowercase(),
                    "message": entry.message,
                }))?
            );
        } else {
            use aleph_sdk::crn::LogType;
            let msg = sanitize_log(&entry.message);
            match entry.log_type {
                LogType::Stdout => println!("{msg}"),
                LogType::Stderr => eprintln!("{msg}"),
                LogType::System => eprintln!("[system] {msg}"),
            }
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitize_strips_csi_sequences() {
        assert_eq!(sanitize_log("\x1b[31mred\x1b[0m"), "red");
        assert_eq!(sanitize_log("\x1b[2J\x1b[Hhello"), "hello");
    }

    #[test]
    fn sanitize_strips_control_chars() {
        assert_eq!(sanitize_log("hello\rworld"), "helloworld");
        assert_eq!(sanitize_log("beep\x07!"), "beep!");
    }

    #[test]
    fn sanitize_preserves_newlines_and_tabs() {
        assert_eq!(sanitize_log("line1\nline2\tok"), "line1\nline2\tok");
    }

    #[test]
    fn sanitize_preserves_utf8() {
        assert_eq!(sanitize_log("café ☕"), "café ☕");
    }

    #[test]
    fn sanitize_handles_bare_esc() {
        assert_eq!(sanitize_log("a\x1bb"), "a");
    }

    #[test]
    fn sanitize_handles_trailing_esc() {
        assert_eq!(sanitize_log("hello\x1b"), "hello");
    }
}
