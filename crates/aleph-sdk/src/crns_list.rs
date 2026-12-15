//! Client and types for the CRN list aggregator
//! (`https://crns-list.aleph.sh/crns.json`).
//!
//! This is not an aleph aggregate — it is an HTTP endpoint scraping every
//! active CRN's status and bundling scoring results.

use serde::{Deserialize, Deserializer};
use std::collections::HashMap;

/// Deserialize a bool field that may be `null` or carry an unexpected type in
/// JSON (treat anything that is not `true` as `false`).
fn deserialize_bool_or_null<'de, D: Deserializer<'de>>(d: D) -> Result<bool, D::Error> {
    let value = Option::<serde_json::Value>::deserialize(d)?;
    Ok(matches!(value, Some(serde_json::Value::Bool(true))))
}

/// Deserialize an optional string field, treating `null` and unexpected types
/// as absent. The aggregator scrapes arbitrary CRNs, and some emit objects or
/// other shapes for fields that are normally strings.
fn deserialize_string_or_null<'de, D: Deserializer<'de>>(d: D) -> Result<Option<String>, D::Error> {
    let value = Option::<serde_json::Value>::deserialize(d)?;
    Ok(value.and_then(|v| v.as_str().map(str::to_string)))
}

/// Deserialize an optional numeric field, treating non-numbers as absent.
fn deserialize_f64_or_null<'de, D: Deserializer<'de>>(d: D) -> Result<Option<f64>, D::Error> {
    let value = Option::<serde_json::Value>::deserialize(d)?;
    Ok(match value {
        Some(serde_json::Value::Number(number)) => number.as_f64(),
        _ => None,
    })
}

/// Deserialize an optional value, turning any shape mismatch into `None`.
fn deserialize_option_lenient<'de, D, T>(d: D) -> Result<Option<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    Ok(Option::<T>::deserialize(d).ok().flatten())
}

/// Deserialize `ipv6_check` as a string-to-bool map. A malformed payload (for
/// example a CRN returning its own task status under this key) becomes `None`,
/// so it cannot satisfy the IPv6 requirement.
fn deserialize_ipv6_check<'de, D: Deserializer<'de>>(
    d: D,
) -> Result<Option<HashMap<String, bool>>, D::Error> {
    let value = Option::<serde_json::Value>::deserialize(d)?;
    let Some(serde_json::Value::Object(map)) = value else {
        return Ok(None);
    };
    let mut checks = HashMap::with_capacity(map.len());
    for (key, value) in map {
        match value {
            serde_json::Value::Bool(flag) => {
                checks.insert(key, flag);
            }
            _ => return Ok(None),
        }
    }
    Ok(Some(checks))
}

/// Deserialize the GPU list, skipping entries that do not match the expected
/// shape and treating a non-array value as absent.
fn deserialize_gpus_lenient<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Vec<Gpu>>, D::Error> {
    let value = Option::<serde_json::Value>::deserialize(d)?;
    let Some(serde_json::Value::Array(items)) = value else {
        return Ok(None);
    };
    let gpus = items
        .into_iter()
        .filter_map(|item| serde_json::from_value::<Gpu>(item).ok())
        .collect();
    Ok(Some(gpus))
}

/// Top-level response from `crns.json`.
#[derive(Debug, Clone, Deserialize)]
pub struct CrnListResponse {
    pub crns: Vec<CrnListEntry>,
}

/// A single CRN entry. Optional fields match the aggregator's permissive schema;
/// unknown fields go into `extra` for forward-compatibility.
#[derive(Debug, Clone, Deserialize)]
pub struct CrnListEntry {
    pub hash: String,
    pub name: String,
    pub address: String,
    #[serde(default, deserialize_with = "deserialize_f64_or_null")]
    pub score: Option<f64>,
    #[serde(default, deserialize_with = "deserialize_string_or_null")]
    pub version: Option<String>,
    #[serde(default, deserialize_with = "deserialize_string_or_null")]
    pub payment_receiver_address: Option<String>,
    #[serde(default, deserialize_with = "deserialize_bool_or_null")]
    pub gpu_support: bool,
    #[serde(default, deserialize_with = "deserialize_bool_or_null")]
    pub confidential_support: bool,
    #[serde(default, deserialize_with = "deserialize_bool_or_null")]
    pub qemu_support: bool,
    #[serde(default, deserialize_with = "deserialize_ipv6_check")]
    pub ipv6_check: Option<HashMap<String, bool>>,
    #[serde(default, deserialize_with = "deserialize_option_lenient")]
    pub system_usage: Option<SystemUsage>,
    #[serde(default, deserialize_with = "deserialize_gpus_lenient")]
    pub compatible_available_gpus: Option<Vec<Gpu>>,
    #[serde(default, deserialize_with = "deserialize_string_or_null")]
    pub terms_and_conditions: Option<String>,
    #[serde(flatten)]
    pub extra: HashMap<String, serde_json::Value>,
}

/// Per-CRN resource usage. Each metric is optional: a partial or malformed
/// `system_usage` payload must not fail parsing of the whole CRN list.
#[derive(Debug, Clone, Deserialize)]
pub struct SystemUsage {
    #[serde(default, deserialize_with = "deserialize_option_lenient")]
    pub cpu: Option<CpuInfo>,
    #[serde(default, deserialize_with = "deserialize_option_lenient")]
    pub mem: Option<MemoryInfo>,
    #[serde(default, deserialize_with = "deserialize_option_lenient")]
    pub disk: Option<DiskInfo>,
}

/// The aggregator's `cpu` payload also includes `load_average`, `core_frequencies`,
/// etc. — we deliberately model only the fields consumers of this SDK read today.
/// Unknown fields are silently ignored by serde (no data loss; they stay in the JSON
/// and can be materialized later by adding them here).
#[derive(Debug, Clone, Deserialize)]
pub struct CpuInfo {
    pub count: u32,
}

/// The aggregator reports `total_kB` and `available_kB`. Only `available_kB` is
/// read by downstream consumers; the total is ignored to keep the type minimal.
#[derive(Debug, Clone, Deserialize)]
pub struct MemoryInfo {
    #[serde(rename = "available_kB")]
    pub available_kb: u64,
}

/// See `MemoryInfo` — same minimalism convention applies to disk metrics.
#[derive(Debug, Clone, Deserialize)]
pub struct DiskInfo {
    #[serde(rename = "available_kB")]
    pub available_kb: u64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Gpu {
    pub vendor: String,
    pub model: String,
    pub device_name: String,
    pub device_class: String,
    pub pci_host: String,
    pub device_id: String,
    #[serde(default, deserialize_with = "deserialize_bool_or_null")]
    pub compatible: bool,
}

/// Filter options for the CRN list. All fields default to "no constraint".
#[derive(Debug, Clone, Default)]
pub struct CrnFilter {
    /// If true, require every value in `ipv6_check` to be `true`.
    pub ipv6: bool,
    /// Require the CRN to report at least this many vCPUs.
    pub min_vcpus: Option<u32>,
    /// Require at least this much available memory (MiB).
    pub min_memory_mib: Option<u64>,
    /// Require at least this much available disk (MiB).
    pub min_disk_mib: Option<u64>,
    /// Require `confidential_support == true`.
    pub confidential: bool,
    /// GPU constraint as a list of requirement groups (one per requested GPU).
    ///
    /// * `None` = no requirement.
    /// * `Some([])` = any compatible available GPU.
    /// * `Some([group, ...])` = the node must satisfy *every* group (AND); a
    ///   group is satisfied when the node has a compatible available GPU whose
    ///   PCI id matches *any* id in the group (OR, case-insensitive). An empty
    ///   group matches any compatible available GPU.
    ///
    /// The OR within a group lets a single requested model accept all of its PCI
    /// device variants (e.g. an RTX 4090 and an RTX 4090 D).
    pub gpu: Option<Vec<Vec<String>>>,
}

impl CrnListResponse {
    /// Return references to entries matching the filter.
    pub fn filter(&self, f: &CrnFilter) -> Vec<&CrnListEntry> {
        self.crns.iter().filter(|e| matches_filter(e, f)).collect()
    }
}

fn matches_filter(entry: &CrnListEntry, f: &CrnFilter) -> bool {
    if f.ipv6 {
        let ok = entry
            .ipv6_check
            .as_ref()
            .is_some_and(|m| m.values().all(|v| *v));
        if !ok {
            return false;
        }
    }
    if f.confidential && !entry.confidential_support {
        return false;
    }
    if let Some(groups) = &f.gpu {
        let available = entry.compatible_available_gpus.as_deref().unwrap_or(&[]);
        if !entry.gpu_support || available.is_empty() {
            return false;
        }
        // Each group is the set of acceptable PCI ids for one requested GPU
        // (OR within a group); the node must satisfy every group (AND across
        // groups). An empty group matches any compatible available GPU.
        let all_satisfied = groups.iter().all(|group| {
            group.is_empty()
                || group.iter().any(|want| {
                    available
                        .iter()
                        .any(|g| g.device_id.eq_ignore_ascii_case(want))
                })
        });
        if !all_satisfied {
            return false;
        }
    }
    let needs_usage =
        f.min_vcpus.is_some() || f.min_memory_mib.is_some() || f.min_disk_mib.is_some();
    if needs_usage {
        let Some(u) = entry.system_usage.as_ref() else {
            return false;
        };
        if let Some(v) = f.min_vcpus
            && u.cpu.as_ref().is_none_or(|cpu| cpu.count < v)
        {
            return false;
        }
        if let Some(m) = f.min_memory_mib
            && u.mem.as_ref().is_none_or(|mem| mem.available_kb / 1024 < m)
        {
            return false;
        }
        if let Some(d) = f.min_disk_mib
            && u.disk
                .as_ref()
                .is_none_or(|disk| disk.available_kb / 1024 < d)
        {
            return false;
        }
    }
    true
}

/// Default URL for the CRN list aggregator. Override with the
/// `ALEPH_CRN_LIST_URL` env var or by passing a custom `url` to `fetch_crns_list`.
pub const DEFAULT_CRN_LIST_URL: &str = "https://crns-list.aleph.sh/crns.json";

#[derive(Debug, thiserror::Error)]
pub enum CrnListError {
    #[error("HTTP request failed: {0}")]
    Http(#[from] reqwest::Error),
    #[error("Failed to parse CRN list response: {0}")]
    Parse(#[from] serde_json::Error),
}

/// Build the aggregator URL with the server-side filters applied.
fn crn_list_url(url: &url::Url, only_active: bool, crn: Option<&str>) -> url::Url {
    let mut url = url.clone();
    {
        let mut query = url.query_pairs_mut();
        query.append_pair(
            "filter_inactive",
            if only_active { "true" } else { "false" },
        );
        if let Some(crn) = crn {
            query.append_pair("crn", crn);
        }
    }
    url
}

/// Fetch and parse the CRN list from `url`.
///
/// If `only_active` is true, inactive CRNs are filtered out by the server
/// (adds `?filter_inactive=true`). If `crn` is set, the server returns only
/// that node (`?crn=<hash>`), keeping the rest of the feed out of the parse.
pub async fn fetch_crns_list(
    http: &reqwest::Client,
    url: &url::Url,
    only_active: bool,
    crn: Option<&str>,
) -> Result<CrnListResponse, CrnListError> {
    let url = crn_list_url(url, only_active, crn);
    let bytes = http
        .get(url)
        .send()
        .await?
        .error_for_status()?
        .bytes()
        .await?;
    let parsed = serde_json::from_slice(&bytes)?;
    Ok(parsed)
}

#[cfg(test)]
mod tests {
    use super::*;

    const FIXTURE: &str = include_str!("../tests/fixtures/crns_list.json");

    #[test]
    fn parses_fixture() {
        let parsed: CrnListResponse = serde_json::from_str(FIXTURE).unwrap();
        assert_eq!(parsed.crns.len(), 5);

        let alpha = &parsed.crns[0];
        assert_eq!(alpha.name, "alpha");
        assert_eq!(alpha.score, Some(0.95));
        assert!(alpha.qemu_support);
        assert!(!alpha.gpu_support);
        let usage = alpha.system_usage.as_ref().unwrap();
        assert_eq!(usage.cpu.as_ref().unwrap().count, 16);
        assert_eq!(usage.mem.as_ref().unwrap().available_kb, 33_554_432);
        assert_eq!(usage.disk.as_ref().unwrap().available_kb, 524_288_000);

        let delta = &parsed.crns[3];
        assert!(delta.gpu_support);
        let gpus = delta.compatible_available_gpus.as_ref().unwrap();
        assert_eq!(gpus.len(), 1);
        assert_eq!(gpus[0].model, "H100");

        let epsilon = &parsed.crns[4];
        assert!(epsilon.system_usage.is_none());
    }

    /// Shapes observed in the live aggregator feed: a partial or unrelated
    /// `system_usage` object, non-bool `ipv6_check` values, and wrong-typed
    /// optional fields (the feed carries test/spoofed CRN entries).
    fn malformed_feed() -> CrnListResponse {
        let json = serde_json::json!({
            "crns": [
                {
                    "hash": "1111000000000000000000000000000000000000000000000000000000000001",
                    "name": "missing-cpu",
                    "address": "https://a.example",
                    "gpu_support": {},
                    "version": {},
                    "payment_receiver_address": {},
                    "ipv6_check": { "host": "ok", "vm": "yes" },
                    "system_usage": { "mem": { "available_kB": 1024 } },
                    "compatible_available_gpus": {},
                    "terms_and_conditions": {}
                },
                {
                    "hash": "2222000000000000000000000000000000000000000000000000000000000002",
                    "name": "wrong-keys",
                    "address": "https://b.example",
                    "system_usage": {
                        "cpu": { "count": 8 },
                        "disk": { "total_kbytes": 100000000, "used_kbytes": 1000000 },
                        "memory": { "total_kbytes": 32000000, "used_kbytes": 1000000 }
                    }
                },
                {
                    "hash": "3333000000000000000000000000000000000000000000000000000000000003",
                    "name": "config-in-usage",
                    "address": "https://c.example",
                    "system_usage": { "version": "9.9.9", "payment": {} },
                    "ipv6_check": { "host": true, "vm": false }
                }
            ]
        });
        serde_json::from_value(json).expect("malformed optional fields must not fail parsing")
    }

    #[test]
    fn parses_entries_with_malformed_optional_fields() {
        let parsed = malformed_feed();
        assert_eq!(parsed.crns.len(), 3);

        let missing_cpu = &parsed.crns[0];
        assert!(!missing_cpu.gpu_support);
        assert_eq!(missing_cpu.version, None);
        assert_eq!(missing_cpu.payment_receiver_address, None);
        assert_eq!(missing_cpu.terms_and_conditions, None);
        assert_eq!(missing_cpu.ipv6_check, None);
        assert!(missing_cpu.compatible_available_gpus.is_none());
        let usage = missing_cpu.system_usage.as_ref().unwrap();
        assert!(usage.cpu.is_none());
        assert_eq!(usage.mem.as_ref().unwrap().available_kb, 1024);
        assert!(usage.disk.is_none());

        let wrong_keys = &parsed.crns[1];
        let usage = wrong_keys.system_usage.as_ref().unwrap();
        assert_eq!(usage.cpu.as_ref().unwrap().count, 8);
        assert!(usage.mem.is_none(), "`memory` is not the `mem` field");
        assert!(
            usage.disk.is_none(),
            "`total_kbytes`/`used_kbytes` is not `available_kB`"
        );

        let config = &parsed.crns[2];
        let usage = config.system_usage.as_ref().unwrap();
        assert!(usage.cpu.is_none());
        assert!(usage.mem.is_none());
        assert!(usage.disk.is_none());
        assert_eq!(config.ipv6_check.as_ref().unwrap().get("host"), Some(&true));
        assert_eq!(config.ipv6_check.as_ref().unwrap().get("vm"), Some(&false));
    }

    #[test]
    fn resource_filters_drop_entries_missing_the_needed_metric() {
        let response = malformed_feed();

        let vcpus = response.filter(&CrnFilter {
            min_vcpus: Some(4),
            ..Default::default()
        });
        assert_eq!(
            vcpus.iter().map(|e| e.name.as_str()).collect::<Vec<_>>(),
            ["wrong-keys"]
        );

        let memory = response.filter(&CrnFilter {
            min_memory_mib: Some(1),
            ..Default::default()
        });
        assert_eq!(
            memory.iter().map(|e| e.name.as_str()).collect::<Vec<_>>(),
            ["missing-cpu"]
        );

        let disk = response.filter(&CrnFilter {
            min_disk_mib: Some(1),
            ..Default::default()
        });
        assert!(disk.is_empty());
    }

    #[test]
    fn filter_ipv6_drops_beta() {
        let r: CrnListResponse = serde_json::from_str(FIXTURE).unwrap();
        let f = CrnFilter {
            ipv6: true,
            ..Default::default()
        };
        let names: Vec<&str> = r.filter(&f).iter().map(|c| c.name.as_str()).collect();
        assert_eq!(
            names,
            ["alpha", "gamma-low-ram", "delta-gpu", "epsilon-nousage"]
        );
    }

    #[test]
    fn filter_min_memory_drops_gamma() {
        let r: CrnListResponse = serde_json::from_str(FIXTURE).unwrap();
        let f = CrnFilter {
            min_memory_mib: Some(4096),
            ..Default::default()
        };
        let names: Vec<&str> = r.filter(&f).iter().map(|c| c.name.as_str()).collect();
        // epsilon has no system_usage so it's also dropped by resource filter
        assert_eq!(names, ["alpha", "beta-noipv6", "delta-gpu"]);
    }

    #[test]
    fn filter_gpu_any_keeps_only_delta() {
        let r: CrnListResponse = serde_json::from_str(FIXTURE).unwrap();
        let f = CrnFilter {
            gpu: Some(vec![]),
            ..Default::default()
        };
        let names: Vec<&str> = r.filter(&f).iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, ["delta-gpu"]);
    }

    #[test]
    fn filter_gpu_by_device_id_matches_model() {
        let r: CrnListResponse = serde_json::from_str(FIXTURE).unwrap();
        // delta-gpu advertises an H100 (10de:2331).
        let f = CrnFilter {
            gpu: Some(vec![vec!["10de:2331".into()]]),
            ..Default::default()
        };
        let names: Vec<&str> = r.filter(&f).iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, ["delta-gpu"]);

        // A different model (rtx3090, 10de:2204) must not match an H100-only node.
        let f = CrnFilter {
            gpu: Some(vec![vec!["10DE:2204".into()]]),
            ..Default::default()
        };
        let names: Vec<&str> = r.filter(&f).iter().map(|c| c.name.as_str()).collect();
        assert!(names.is_empty(), "rtx3090 must not match an H100-only node");
    }

    #[test]
    fn filter_gpu_group_matches_any_variant_in_group() {
        let r: CrnListResponse = serde_json::from_str(FIXTURE).unwrap();
        // A single requested model whose accepted variants include the node's
        // actual device id (10de:2331) alongside another variant: OR matches.
        let f = CrnFilter {
            gpu: Some(vec![vec!["10de:2330".into(), "10de:2331".into()]]),
            ..Default::default()
        };
        let names: Vec<&str> = r.filter(&f).iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, ["delta-gpu"]);

        // Two groups (two requested GPUs): the H100-only node satisfies the H100
        // group but not the rtx3090 group, so it is dropped (AND across groups).
        let f = CrnFilter {
            gpu: Some(vec![vec!["10de:2331".into()], vec!["10de:2204".into()]]),
            ..Default::default()
        };
        let names: Vec<&str> = r.filter(&f).iter().map(|c| c.name.as_str()).collect();
        assert!(names.is_empty(), "node lacks the second requested model");
    }

    #[test]
    fn filter_confidential_keeps_only_gamma() {
        let r: CrnListResponse = serde_json::from_str(FIXTURE).unwrap();
        let f = CrnFilter {
            confidential: true,
            ..Default::default()
        };
        let names: Vec<&str> = r.filter(&f).iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, ["gamma-low-ram"]);
    }

    #[test]
    fn filter_combined_ipv6_and_vcpus() {
        let r: CrnListResponse = serde_json::from_str(FIXTURE).unwrap();
        let f = CrnFilter {
            ipv6: true,
            min_vcpus: Some(8),
            ..Default::default()
        };
        let names: Vec<&str> = r.filter(&f).iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, ["alpha", "delta-gpu"]);
    }

    #[test]
    fn crn_list_url_adds_filters() {
        let base: url::Url = "https://crns-list.aleph.sh/crns.json".parse().unwrap();
        let all = crn_list_url(&base, true, None);
        assert_eq!(all.query(), Some("filter_inactive=true"));

        let one = crn_list_url(&base, true, Some("abc"));
        assert_eq!(one.query(), Some("filter_inactive=true&crn=abc"));

        let inactive = crn_list_url(&base, false, None);
        assert_eq!(inactive.query(), Some("filter_inactive=false"));
    }

    #[tokio::test]
    async fn fetch_crns_list_passes_crn_filter() {
        use wiremock::matchers::{method, path, query_param};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/crns.json"))
            .and(query_param("filter_inactive", "true"))
            .and(query_param("crn", "abc"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(serde_json::json!({ "crns": [] })),
            )
            .expect(1)
            .mount(&server)
            .await;

        let url = url::Url::parse(&format!("{}/crns.json", server.uri())).unwrap();
        let list = fetch_crns_list(&reqwest::Client::new(), &url, true, Some("abc"))
            .await
            .unwrap();
        assert!(list.crns.is_empty());
        server.verify().await;
    }

    #[tokio::test]
    #[ignore = "hits the live CRN list aggregator"]
    async fn fetch_live_crns_list() {
        let http = reqwest::Client::new();
        let url = DEFAULT_CRN_LIST_URL.parse().unwrap();
        let list = fetch_crns_list(&http, &url, true, None).await.unwrap();
        assert!(!list.crns.is_empty(), "aggregator returned no CRNs");
    }
}
