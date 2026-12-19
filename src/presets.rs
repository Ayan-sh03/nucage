//! Built-in zero-config read-only REST API presets for common public developer and research APIs.

use crate::openapi::RestConfig;
use anyhow::{bail, Result};
use serde::Serialize;
use std::collections::{BTreeMap, HashSet};

#[derive(Debug, Clone, Serialize)]
pub struct PresetInfo {
    pub name: &'static str,
    pub description: &'static str,
    pub base_url: &'static str,
    pub env_hint: Option<&'static str>,
    pub endpoints: Vec<&'static str>,
}

/// Return metadata for all built-in zero-config read-only REST API presets.
pub fn list_presets() -> Vec<PresetInfo> {
    vec![
        PresetInfo {
            name: "github",
            description: "GitHub REST API (repositories, issues, releases, search)",
            base_url: "https://api.github.com",
            env_hint: Some("GITHUB_TOKEN"),
            endpoints: vec!["get_repo", "list_issues", "list_releases", "search_repos"],
        },
        PresetInfo {
            name: "hn",
            description: "Hacker News Algolia Search API (stories, comments, items)",
            base_url: "https://hn.algolia.com/api/v1",
            env_hint: None,
            endpoints: vec!["search", "search_by_date", "get_item"],
        },
        PresetInfo {
            name: "openalex",
            description: "OpenAlex scholarly works, authors, and institutions API",
            base_url: "https://api.openalex.org",
            env_hint: None,
            endpoints: vec![
                "search_works",
                "get_work",
                "search_authors",
                "search_institutions",
            ],
        },
        PresetInfo {
            name: "wikipedia",
            description: "Wikipedia REST v1 API (page summaries and related articles)",
            base_url: "https://en.wikipedia.org/api/rest_v1",
            env_hint: None,
            endpoints: vec!["summary", "related"],
        },
        PresetInfo {
            name: "crates",
            description: "crates.io Rust package registry API (search, crates, versions)",
            base_url: "https://crates.io/api/v1",
            env_hint: None,
            endpoints: vec!["search", "get_crate", "get_versions"],
        },
        PresetInfo {
            name: "pypi",
            description: "Python Package Index (PyPI) JSON API",
            base_url: "https://pypi.org/pypi",
            env_hint: None,
            endpoints: vec!["get_package"],
        },
        PresetInfo {
            name: "npm",
            description: "npm registry API (packages and search)",
            base_url: "https://registry.npmjs.org",
            env_hint: None,
            endpoints: vec!["get_package", "search"],
        },
    ]
}

/// Parse repeatable or comma-separated `--preset` CLI values into deduplicated,
/// trimmed, lowercase preset names in original order.
pub fn parse_preset_names(raw: &[String]) -> Vec<String> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for item in raw.iter().flat_map(|s| s.split(',')) {
        let norm = item.trim().to_ascii_lowercase();
        if !norm.is_empty() && seen.insert(norm.clone()) {
            out.push(norm);
        }
    }
    out
}

fn rest_config(
    base_url: &str,
    headers: BTreeMap<String, String>,
    endpoints: &[(&str, &str)],
    cache_ttl_secs: Option<u64>,
) -> RestConfig {
    let mut ep_map = BTreeMap::new();
    for (k, v) in endpoints {
        ep_map.insert((*k).to_string(), (*v).to_string());
    }
    RestConfig {
        base_url: base_url.to_string(),
        headers,
        read_only: true,
        allow_methods: Vec::new(),
        allow_private_net: false,
        timeout_ms: None,
        max_concurrency: None,
        max_retries: None,
        cache_ttl_secs,
        endpoints: ep_map,
    }
}

fn default_ua_headers() -> BTreeMap<String, String> {
    let mut headers = BTreeMap::new();
    headers.insert("User-Agent".to_string(), "nucage/0.1".to_string());
    headers
}

/// Build a built-in read-only REST preset by name, returning `(canonical_server_name, RestConfig)`.
pub fn build_preset(name: &str, cache_ttl_secs: Option<u64>) -> Result<(String, RestConfig)> {
    let norm = name.trim().to_ascii_lowercase();
    match norm.as_str() {
        "github" => {
            let mut headers = default_ua_headers();
            headers.insert(
                "Accept".to_string(),
                "application/vnd.github+json".to_string(),
            );
            if std::env::var("GITHUB_TOKEN")
                .ok()
                .map(|v| !v.trim().is_empty())
                .unwrap_or(false)
            {
                headers.insert(
                    "Authorization".to_string(),
                    "Bearer ${GITHUB_TOKEN}".to_string(),
                );
            }
            let cfg = rest_config(
                "https://api.github.com",
                headers,
                &[
                    ("get_repo", "GET /repos/{owner}/{repo}"),
                    (
                        "list_issues",
                        "GET /repos/{owner}/{repo}/issues?state&per_page:int&page:int",
                    ),
                    (
                        "list_releases",
                        "GET /repos/{owner}/{repo}/releases?per_page:int",
                    ),
                    (
                        "search_repos",
                        "GET /search/repositories?q&sort&order&per_page:int",
                    ),
                ],
                cache_ttl_secs,
            );
            Ok(("github".to_string(), cfg))
        }
        "hn" => {
            let cfg = rest_config(
                "https://hn.algolia.com/api/v1",
                BTreeMap::new(),
                &[
                    (
                        "search",
                        "GET /search?query&tags&numericFilters&hitsPerPage:int&page:int",
                    ),
                    (
                        "search_by_date",
                        "GET /search_by_date?query&tags&numericFilters&hitsPerPage:int&page:int",
                    ),
                    ("get_item", "GET /items/{id}"),
                ],
                cache_ttl_secs,
            );
            Ok(("hn".to_string(), cfg))
        }
        "openalex" => {
            let cfg = rest_config(
                "https://api.openalex.org",
                default_ua_headers(),
                &[
                    (
                        "search_works",
                        "GET /works?search&filter&sort&per-page:int&cursor",
                    ),
                    ("get_work", "GET /works/{id}"),
                    ("search_authors", "GET /authors?search&filter&per-page:int"),
                    (
                        "search_institutions",
                        "GET /institutions?search&filter&per-page:int",
                    ),
                ],
                cache_ttl_secs,
            );
            Ok(("openalex".to_string(), cfg))
        }
        "wikipedia" => {
            let cfg = rest_config(
                "https://en.wikipedia.org/api/rest_v1",
                default_ua_headers(),
                &[
                    ("summary", "GET /page/summary/{title}"),
                    ("related", "GET /page/related/{title}"),
                ],
                cache_ttl_secs,
            );
            Ok(("wikipedia".to_string(), cfg))
        }
        "crates" => {
            let cfg = rest_config(
                "https://crates.io/api/v1",
                default_ua_headers(),
                &[
                    ("search", "GET /crates?q&per_page:int&sort"),
                    ("get_crate", "GET /crates/{name}"),
                    ("get_versions", "GET /crates/{name}/versions"),
                ],
                cache_ttl_secs,
            );
            Ok(("crates".to_string(), cfg))
        }
        "pypi" => {
            let cfg = rest_config(
                "https://pypi.org/pypi",
                default_ua_headers(),
                &[("get_package", "GET /{package}/json")],
                cache_ttl_secs,
            );
            Ok(("pypi".to_string(), cfg))
        }
        "npm" => {
            let cfg = rest_config(
                "https://registry.npmjs.org",
                default_ua_headers(),
                &[
                    ("get_package", "GET /{package}"),
                    ("search", "GET /-/v1/search?text&size:int"),
                ],
                cache_ttl_secs,
            );
            Ok(("npm".to_string(), cfg))
        }
        _ => {
            let available: Vec<&str> = list_presets().into_iter().map(|p| p.name).collect();
            bail!(
                "unknown preset `{name}` (available: {})",
                available.join(", ")
            )
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::openapi::{validate_rest_config, CompiledOpenApi};
    use std::time::Duration;

    #[test]
    fn all_presets_compile_and_validate_cleanly() {
        let presets = list_presets();
        assert_eq!(presets.len(), 7);
        for info in &presets {
            let (server_name, cfg) = build_preset(info.name, Some(60))
                .unwrap_or_else(|e| panic!("preset `{}` failed: {e:#}", info.name));
            assert_eq!(server_name, info.name);
            assert!(cfg.read_only, "preset `{}` must be read-only", info.name);
            assert!(!cfg.allow_private_net);
            assert_eq!(cfg.cache_ttl_secs, Some(60));
            assert_eq!(cfg.base_url, info.base_url);
            assert_eq!(cfg.endpoints.len(), info.endpoints.len());

            let report = validate_rest_config(&server_name, &cfg);
            assert!(
                report.valid,
                "preset `{}` validation issues: {:?}",
                info.name, report.issues
            );
            assert_eq!(report.total_tools, info.endpoints.len());

            let compiled = CompiledOpenApi::compile_rest(
                &server_name,
                &cfg,
                Duration::from_secs(10),
                4 * 1024 * 1024,
            )
            .unwrap_or_else(|e| panic!("preset `{}` compile_rest failed: {e:#}", info.name));
            assert_eq!(compiled.tools().len(), info.endpoints.len());
            assert!(
                compiled.tools().iter().all(|t| !t.mutating),
                "preset `{}` exposed a mutating tool",
                info.name
            );
        }
    }

    #[test]
    fn parse_preset_names_splits_trims_and_deduplicates() {
        let raw = vec![
            "GitHub, hn ,  ".to_string(),
            "openalex,github".to_string(),
            "npm".to_string(),
        ];
        assert_eq!(
            parse_preset_names(&raw),
            vec!["github", "hn", "openalex", "npm"]
        );
    }

    #[test]
    fn unknown_preset_returns_helpful_error() {
        let err = build_preset("does-not-exist", None).unwrap_err().to_string();
        assert!(err.contains("unknown preset"), "{err}");
        assert!(err.contains("github"), "{err}");
        assert!(err.contains("openalex"), "{err}");
    }

    #[test]
    fn github_preset_attaches_auth_only_when_token_non_empty() {
        let prev = std::env::var("GITHUB_TOKEN").ok();

        std::env::remove_var("GITHUB_TOKEN");
        let (_, cfg_unauth) = build_preset("github", None).unwrap();
        assert!(!cfg_unauth.headers.contains_key("Authorization"));
        assert_eq!(
            cfg_unauth.headers.get("Accept").map(String::as_str),
            Some("application/vnd.github+json")
        );

        std::env::set_var("GITHUB_TOKEN", "   ");
        let (_, cfg_blank) = build_preset("github", None).unwrap();
        assert!(!cfg_blank.headers.contains_key("Authorization"));

        std::env::set_var("GITHUB_TOKEN", "ghp_test_token_12345");
        let (_, cfg_auth) = build_preset("github", Some(30)).unwrap();
        assert_eq!(
            cfg_auth.headers.get("Authorization").map(String::as_str),
            Some("Bearer ${GITHUB_TOKEN}")
        );

        match prev {
            Some(v) => std::env::set_var("GITHUB_TOKEN", v),
            None => std::env::remove_var("GITHUB_TOKEN"),
        }
    }
}
