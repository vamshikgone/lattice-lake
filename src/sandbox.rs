use regex::Regex;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::sync::{OnceLock, RwLock};

static REGEX_CACHE: OnceLock<RwLock<HashMap<String, Regex>>> = OnceLock::new();

fn get_or_compile_regex(pattern: &str) -> Option<Regex> {
    let cache = REGEX_CACHE.get_or_init(|| RwLock::new(HashMap::new()));
    if let Ok(guard) = cache.read() {
        if let Some(re) = guard.get(pattern) {
            return Some(re.clone());
        }
    }
    let compiled = Regex::new(pattern).ok()?;
    if let Ok(mut guard) = cache.write() {
        guard.insert(pattern.to_string(), compiled.clone());
    }
    Some(compiled)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum TargetType {
    Int64,
    Float64,
    Utf8,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum CoercionRule {
    StripCurrencyToInt,
    ExtractLeadingInt,
    ExtractIsoDate,
    RegexExtract {
        pattern: String,
        target_type: TargetType,
    },
}

impl CoercionRule {
    pub fn builtins() -> Vec<CoercionRule> {
        vec![
            CoercionRule::StripCurrencyToInt,
            CoercionRule::ExtractLeadingInt,
            CoercionRule::ExtractIsoDate,
        ]
    }

    pub fn target_type(&self) -> TargetType {
        match self {
            CoercionRule::StripCurrencyToInt | CoercionRule::ExtractLeadingInt => TargetType::Int64,
            CoercionRule::ExtractIsoDate => TargetType::Utf8,
            CoercionRule::RegexExtract { target_type, .. } => *target_type,
        }
    }

    pub fn short_name(&self) -> String {
        match self {
            CoercionRule::StripCurrencyToInt => "StripCurrencyToInt".to_string(),
            CoercionRule::ExtractLeadingInt => "ExtractLeadingInt".to_string(),
            CoercionRule::ExtractIsoDate => "ExtractIsoDate".to_string(),
            CoercionRule::RegexExtract { target_type, .. } => {
                format!("RegexExtract_{:?}", target_type)
            }
        }
    }

    /// Deterministic, idempotent, linear-time coercion function.
    pub fn apply(&self, input: &str) -> Option<String> {
        let trimmed = input.trim();
        match self {
            CoercionRule::StripCurrencyToInt => {
                if !trimmed.is_empty() && trimmed.chars().all(|c| c.is_ascii_digit()) {
                    return trimmed.parse::<i64>().ok().map(|v| v.to_string());
                }
                if !(trimmed.contains("USD") || trimmed.contains("EUR") || trimmed.contains('$')) {
                    return None;
                }
                let digits: String = trimmed.chars().filter(|c| c.is_ascii_digit()).collect();
                digits.parse::<i64>().ok().map(|v| v.to_string())
            }
            CoercionRule::ExtractLeadingInt => {
                let digits: String = trimmed.chars().take_while(|c| c.is_ascii_digit()).collect();
                if digits.is_empty() {
                    return None;
                }
                let rest = &trimmed[digits.len()..];
                // Don't hijack ISO dates like "2026-12-09..."
                if rest.starts_with('-')
                    && rest.chars().nth(1).map_or(false, |c| c.is_ascii_digit())
                {
                    return None;
                }
                digits.parse::<i64>().ok().map(|v| v.to_string())
            }
            CoercionRule::ExtractIsoDate => {
                let prefix = trimmed.get(0..10)?;
                let parts: Vec<&str> = prefix.split('-').collect();
                if parts.len() == 3
                    && parts[0].len() == 4
                    && parts[0].chars().all(|c| c.is_ascii_digit())
                    && parts[1].len() == 2
                    && parts[1].chars().all(|c| c.is_ascii_digit())
                    && parts[2].len() == 2
                    && parts[2].chars().all(|c| c.is_ascii_digit())
                {
                    Some(prefix.to_string())
                } else {
                    None
                }
            }
            CoercionRule::RegexExtract {
                pattern,
                target_type,
            } => {
                let re = get_or_compile_regex(pattern)?;
                let caps = re.captures(trimmed)?;
                let matched = caps.get(1).or_else(|| caps.get(0))?.as_str().trim();
                if matched.is_empty() {
                    return None;
                }
                match target_type {
                    TargetType::Int64 => {
                        let cleaned = matched.replace(',', "");
                        cleaned.parse::<i64>().ok().map(|v| v.to_string())
                    }
                    TargetType::Float64 => {
                        let cleaned = matched.replace(',', "");
                        cleaned
                            .parse::<f64>()
                            .ok()
                            .filter(|v| v.is_finite())
                            .map(|_| cleaned)
                    }
                    TargetType::Utf8 => Some(matched.to_string()),
                }
            }
        }
    }
}

/// Generates candidate linear-time regex rules for drift patterns beyond the 3 built-ins.
pub fn synthesize_regex_candidates() -> Vec<CoercionRule> {
    vec![
        // Prefixed or key-value integers: "USR-1042", "ORD_99", "ID#405", "id=88" (and clean "1042")
        CoercionRule::RegexExtract {
            pattern: r"^(?:[A-Za-z_]+[-_#:=])?(-?\d+)$".to_string(),
            target_type: TargetType::Int64,
        },
        // Bracketed or quoted integers: "[42]", "(100)", "\"55\""
        CoercionRule::RegexExtract {
            pattern: r#"^[\[\(\"\']?(-?\d+)[\]\)\"\']?$"#.to_string(),
            target_type: TargetType::Int64,
        },
        // Tagged or currency decimals: "price=19.99 USD", "$1,234.50", "EUR 42.5"
        CoercionRule::RegexExtract {
            pattern: r"^(?:[A-Za-z_]+[=:\s]+)?[$€£]?\s*(-?\d[\d,]*(?:\.\d+)?)(?:\s*[A-Za-z]{2,4})?$"
                .to_string(),
            target_type: TargetType::Float64,
        },
        // Embedded ISO dates: "ts=2026-12-13T10:00Z", "date:2026-12-13"
        CoercionRule::RegexExtract {
            pattern: r"(\d{4}-\d{2}-\d{2})".to_string(),
            target_type: TargetType::Utf8,
        },
    ]
}

#[derive(Debug, Clone)]
pub struct SandboxConfig {
    pub min_success_rate: f64,
    pub max_zero_or_empty_rate: f64,
}

impl Default for SandboxConfig {
    fn default() -> Self {
        Self {
            min_success_rate: 0.90,
            max_zero_or_empty_rate: 0.10,
        }
    }
}

#[derive(Debug, Clone)]
pub struct SandboxReport {
    pub rule: CoercionRule,
    pub passed: bool,
    pub success_rate: f64,
    pub zero_or_empty_rate: f64,
    pub rejection_reason: Option<String>,
}

pub fn validate_rule_on_batch(
    rule: &CoercionRule,
    quarantine_batch: &[&str],
    clean_baseline: &[&str],
    config: &SandboxConfig,
) -> SandboxReport {
    if quarantine_batch.is_empty() {
        return SandboxReport {
            rule: rule.clone(),
            passed: false,
            success_rate: 0.0,
            zero_or_empty_rate: 0.0,
            rejection_reason: Some("Quarantine batch is empty".to_string()),
        };
    }

    let total = quarantine_batch.len() as f64;
    let mut successes = 0usize;
    let mut zero_or_empty = 0usize;
    let mut unique_inputs = HashSet::new();
    let mut unique_outputs = HashSet::new();

    for &raw in quarantine_batch {
        unique_inputs.insert(raw);
        if let Some(healed) = rule.apply(raw) {
            // Invariant: rule must be idempotent on its own output
            if rule.apply(&healed).as_deref() != Some(healed.as_str()) {
                return SandboxReport {
                    rule: rule.clone(),
                    passed: false,
                    success_rate: 0.0,
                    zero_or_empty_rate: 0.0,
                    rejection_reason: Some(format!(
                        "Non-idempotent output: apply('{}') -> '{}', re-apply failed",
                        raw, healed
                    )),
                };
            }
            successes += 1;
            if healed.is_empty() || healed == "0" {
                zero_or_empty += 1;
            }
            unique_outputs.insert(healed);
        }
    }

    let success_rate = successes as f64 / total;
    let zero_or_empty_rate = if successes > 0 {
        zero_or_empty as f64 / successes as f64
    } else {
        1.0
    };

    if success_rate < config.min_success_rate {
        return SandboxReport {
            rule: rule.clone(),
            passed: false,
            success_rate,
            zero_or_empty_rate,
            rejection_reason: Some(format!(
                "Success rate {:.1}% below threshold {:.1}%",
                success_rate * 100.0,
                config.min_success_rate * 100.0
            )),
        };
    }

    if zero_or_empty_rate > config.max_zero_or_empty_rate {
        return SandboxReport {
            rule: rule.clone(),
            passed: false,
            success_rate,
            zero_or_empty_rate,
            rejection_reason: Some(format!(
                "Zero/empty collapse rate {:.1}% exceeded max {:.1}%",
                zero_or_empty_rate * 100.0,
                config.max_zero_or_empty_rate * 100.0
            )),
        };
    }

    if unique_inputs.len() > 1 && unique_outputs.len() <= 1 {
        return SandboxReport {
            rule: rule.clone(),
            passed: false,
            success_rate,
            zero_or_empty_rate,
            rejection_reason: Some(
                "Cardinality collapse: distinct inputs collapsed to a single constant value"
                    .to_string(),
            ),
        };
    }

    for &clean in clean_baseline {
        match rule.apply(clean) {
            Some(out) if out == clean.trim() => {}
            other => {
                return SandboxReport {
                    rule: rule.clone(),
                    passed: false,
                    success_rate,
                    zero_or_empty_rate,
                    rejection_reason: Some(format!(
                        "Regression on clean value '{}': produced {:?}",
                        clean, other
                    )),
                };
            }
        }
    }

    SandboxReport {
        rule: rule.clone(),
        passed: true,
        success_rate,
        zero_or_empty_rate,
        rejection_reason: None,
    }
}

/// Evaluates built-in rules first, then synthesized regex rules, preferring simpler rules on ties.
pub fn probe_batch(
    quarantine_batch: &[&str],
    clean_baseline: &[&str],
    config: &SandboxConfig,
) -> Option<SandboxReport> {
    let mut candidates = CoercionRule::builtins();
    candidates.extend(synthesize_regex_candidates());

    let mut best: Option<SandboxReport> = None;
    for rule in candidates {
        let report = validate_rule_on_batch(&rule, quarantine_batch, clean_baseline, config);
        if report.passed {
            let is_better = match &best {
                None => true,
                Some(prev) => report.success_rate > prev.success_rate,
            };
            if is_better {
                best = Some(report);
            }
        }
    }
    best
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn promotes_leading_int_suffix_corruption() {
        let quarantine = ["29894_BAD_FORMAT", "29895_BAD_FORMAT", "29896_BAD_FORMAT"];
        let clean = ["100", "2500", "890"];

        let report = probe_batch(&quarantine, &clean, &SandboxConfig::default())
            .expect("Expected ExtractLeadingInt to pass sandbox");

        assert_eq!(report.rule, CoercionRule::ExtractLeadingInt);
        assert!(report.passed);
        assert_eq!(report.success_rate, 1.0);
    }

    #[test]
    fn promotes_iso_date_without_leading_int_collision() {
        let quarantine = [
            "2026-12-09T00:00:00Z_INVALID_DATE",
            "2027-04-18T14:22:10Z_INVALID_DATE",
        ];
        let clean = ["2026-01-01", "2026-06-15"];

        let report = probe_batch(&quarantine, &clean, &SandboxConfig::default())
            .expect("Expected ExtractIsoDate to pass sandbox");

        assert_eq!(report.rule, CoercionRule::ExtractIsoDate);
        assert!(report.passed);
    }

    #[test]
    fn synthesizes_regex_for_prefixed_id_drift() {
        let quarantine = ["USR-1001", "USR-1002", "USR-1003", "ORD_1004"];
        let clean = ["100", "2500", "890"];

        let report = probe_batch(&quarantine, &clean, &SandboxConfig::default())
            .expect("Expected synthesized RegexExtract to heal prefixed IDs");

        assert!(matches!(
            report.rule,
            CoercionRule::RegexExtract {
                target_type: TargetType::Int64,
                ..
            }
        ));
        assert_eq!(report.rule.apply("USR-1001").as_deref(), Some("1001"));
        assert_eq!(report.rule.apply("100").as_deref(), Some("100"));
    }

    #[test]
    fn synthesizes_regex_for_tagged_float_drift() {
        let quarantine = ["price=19.99 USD", "price=42.50 USD", "amt:105.75 EUR"];
        let clean = ["10.25", "99.95"];

        let report = probe_batch(&quarantine, &clean, &SandboxConfig::default())
            .expect("Expected synthesized RegexExtract to heal tagged floats");

        assert!(matches!(
            report.rule,
            CoercionRule::RegexExtract {
                target_type: TargetType::Float64,
                ..
            }
        ));
        assert_eq!(
            report.rule.apply("price=19.99 USD").as_deref(),
            Some("19.99")
        );
    }

    #[test]
    fn rejects_cardinality_collapse_regex() {
        let bad_rule = CoercionRule::RegexExtract {
            pattern: r"(USR)".to_string(),
            target_type: TargetType::Utf8,
        };
        let quarantine = ["USR-1001", "USR-1002", "USR-1003"];
        let report =
            validate_rule_on_batch(&bad_rule, &quarantine, &[], &SandboxConfig::default());
        assert!(!report.passed);
        assert!(report
            .rejection_reason
            .unwrap_or_default()
            .contains("Cardinality collapse"));
    }
}
