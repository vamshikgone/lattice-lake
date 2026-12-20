use chrono::NaiveDate;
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

/// Composable, deterministic, linear-time transformation primitives.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum TransformStep {
    Trim,
    StripPrefix(String),
    StripSuffix(String),
    StripChars(String),
    ReplaceAll { from: String, to: String },
    RegexCapture(String),
    NormalizeDateToIso { formats: Vec<String> },
    NormalizeBoolean,
    CastInt64,
    CastFloat64,
}

impl TransformStep {
    pub fn apply(&self, input: &str) -> Option<String> {
        match self {
            TransformStep::Trim => Some(input.trim().to_string()),
            TransformStep::StripPrefix(prefix) => {
                Some(input.strip_prefix(prefix.as_str()).unwrap_or(input).to_string())
            }
            TransformStep::StripSuffix(suffix) => {
                Some(input.strip_suffix(suffix.as_str()).unwrap_or(input).to_string())
            }
            TransformStep::StripChars(chars) => {
                let filtered: String = input.chars().filter(|c| !chars.contains(*c)).collect();
                Some(filtered)
            }
            TransformStep::ReplaceAll { from, to } => Some(input.replace(from.as_str(), to.as_str())),
            TransformStep::RegexCapture(pattern) => {
                let re = get_or_compile_regex(pattern)?;
                let caps = re.captures(input)?;
                let matched = caps.get(1).or_else(|| caps.get(0))?.as_str();
                if matched.is_empty() {
                    None
                } else {
                    Some(matched.to_string())
                }
            }
            TransformStep::NormalizeDateToIso { formats } => {
                let trimmed = input.trim();
                // Pass through already-canonical ISO dates to guarantee strict idempotency
                if NaiveDate::parse_from_str(trimmed, "%Y-%m-%d").is_ok() && trimmed.len() == 10 {
                    return Some(trimmed.to_string());
                }
                for fmt in formats {
                    if let Ok(d) = NaiveDate::parse_from_str(trimmed, fmt) {
                        return Some(d.format("%Y-%m-%d").to_string());
                    }
                }
                None
            }
            TransformStep::NormalizeBoolean => match input.trim().to_ascii_lowercase().as_str() {
                "true" | "t" | "yes" | "y" | "1" | "on" => Some("true".to_string()),
                "false" | "f" | "no" | "n" | "0" | "off" => Some("false".to_string()),
                _ => None,
            },
            TransformStep::CastInt64 => {
                let trimmed = input.trim();
                trimmed.parse::<i64>().ok().map(|v| v.to_string())
            }
            TransformStep::CastFloat64 => {
                let trimmed = input.trim();
                trimmed
                    .parse::<f64>()
                    .ok()
                    .filter(|v| v.is_finite())
                    .map(|_| trimmed.to_string())
            }
        }
    }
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
    Pipeline {
        name: String,
        steps: Vec<TransformStep>,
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
            CoercionRule::Pipeline { target_type, .. } => *target_type,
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
            CoercionRule::Pipeline { name, .. } => format!("Pipeline_{}", name),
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
            CoercionRule::Pipeline { steps, .. } => {
                let mut current = input.to_string();
                for step in steps {
                    current = step.apply(&current)?;
                }
                if current.is_empty() {
                    None
                } else {
                    Some(current)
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

fn common_non_digit_prefix(batch: &[&str]) -> Option<String> {
    let trimmed: Vec<&str> = batch.iter().map(|s| s.trim()).filter(|s| !s.is_empty()).collect();
    if trimmed.is_empty() {
        return None;
    }
    // Stop before digits; allow '-' as a delimiter once at least one non-digit char is seen
    let mut first_prefix = String::new();
    for c in trimmed[0].chars() {
        if c.is_ascii_digit() || (c == '-' && first_prefix.is_empty()) {
            break;
        }
        first_prefix.push(c);
    }
    if first_prefix.is_empty() {
        return None;
    }
    let mut prefix = first_prefix;
    for s in &trimmed[1..] {
        let mut common = String::new();
        for (a, b) in prefix.chars().zip(s.chars()) {
            if a == b && !a.is_ascii_digit() {
                common.push(a);
            } else {
                break;
            }
        }
        prefix = common;
        if prefix.is_empty() {
            return None;
        }
    }
    Some(prefix)
}

fn common_non_digit_suffix(batch: &[&str]) -> Option<String> {
    let trimmed: Vec<&str> = batch.iter().map(|s| s.trim()).filter(|s| !s.is_empty()).collect();
    if trimmed.len() < 2 {
        return None;
    }
    // Longest common suffix across the batch (naturally captures version tags like "_v2")
    let mut rev_suffix: String = trimmed[0].chars().rev().collect();
    for s in &trimmed[1..] {
        let mut common = String::new();
        for (a, b) in rev_suffix.chars().zip(s.chars().rev()) {
            if a == b {
                common.push(a);
            } else {
                break;
            }
        }
        rev_suffix = common;
        if rev_suffix.is_empty() {
            return None;
        }
    }
    let suffix: String = rev_suffix.chars().rev().collect();
    // Require at least one non-digit character so we never strip trailing numeric digits
    if suffix.is_empty() || suffix.chars().all(|c| c.is_ascii_digit()) {
        None
    } else {
        Some(suffix)
    }
}

/// Data-driven synthesizer that builds composable `TransformStep` pipelines tailored
/// to the observed quarantine batch (ERP prefixes/suffixes, accounting negatives,
/// US/EU/compact dates, and boolean drift).
pub fn synthesize_pipeline_candidates(quarantine_batch: &[&str]) -> Vec<CoercionRule> {
    let mut out = Vec::new();

    // 1. Dynamic Prefix / Suffix Stripping Pipeline (e.g., "SAP_ORD-1001_v2" -> "1001")
    let prefix = common_non_digit_prefix(quarantine_batch);
    let suffix = common_non_digit_suffix(quarantine_batch);
    if prefix.is_some() || suffix.is_some() {
        let mut base_steps = vec![TransformStep::Trim];
        if let Some(ref p) = prefix {
            base_steps.push(TransformStep::StripPrefix(p.clone()));
        }
        if let Some(ref s) = suffix {
            base_steps.push(TransformStep::StripSuffix(s.clone()));
        }
        base_steps.push(TransformStep::Trim);
        base_steps.push(TransformStep::StripChars(",".to_string()));

        let mut int_steps = base_steps.clone();
        int_steps.push(TransformStep::CastInt64);
        out.push(CoercionRule::Pipeline {
            name: "AffixStripInt64".to_string(),
            steps: int_steps,
            target_type: TargetType::Int64,
        });

        let mut float_steps = base_steps;
        float_steps.push(TransformStep::CastFloat64);
        out.push(CoercionRule::Pipeline {
            name: "AffixStripFloat64".to_string(),
            steps: float_steps,
            target_type: TargetType::Float64,
        });
    }

    // 2. Accounting Negative Currency: "($1,250.50)" -> "-1250.50"
    out.push(CoercionRule::Pipeline {
        name: "AccountingCurrencyFloat64".to_string(),
        steps: vec![
            TransformStep::Trim,
            TransformStep::ReplaceAll {
                from: "(".to_string(),
                to: "-".to_string(),
            },
            TransformStep::StripChars(")$€£, ".to_string()),
            TransformStep::CastFloat64,
        ],
        target_type: TargetType::Float64,
    });

    // 3. US / Slash / Compact Date Normalization -> ISO YYYY-MM-DD
    out.push(CoercionRule::Pipeline {
        name: "UsSlashDateToIso".to_string(),
        steps: vec![
            TransformStep::Trim,
            TransformStep::NormalizeDateToIso {
                formats: vec![
                    "%m/%d/%Y".to_string(),
                    "%Y/%m/%d".to_string(),
                    "%Y%m%d".to_string(),
                ],
            },
        ],
        target_type: TargetType::Utf8,
    });

    // 4. EU Day-First Date Normalization -> ISO YYYY-MM-DD
    out.push(CoercionRule::Pipeline {
        name: "EuDateToIso".to_string(),
        steps: vec![
            TransformStep::Trim,
            TransformStep::NormalizeDateToIso {
                formats: vec!["%d/%m/%Y".to_string(), "%d-%m-%Y".to_string()],
            },
        ],
        target_type: TargetType::Utf8,
    });

    // 5. Boolean Drift Normalization -> "true" / "false"
    out.push(CoercionRule::Pipeline {
        name: "NormalizeBoolean".to_string(),
        steps: vec![TransformStep::Trim, TransformStep::NormalizeBoolean],
        target_type: TargetType::Utf8,
    });

    out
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

/// Evaluates built-in rules, then synthesized regex rules, then data-driven TransformStep
/// pipelines—preferring simpler rules on ties.
pub fn probe_batch(
    quarantine_batch: &[&str],
    clean_baseline: &[&str],
    config: &SandboxConfig,
) -> Option<SandboxReport> {
    let mut candidates = CoercionRule::builtins();
    candidates.extend(synthesize_regex_candidates());
    candidates.extend(synthesize_pipeline_candidates(quarantine_batch));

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

    #[test]
    fn synthesizes_affix_pipeline_for_erp_codes() {
        let quarantine = ["SAP_ORD-1001_v2", "SAP_ORD-1002_v2", "SAP_ORD-1003_v2"];
        let clean = ["42", "900"];

        let report = probe_batch(&quarantine, &clean, &SandboxConfig::default())
            .expect("Expected AffixStripInt64 pipeline to pass sandbox");

        assert!(matches!(
            report.rule,
            CoercionRule::Pipeline {
                target_type: TargetType::Int64,
                ..
            }
        ));
        assert_eq!(
            report.rule.apply("SAP_ORD-1001_v2").as_deref(),
            Some("1001")
        );
        assert_eq!(report.rule.apply("42").as_deref(), Some("42"));
    }

    #[test]
    fn synthesizes_accounting_negative_currency_pipeline() {
        let quarantine = ["($1,250.50)", "($42.75)", "$300.00"];
        let clean = ["10.25", "-50.00"];

        let report = probe_batch(&quarantine, &clean, &SandboxConfig::default())
            .expect("Expected AccountingCurrencyFloat64 pipeline to pass sandbox");

        assert_eq!(
            report.rule.apply("($1,250.50)").as_deref(),
            Some("-1250.50")
        );
        assert_eq!(report.rule.apply("-50.00").as_deref(), Some("-50.00"));
    }

    #[test]
    fn synthesizes_us_slash_date_normalization_pipeline() {
        let quarantine = ["12/17/2026", "01/05/2026", "07/22/2026"];
        let clean = ["2026-03-01", "2026-11-30"];

        let report = probe_batch(&quarantine, &clean, &SandboxConfig::default())
            .expect("Expected UsSlashDateToIso pipeline to pass sandbox");

        assert_eq!(
            report.rule.apply("12/17/2026").as_deref(),
            Some("2026-12-17")
        );
        assert_eq!(
            report.rule.apply("2026-12-17").as_deref(),
            Some("2026-12-17")
        );
    }

    #[test]
    fn synthesizes_boolean_drift_pipeline_and_serializes_cleanly() {
        let quarantine = ["YES", "NO", "Y", "N", "true", "false"];
        let clean = ["true", "false"];

        let report = probe_batch(&quarantine, &clean, &SandboxConfig::default())
            .expect("Expected NormalizeBoolean pipeline to pass sandbox");

        assert_eq!(report.rule.apply("YES").as_deref(), Some("true"));
        assert_eq!(report.rule.apply("N").as_deref(), Some("false"));

        // Verify JSON serialization round-trip for catalog persistence
        let json = serde_json::to_string(&report.rule).unwrap();
        let decoded: CoercionRule = serde_json::from_str(&json).unwrap();
        assert_eq!(decoded, report.rule);
    }
}
