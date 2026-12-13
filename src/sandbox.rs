use serde::{Deserialize, Serialize};
use std::collections::HashSet;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CoercionRule {
    StripCurrencyToInt,
    ExtractLeadingInt,
    ExtractIsoDate,
}

impl CoercionRule {
    pub fn all() -> &'static [CoercionRule] {
        &[
            CoercionRule::StripCurrencyToInt,
            CoercionRule::ExtractLeadingInt,
            CoercionRule::ExtractIsoDate,
        ]
    }

    /// Deterministic, idempotent Rust coercion functions.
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
                if rest.starts_with('-') && rest.chars().nth(1).map_or(false, |c| c.is_ascii_digit()) {
                    return None;
                }
                digits.parse::<i64>().ok().map(|v| v.to_string())
            }
            CoercionRule::ExtractIsoDate => {
                let prefix = trimmed.get(0..10)?;
                let parts: Vec<&str> = prefix.split('-').collect();
                if parts.len() == 3
                    && parts[0].len() == 4 && parts[0].chars().all(|c| c.is_ascii_digit())
                    && parts[1].len() == 2 && parts[1].chars().all(|c| c.is_ascii_digit())
                    && parts[2].len() == 2 && parts[2].chars().all(|c| c.is_ascii_digit())
                {
                    Some(prefix.to_string())
                } else {
                    None
                }
            }
        }
    }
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
    rule: CoercionRule,
    quarantine_batch: &[&str],
    clean_baseline: &[&str],
    config: &SandboxConfig,
) -> SandboxReport {
    if quarantine_batch.is_empty() {
        return SandboxReport {
            rule,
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
            rule,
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
            rule,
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
            rule,
            passed: false,
            success_rate,
            zero_or_empty_rate,
            rejection_reason: Some(
                "Cardinality collapse: distinct inputs collapsed to a single constant value".to_string(),
            ),
        };
    }

    for &clean in clean_baseline {
        match rule.apply(clean) {
            Some(out) if out == clean.trim() => {}
            other => {
                return SandboxReport {
                    rule,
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
        rule,
        passed: true,
        success_rate,
        zero_or_empty_rate,
        rejection_reason: None,
    }
}

pub fn probe_batch(
    quarantine_batch: &[&str],
    clean_baseline: &[&str],
    config: &SandboxConfig,
) -> Option<SandboxReport> {
    CoercionRule::all()
        .iter()
        .map(|&rule| validate_rule_on_batch(rule, quarantine_batch, clean_baseline, config))
        .filter(|r| r.passed)
        .max_by(|a, b| a.success_rate.partial_cmp(&b.success_rate).unwrap())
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
}
