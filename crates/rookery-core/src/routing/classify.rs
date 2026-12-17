use crate::config::TeamRouting;
use crate::domain::{ComplexityBand as Band, QualityTier, RiskLevel as Risk};

/// Additional evidence gathered independently of the lead's suggested labels.
#[derive(Clone, Copy, Debug, Default)]
pub struct Signals {
    /// Security-sensitive, irreversible, or large blast radius.
    pub high_impact: bool,
    /// Unclear cause, several subsystems, or major architectural choices.
    pub uncertain: bool,
    /// A known pattern with objective verification.
    pub mechanical: bool,
    /// Prior attempts that failed acceptance.
    pub failures: u32,
    /// A trusted deterministic tool can complete the entire task.
    pub tool_sufficient: bool,
}

/// Conservative result. Review and approval gates still apply independently.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Classification {
    /// Effective complexity.
    pub band: Band,
    /// Effective risk.
    pub risk: Risk,
    /// Required grade, including team restrictions.
    pub floor: QualityTier,
    /// Require independent review.
    pub review: bool,
    /// Require operator approval.
    pub approval: bool,
}

/// Classify a task, only allowing supplied labels to raise the inferred floor.
pub fn classify(
    text: &str,
    signals: Signals,
    minimum: Option<(Band, Risk)>,
    policy: Option<&TeamRouting>,
) -> Classification {
    let lower = text.to_lowercase();
    let contains = |terms: &[&str]| terms.iter().any(|term| lower.contains(term));
    let (mut band, mut risk) = if signals.high_impact
        || contains(&[
            "authenticat",
            "authorization",
            "authorisation",
            "access control",
            "permission",
            "security",
            "credential",
            "password",
            "secret",
            "oauth",
            "migration",
            "drop table",
            "deploy",
            "production",
            "irreversible",
        ]) {
        (Band::Critical, Risk::Critical)
    } else if signals.uncertain
        || signals.failures >= 2
        || contains(&[
            "cross-service",
            "multi-system",
            "multiple subsystems",
            "concurren",
            "race condition",
            "architecture",
            "deadlock",
            "ambiguous",
            "unclear",
            "unknown cause",
        ])
    {
        (Band::Complex, Risk::Medium)
    } else if signals.mechanical
        || contains(&[
            "documentation",
            "readme",
            "typo",
            "formatting",
            "mechanical",
            "unit test",
            "add tests",
        ])
    {
        (Band::Simple, Risk::Low)
    } else if text.trim().is_empty() {
        (Band::Complex, Risk::High)
    } else {
        (Band::Moderate, Risk::Medium)
    };
    if let Some((b, r)) = minimum {
        band = band.max(b);
        risk = risk.max(r);
    }
    band = band.max(match risk {
        Risk::Low => Band::Simple,
        Risk::Medium => Band::Moderate,
        Risk::High => Band::Complex,
        Risk::Critical => Band::Critical,
    });
    if band == Band::Critical {
        risk = Risk::Critical;
    }
    let floor = match band {
        Band::Simple => QualityTier::Economy,
        Band::Moderate => QualityTier::Standard,
        _ => QualityTier::Premium,
    };
    Classification {
        band,
        risk,
        floor: policy.map_or(floor, |p| floor.max(p.min_tier(band))),
        review: risk >= Risk::High,
        approval: risk == Risk::Critical,
    }
}
