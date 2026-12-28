use std::collections::HashSet;

use serde::{Deserialize, Serialize};

use crate::models::{SubmissionKind, SubmissionStatus, TrustTier, VoteChoice};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConsensusConfig {
    pub min_weight_external_ref: f32,
    pub min_weight_fingerprint: f32,
    pub min_weight_audio_features: f32,
    pub min_weight_track_create: f32,
    pub min_weight_dead_link: f32,
    pub min_weight_entity_edit: f32,
    pub min_distinct_actors_standard: usize,
    pub min_distinct_actors_strict: usize,
    pub min_distinct_networks_anonymous: usize,
}

impl Default for ConsensusConfig {
    fn default() -> Self {
        Self {
            min_weight_external_ref: 2.0,
            min_weight_fingerprint: 2.0,
            min_weight_audio_features: 2.0,
            min_weight_track_create: 3.0,
            min_weight_dead_link: 3.0,
            min_weight_entity_edit: 5.0,
            min_distinct_actors_standard: 2,
            min_distinct_actors_strict: 3,
            min_distinct_networks_anonymous: 4,
        }
    }
}

#[derive(Debug, Clone)]
pub struct Endorsement {
    /// Account ID if authenticated, or anonymous client ID if not.
    pub actor_id: String,
    pub trust_tier: TrustTier,
    pub is_anonymous: bool,
    /// Hashed IP/ASN used to prevent Sybil auto-validation from a single network.
    pub network_hash: String,
}

#[derive(Debug, Clone)]
pub struct VoteRecord {
    pub actor_id: String,
    pub trust_tier: TrustTier,
    pub choice: VoteChoice,
}

pub fn evaluate_consensus(
    kind: SubmissionKind,
    endorsements: &[Endorsement],
    votes: &[VoteRecord],
    config: &ConsensusConfig,
) -> SubmissionStatus {
    // 1. Maintainer override on votes
    for vote in votes {
        if vote.trust_tier == TrustTier::Maintainer {
            return match vote.choice {
                VoteChoice::Approve => SubmissionStatus::Accepted,
                VoteChoice::Reject => SubmissionStatus::Rejected,
            };
        }
    }

    // 2. Any authenticated Standard+ reject vote triggers dispute
    if votes
        .iter()
        .any(|v| v.choice == VoteChoice::Reject && v.trust_tier >= TrustTier::Standard)
    {
        return SubmissionStatus::Disputed;
    }

    // 3. EntityEdit requires authenticated accounts only
    if kind == SubmissionKind::EntityEdit && endorsements.iter().all(|e| e.is_anonymous) {
        return SubmissionStatus::Pending;
    }

    // 4. Maintainer endorsement auto-accepts
    if endorsements
        .iter()
        .any(|e| !e.is_anonymous && e.trust_tier == TrustTier::Maintainer)
    {
        return SubmissionStatus::Accepted;
    }

    // 5. Deduplicate actors and compute total weight
    let mut seen_actors = HashSet::new();
    let mut seen_networks = HashSet::new();
    let mut total_weight = 0.0_f32;
    let mut all_anonymous = true;

    for e in endorsements {
        if !seen_actors.insert(e.actor_id.as_str()) {
            continue;
        }
        if !e.is_anonymous {
            all_anonymous = false;
        }
        seen_networks.insert(e.network_hash.as_str());
        let w = if e.is_anonymous {
            0.5
        } else {
            e.trust_tier.weight()
        };
        total_weight += w;
    }

    for v in votes {
        if v.choice == VoteChoice::Approve && seen_actors.insert(v.actor_id.as_str()) {
            all_anonymous = false;
            total_weight += v.trust_tier.weight();
        }
    }

    let (min_weight, min_actors) = match kind {
        SubmissionKind::ExternalRef => (
            config.min_weight_external_ref,
            config.min_distinct_actors_standard,
        ),
        SubmissionKind::AudioFingerprint => (
            config.min_weight_fingerprint,
            config.min_distinct_actors_standard,
        ),
        SubmissionKind::AudioFeatures => (
            config.min_weight_audio_features,
            config.min_distinct_actors_standard,
        ),
        SubmissionKind::TrackCreate => (
            config.min_weight_track_create,
            config.min_distinct_actors_standard,
        ),
        SubmissionKind::DeadLinkReport => (
            config.min_weight_dead_link,
            config.min_distinct_actors_strict,
        ),
        SubmissionKind::EntityEdit => (
            config.min_weight_entity_edit,
            config.min_distinct_actors_strict,
        ),
    };

    if all_anonymous && seen_networks.len() < config.min_distinct_networks_anonymous {
        return SubmissionStatus::Pending;
    }

    if seen_actors.len() >= min_actors && total_weight >= min_weight {
        SubmissionStatus::Accepted
    } else {
        SubmissionStatus::Pending
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn auth(id: &str, tier: TrustTier, net: &str) -> Endorsement {
        Endorsement {
            actor_id: id.to_string(),
            trust_tier: tier,
            is_anonymous: false,
            network_hash: net.to_string(),
        }
    }

    fn anon(id: &str, net: &str) -> Endorsement {
        Endorsement {
            actor_id: id.to_string(),
            trust_tier: TrustTier::New,
            is_anonymous: true,
            network_hash: net.to_string(),
        }
    }

    #[test]
    fn two_standard_accounts_accept_external_ref() {
        let cfg = ConsensusConfig::default();
        let status = evaluate_consensus(
            SubmissionKind::ExternalRef,
            &[
                auth("u1", TrustTier::Standard, "n1"),
                auth("u2", TrustTier::Standard, "n2"),
            ],
            &[],
            &cfg,
        );
        assert_eq!(status, SubmissionStatus::Accepted);
    }

    #[test]
    fn anonymous_same_network_cannot_auto_accept() {
        let cfg = ConsensusConfig::default();
        let endorsements = vec![
            anon("a1", "same-ip"),
            anon("a2", "same-ip"),
            anon("a3", "same-ip"),
            anon("a4", "same-ip"),
        ];
        let status = evaluate_consensus(SubmissionKind::ExternalRef, &endorsements, &[], &cfg);
        assert_eq!(status, SubmissionStatus::Pending);
    }

    #[test]
    fn four_distinct_anonymous_networks_accept_external_ref() {
        let cfg = ConsensusConfig::default();
        let endorsements = vec![
            anon("a1", "ip1"),
            anon("a2", "ip2"),
            anon("a3", "ip3"),
            anon("a4", "ip4"),
        ];
        let status = evaluate_consensus(SubmissionKind::ExternalRef, &endorsements, &[], &cfg);
        assert_eq!(status, SubmissionStatus::Accepted);
    }

    #[test]
    fn standard_reject_vote_triggers_dispute() {
        let cfg = ConsensusConfig::default();
        let status = evaluate_consensus(
            SubmissionKind::ExternalRef,
            &[
                auth("u1", TrustTier::Standard, "n1"),
                auth("u2", TrustTier::Standard, "n2"),
            ],
            &[VoteRecord {
                actor_id: "u3".to_string(),
                trust_tier: TrustTier::Standard,
                choice: VoteChoice::Reject,
            }],
            &cfg,
        );
        assert_eq!(status, SubmissionStatus::Disputed);
    }
}
