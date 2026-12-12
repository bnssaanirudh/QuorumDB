use std::collections::{HashMap, HashSet};

use quorum_core::env::{RngSource, SplitMixRng};
use serde::{Deserialize, Serialize};

use crate::sim::{
    minimize_trace, random_event, MutantKind, SemanticSignature, SimCluster, SimEvent,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Strategy {
    Random,
    CoverageGuided,
    SemanticObligation,
}

impl Strategy {
    pub fn name(self) -> &'static str {
        match self {
            Self::Random => "random",
            Self::CoverageGuided => "coverage_guided",
            Self::SemanticObligation => "semantic_obligation_eq1_1",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExplorationOutcome {
    pub strategy: String,
    pub mutant: String,
    pub seed: u64,
    pub events_budget: usize,
    pub events_used: usize,
    pub detected: bool,
    pub violation_kind: Option<String>,
    pub raw_trace_len: usize,
    pub minimized_trace_len: usize,
    pub distinct_signatures: usize,
}

fn event_kind_id(ev: &SimEvent) -> u8 {
    match ev {
        SimEvent::Tick { .. } => 0,
        SimEvent::DeliverNextRpc { .. } => 1,
        SimEvent::DropNextRpc => 2,
        SimEvent::PartitionNode { .. } => 3,
        SimEvent::HealNetwork => 4,
        SimEvent::CrashNode { .. } => 5,
        SimEvent::FsyncNodeDisk { .. } => 6,
        SimEvent::RestartNode { .. } => 7,
        SimEvent::ClientTransfer { .. } => 8,
        SimEvent::ClientLinearizableRead => 9,
    }
}

/// Explore a single `(mutant, strategy, seed)` under an exact `event_budget` cap.
pub fn run_exploration(
    mutant: MutantKind,
    strategy: Strategy,
    seed: u64,
    event_budget: usize,
) -> ExplorationOutcome {
    let mut rng = SplitMixRng::new(seed);
    let req_pool: Vec<String> = (1..=6).map(|i| format!("req-{i}")).collect();
    let trace_len = 140usize;

    let mut events_used = 0usize;
    let mut coarse_cov: HashSet<(u8, u8)> = HashSet::new();
    let mut sig_counts: HashMap<SemanticSignature, u64> = HashMap::new();
    let mut corpus: Vec<(Vec<SimEvent>, Option<SemanticSignature>)> = Vec::new();

    while events_used < event_budget {
        let remaining = event_budget - events_used;
        let len = trace_len.min(remaining);

        let trace: Vec<SimEvent> = match strategy {
            Strategy::Random => (0..len)
                .map(|_| random_event(&mut rng, &req_pool))
                .collect(),
            Strategy::CoverageGuided => {
                if corpus.is_empty() || rng.next_u64().is_multiple_of(4) {
                    (0..len)
                        .map(|_| random_event(&mut rng, &req_pool))
                        .collect()
                } else {
                    let pick = (rng.next_u64() as usize) % corpus.len();
                    let mut base = corpus[pick].0.clone();
                    let cut = ((rng.next_u64() as usize) % base.len().max(1)).min(len / 2);
                    base.truncate(cut);
                    while base.len() < len {
                        base.push(random_event(&mut rng, &req_pool));
                    }
                    base
                }
            }
            Strategy::SemanticObligation => {
                if corpus.is_empty() || rng.next_u64().is_multiple_of(5) {
                    (0..len)
                        .map(|_| random_event(&mut rng, &req_pool))
                        .collect()
                } else {
                    // Equation 1.1 weighted selection: p(h) ∝ (1 + n_{sigma(h)})^{-1/2}.
                    let weights: Vec<f64> = corpus
                        .iter()
                        .map(|(_, sig_opt)| {
                            let n = sig_opt
                                .as_ref()
                                .and_then(|s| sig_counts.get(s).copied())
                                .unwrap_or(0) as f64;
                            (1.0 + n).powf(-0.5)
                        })
                        .collect();
                    let total_w: f64 = weights.iter().sum();
                    let target = ((rng.next_u64() % 10_000) as f64 / 10_000.0) * total_w;
                    let mut acc = 0.0;
                    let mut chosen = 0usize;
                    for (idx, w) in weights.iter().enumerate() {
                        acc += *w;
                        if acc >= target {
                            chosen = idx;
                            break;
                        }
                    }

                    let mut base = corpus[chosen].0.clone();
                    let cut = ((rng.next_u64() as usize) % base.len().max(1)).min((len * 2) / 3);
                    base.truncate(cut);
                    while base.len() < len {
                        base.push(random_event(&mut rng, &req_pool));
                    }
                    base
                }
            }
        };

        events_used += trace.len();
        let res = SimCluster::new(mutant).run_trace(&trace);

        for sig in &res.observed_signatures {
            *sig_counts.entry(sig.clone()).or_insert(0) += 1;
        }

        if let Some(v) = res.violation {
            let min_trace = minimize_trace(mutant, &trace[..=v.step.min(trace.len() - 1)]);
            return ExplorationOutcome {
                strategy: strategy.name().to_string(),
                mutant: mutant.name().to_string(),
                seed,
                events_budget: event_budget,
                events_used,
                detected: true,
                violation_kind: Some(v.kind),
                raw_trace_len: trace.len(),
                minimized_trace_len: min_trace.len(),
                distinct_signatures: sig_counts.len(),
            };
        }

        // Update corpus depending on strategy.
        match strategy {
            Strategy::Random => {}
            Strategy::CoverageGuided => {
                let mut gained = false;
                for w in trace.windows(2) {
                    if coarse_cov.insert((event_kind_id(&w[0]), event_kind_id(&w[1]))) {
                        gained = true;
                    }
                }
                if gained && corpus.len() < 64 {
                    corpus.push((trace, None));
                }
            }
            Strategy::SemanticObligation => {
                let rarest = res
                    .observed_signatures
                    .iter()
                    .min_by_key(|s| sig_counts.get(*s).copied().unwrap_or(0))
                    .cloned();
                if let Some(r_sig) = rarest {
                    if sig_counts.get(&r_sig).copied().unwrap_or(0) <= 3 && corpus.len() < 64 {
                        corpus.push((trace, Some(r_sig)));
                    }
                }
            }
        }
    }

    ExplorationOutcome {
        strategy: strategy.name().to_string(),
        mutant: mutant.name().to_string(),
        seed,
        events_budget: event_budget,
        events_used,
        detected: false,
        violation_kind: None,
        raw_trace_len: 0,
        minimized_trace_len: 0,
        distinct_signatures: sig_counts.len(),
    }
}
