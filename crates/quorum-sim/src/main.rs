#![forbid(unsafe_code)]

use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Parser, Subcommand};
use quorum_sim::explorer::{run_exploration, ExplorationOutcome, Strategy};
use quorum_sim::sim::{verify_figure8_commit_from_prev_term_scenario, MutantKind};

#[derive(Debug, Parser)]
#[command(
    name = "quorum-sim",
    version,
    about = "QuorumDB deterministic simulator and fault-discovery runner"
)]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Debug, Subcommand)]
enum Cmd {
    /// Run equal-budget defect-discovery campaign over dev and held-out mutants.
    Campaign {
        #[arg(long, default_value_t = 12)]
        seeds: u64,
        #[arg(long, default_value_t = 2400)]
        budget_events: usize,
        #[arg(long)]
        report: PathBuf,
    },
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    match cli.cmd {
        Cmd::Campaign {
            seeds,
            budget_events,
            report,
        } => {
            let mutants: Vec<(&str, MutantKind)> = MutantKind::DEV_SET
                .into_iter()
                .map(|m| ("dev", m))
                .chain(
                    MutantKind::HELD_OUT_SET
                        .into_iter()
                        .map(|m| ("held_out", m)),
                )
                .collect();
            let strategies = [
                Strategy::Random,
                Strategy::CoverageGuided,
                Strategy::SemanticObligation,
            ];

            let mut all_runs: Vec<ExplorationOutcome> = Vec::new();
            let mut summary = Vec::new();

            for strat in strategies {
                let mut dev_hits = 0usize;
                let mut held_hits = 0usize;
                let mut distinct_mutants_found = std::collections::HashSet::new();
                let mut events_to_detect = Vec::new();

                for (split, m) in &mutants {
                    for seed in 0..seeds {
                        let out = run_exploration(*m, strat, seed, budget_events);
                        if out.detected {
                            distinct_mutants_found.insert(m.name());
                            events_to_detect.push(out.events_used);
                            if *split == "dev" {
                                dev_hits += 1;
                            } else {
                                held_hits += 1;
                            }
                        }
                        all_runs.push(out);
                    }
                }

                events_to_detect.sort_unstable();
                let median_events = if events_to_detect.is_empty() {
                    None
                } else {
                    Some(events_to_detect[events_to_detect.len() / 2])
                };

                summary.push(serde_json::json!({
                    "strategy": strat.name(),
                    "distinct_mutant_families_detected": distinct_mutants_found.len(),
                    "total_mutant_families": mutants.len(),
                    "dev_detection_runs": dev_hits,
                    "held_out_detection_runs": held_hits,
                    "total_runs_per_strategy": mutants.len() * (seeds as usize),
                    "median_events_to_detection": median_events,
                }));
            }

            let fig8_unmutated = verify_figure8_commit_from_prev_term_scenario(MutantKind::None);
            let fig8_mutant = verify_figure8_commit_from_prev_term_scenario(
                MutantKind::CommitFromPreviousTermDirectly,
            );

            let out_json = serde_json::json!({
                "gate": "Q4/Q5",
                "seeds_per_mutant": seeds,
                "budget_events_per_run": budget_events,
                "caveat": "Seeded mutants are synthetic defect families and do not represent all real distributed storage bugs. Null or mixed superiority results are reported verbatim.",
                "strategy_summary": summary,
                "figure8_targeted_check": {
                    "scenario": "5-node partial suffix Figure 8 counterexample",
                    "unmutated_violation": fig8_unmutated,
                    "commit_from_prev_term_mutant_violation": fig8_mutant,
                },
                "runs": all_runs,
            });
            if let Some(parent) = report.parent() {
                let _ = std::fs::create_dir_all(parent);
            }
            if let Err(e) =
                std::fs::write(&report, serde_json::to_string_pretty(&out_json).unwrap())
            {
                eprintln!("failed writing report: {e}");
                return ExitCode::FAILURE;
            }
            println!(
                "{}",
                serde_json::to_string_pretty(&out_json["strategy_summary"]).unwrap()
            );
            ExitCode::SUCCESS
        }
    }
}
