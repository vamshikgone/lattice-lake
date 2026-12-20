use lattice_lake::catalog::{Catalog, KeySpec, RuleState};
use lattice_lake::object_storage::build_object_store_from_env;
use std::sync::Arc;

fn print_usage() {
    eprintln!(
        "Usage: lattice_ctl <command> [args]\n\
         Commands:\n\
         \x20 list-rules                          List all coercion rules, states, and HITL columns\n\
         \x20 require-approval <col>              Require steward sign-off before promoting rules on <col>\n\
         \x20 approve <col> [approver]            Approve a PendingApproval/Shadow rule on <col>\n\
         \x20 reject <col> <reason>               Reject a PendingApproval/Shadow rule on <col>\n\
         \x20 rollback <col>                      Manually roll back an Active rule on <col>\n\
         \x20 export-iceberg                      Export latest compacted epoch as Apache Iceberg v2 metadata"
    );
}

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.len() < 2 {
        print_usage();
        std::process::exit(1);
    }

    let (store, store_desc) =
        build_object_store_from_env().expect("Failed to initialize ObjectStore");
    let catalog = Catalog::open(Arc::clone(&store), KeySpec::Single("id".to_string()))
        .await
        .expect("Failed to open catalog");

    match args[1].as_str() {
        "list-rules" => {
            let snap = catalog.load_latest().await.expect("Failed to load manifest");
            println!(
                "LatticeLake Control Plane | Epoch {} | Store: {}",
                snap.epoch, store_desc
            );
            println!(
                "Governance: hitl_columns={:?} | rollback_cooldown_epochs={}",
                snap.hitl_columns, snap.rollback_cooldown_epochs
            );

            if snap.rules.is_empty() {
                println!("No coercion rules registered.");
                return;
            }

            let mut cols: Vec<&String> = snap.rules.keys().collect();
            cols.sort();
            println!(
                "{:<20} {:<16} {:<28} {:<10} {:<14} {:<14} {}",
                "COLUMN", "STATE", "RULE", "PASS_RATE", "SHADOW(ok/n)", "LIVE(fail/n)", "DETAILS"
            );
            for col in cols {
                let p = &snap.rules[col];
                let detail = if let Some(ref reason) = p.rollback_reason {
                    format!("reason={}", reason)
                } else if let Some(ref approver) = p.approved_by {
                    format!("approved_by={}", approver)
                } else {
                    format!("source={}", p.source_llq)
                };
                println!(
                    "{:<20} {:<16} {:<28} {:<9.1}% {:<14} {:<14} {}",
                    col,
                    format!("{:?}", p.state),
                    p.rule.short_name(),
                    p.pass_rate * 100.0,
                    format!("{}/{}", p.shadow_successes, p.shadow_samples),
                    format!("{}/{}", p.live_failures, p.live_samples),
                    detail
                );
            }
        }
        "require-approval" => {
            let col = args.get(2).cloned().unwrap_or_else(|| {
                print_usage();
                std::process::exit(1);
            });
            let latest = catalog.load_latest().await.expect("Failed to load manifest");
            if latest.hitl_columns.contains(&col) {
                println!("Column '{}' already requires HITL approval.", col);
                return;
            }
            let snap = catalog
                .commit_with_retry(16, |s| {
                    s.require_hitl_approval(col.clone());
                    Ok(())
                })
                .await
                .expect("Failed to commit HITL requirement");
            println!(
                "[Epoch {}] HITL approval enabled for column '{}'.",
                snap.epoch, col
            );
        }
        "approve" => {
            let col = args.get(2).cloned().unwrap_or_else(|| {
                print_usage();
                std::process::exit(1);
            });
            let approver = args
                .get(3)
                .cloned()
                .unwrap_or_else(|| "steward".to_string());

            let latest = catalog.load_latest().await.expect("Failed to load manifest");
            match latest.rules.get(&col) {
                Some(p) if matches!(p.state, RuleState::PendingApproval | RuleState::Shadow) => {}
                Some(p) => {
                    eprintln!(
                        "Cannot approve '{}': current state is {:?} (expected PendingApproval or Shadow).",
                        col, p.state
                    );
                    std::process::exit(1);
                }
                None => {
                    eprintln!("No rule found for column '{}'.", col);
                    std::process::exit(1);
                }
            }

            let snap = catalog
                .commit_with_retry(16, |s| {
                    s.approve_rule(&col, approver.clone());
                    Ok(())
                })
                .await
                .expect("Failed to commit rule approval");
            println!(
                "[Epoch {}] Approved rule on '{}' -> Active (approved_by={}).",
                snap.epoch, col, approver
            );
        }
        "reject" => {
            let col = args.get(2).cloned().unwrap_or_else(|| {
                print_usage();
                std::process::exit(1);
            });
            let reason = if args.len() > 3 {
                args[3..].join(" ")
            } else {
                "Rejected via lattice_ctl".to_string()
            };

            let latest = catalog.load_latest().await.expect("Failed to load manifest");
            match latest.rules.get(&col) {
                Some(p) if matches!(p.state, RuleState::PendingApproval | RuleState::Shadow) => {}
                Some(p) => {
                    eprintln!(
                        "Cannot reject '{}': current state is {:?} (expected PendingApproval or Shadow).",
                        col, p.state
                    );
                    std::process::exit(1);
                }
                None => {
                    eprintln!("No rule found for column '{}'.", col);
                    std::process::exit(1);
                }
            }

            let snap = catalog
                .commit_with_retry(16, |s| {
                    s.reject_rule(&col, reason.clone());
                    Ok(())
                })
                .await
                .expect("Failed to commit rule rejection");
            println!(
                "[Epoch {}] Rejected rule on '{}' -> RolledBack ({}).",
                snap.epoch, col, reason
            );
        }
        "rollback" => {
            let col = args.get(2).cloned().unwrap_or_else(|| {
                print_usage();
                std::process::exit(1);
            });

            let latest = catalog.load_latest().await.expect("Failed to load manifest");
            match latest.rules.get(&col) {
                Some(p) if p.state != RuleState::RolledBack => {}
                Some(_) => {
                    println!("Rule on '{}' is already RolledBack.", col);
                    return;
                }
                None => {
                    eprintln!("No rule found for column '{}'.", col);
                    std::process::exit(1);
                }
            }

            let snap = catalog
                .commit_with_retry(16, |s| {
                    s.rollback_rule(&col);
                    Ok(())
                })
                .await
                .expect("Failed to commit rollback");
            println!(
                "[Epoch {}] Rolled back rule on '{}' -> RolledBack.",
                snap.epoch, col
            );
        }
        "export-iceberg" => {
            let snap = catalog.load_latest().await.expect("Failed to load manifest");
            let table_loc = lattice_lake::iceberg::table_location_from_env();
            let ice = lattice_lake::iceberg::export_iceberg_v2_snapshot(&store, &snap, &table_loc)
                .await
                .expect("Failed to export Iceberg v2 snapshot");
            println!(
                "🧊 [Epoch {}] Exported Apache Iceberg v2 snapshot {} -> {}/{}",
                snap.epoch, ice.snapshot_id, table_loc, ice.metadata_path
            );
            println!(
                "   Manifest List: {} | Data Files: {} | Records: {} | Size: {} bytes",
                ice.manifest_list_path, ice.data_files, ice.total_records, ice.total_bytes
            );
        }
        _ => {
            print_usage();
            std::process::exit(1);
        }
    }
}
