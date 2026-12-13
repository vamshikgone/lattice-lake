use anyhow::Result;
use lattice_lake::router::{RoutingDecision, VectorRouter};

fn main() -> Result<()> {
    let store = "lattice_clusters.json";
    let _ = std::fs::remove_file(store); // Clean slate for demo

    println!("=== BOOT 1: Cold Start (0 learned clusters) ===");
    {
        let mut router = VectorRouter::new(store, 0.92)?;
        println!("Loaded clusters: {}", router.cluster_count());

        let decision = router.route_batch(
            "order_date",
            &[
                "2026-12-09T00:00:00Z_INVALID_DATE",
                "2026-12-10T11:30:00Z_INVALID_DATE",
            ],
            &["2026-01-01", "2026-06-15"],
        )?;
        println!("Batch 1 (order_date) -> {:?}\n", decision);
    }

    println!("=== BOOT 2: Simulated Reconciler Restart ===");
    {
        let mut router = VectorRouter::new(store, 0.92)?;
        println!("Loaded persisted clusters from disk: {}", router.cluster_count());

        let decision = router.route_batch(
            "order_date",
            &[
                "2027-04-18T14:22:10Z_INVALID_DATE",
                "2027-05-01T08:00:00Z_INVALID_DATE",
            ],
            &["2026-01-01", "2026-06-15"],
        )?;
        println!("Batch 2 (order_date) -> {:?}", decision);

        let junk = router.route_batch("order_date", &["###CORRUPT###", "???BAD???"], &[])?;
        println!("Batch 3 (corrupt)    -> {:?}", junk);
    }

    Ok(())
}
