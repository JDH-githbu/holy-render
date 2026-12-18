use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Result};
use async_trait::async_trait;
use holy_render::scheduler::{
    run_collaborative_schedule, SchedulerConfig, TaskExecutor, WorkerDescriptor,
};
use tokio::sync::oneshot;

struct AsymmetricSimExecutor {
    fast_delay_ms: u64,
    slow_delay_ms: u64,
    cancelled_count: Arc<AtomicUsize>,
}

#[async_trait]
impl TaskExecutor<usize, (usize, String)> for AsymmetricSimExecutor {
    async fn execute(
        &self,
        worker_id: &str,
        _task_index: usize,
        _attempt_id: u64,
        task: usize,
        mut cancel_rx: oneshot::Receiver<()>,
    ) -> Result<(usize, String)> {
        let delay = if worker_id == "fast_pc" {
            self.fast_delay_ms
        } else {
            self.slow_delay_ms
        };

        tokio::select! {
            _ = &mut cancel_rx => {
                self.cancelled_count.fetch_add(1, Ordering::SeqCst);
                bail!("cancelled");
            }
            _ = tokio::time::sleep(Duration::from_millis(delay)) => {
                Ok((task, worker_id.to_string()))
            }
        }
    }
}

#[tokio::test]
async fn asymmetric_rtx_plus_weak_laptop_collaborate_and_rescue_straggler() {
    // Fast RTX PC: 25ms/frame. Weak Laptop: 320ms/frame (12.8x slower!).
    // 16 frames total:
    // - Fast PC alone would take ~16 * 25 = 400ms.
    // - Naive 8+8 split would take 8 * 320 = 2560ms (6.4x SLOWER!).
    // - Dynamic work-stealing WITHOUT rescue could stall up to +300ms on the final frame.
    // - With Holy Render's Adaptive Work-Stealing + Speculative Straggler Rescue:
    //   weak laptop finishes 1 real frame during the run, AND its final tail frame gets rescued by fast_pc!
    let cancelled = Arc::new(AtomicUsize::new(0));
    let exec = Arc::new(AsymmetricSimExecutor {
        fast_delay_ms: 25,
        slow_delay_ms: 320,
        cancelled_count: Arc::clone(&cancelled),
    });

    let workers = vec![
        WorkerDescriptor {
            id: "fast_pc".into(),
            name: "RTX-4070-SUPER".into(),
            role: "host".into(),
            compute_score: 1600,
        },
        WorkerDescriptor {
            id: "weak_laptop".into(),
            name: "Friend-Laptop".into(),
            role: "local".into(),
            compute_score: 120,
        },
    ];

    let tasks: Vec<usize> = (0..18).collect();
    let cfg = SchedulerConfig {
        enable_speculative_rescue: true,
        rescue_threshold_ratio: 1.2,
        rescue_tick_ms: 15,
        ..Default::default()
    };

    let report = run_collaborative_schedule(tasks, workers, exec, cfg, None)
        .await
        .expect("schedule must succeed");

    assert_eq!(report.outcomes.len(), 18);
    for (idx, (val, _)) in &report.outcomes {
        assert_eq!(idx, val);
    }

    let fast_done = report.tasks_by_worker.get("fast_pc").copied().unwrap_or(0);
    let slow_done = report
        .tasks_by_worker
        .get("weak_laptop")
        .copied()
        .unwrap_or(0);

    assert!(
        fast_done >= 14,
        "fast PC should do the heavy lifting, got {fast_done}"
    );
    assert!(
        slow_done >= 1,
        "weak laptop should genuinely contribute at least 1 task, got {slow_done}"
    );
    assert_eq!(fast_done + slow_done, 18);
    assert!(
        report.straggler_rescues >= 1,
        "speculative straggler rescue must trigger on the weak laptop's tail task"
    );
    assert!(
        cancelled.load(Ordering::SeqCst) >= 1,
        "slow duplicate must be actively cancelled once fast PC wins the rescued task"
    );
    // Total wall clock should be nowhere near naive split (2560ms) or unrescued stall (~700ms)
    assert!(
        report.elapsed_ms < 620,
        "collaborative run took {}ms — straggler rescue should keep tail bounded!",
        report.elapsed_ms
    );
}

struct FailoverExecutor {
    flaky_calls: AtomicUsize,
}

#[async_trait]
impl TaskExecutor<usize, usize> for FailoverExecutor {
    async fn execute(
        &self,
        worker_id: &str,
        _task_index: usize,
        _attempt_id: u64,
        task: usize,
        _cancel_rx: oneshot::Receiver<()>,
    ) -> Result<usize> {
        if worker_id == "flaky_host" {
            let n = self.flaky_calls.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(10)).await;
            if n < 2 {
                return Ok(task * 10);
            }
            bail!("simulated remote host disconnect");
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
        Ok(task * 10)
    }
}

#[tokio::test]
async fn live_worker_disconnect_triggers_automatic_failover_and_completes_job() {
    let exec = Arc::new(FailoverExecutor {
        flaky_calls: AtomicUsize::new(0),
    });
    let workers = vec![
        WorkerDescriptor {
            id: "flaky_host".into(),
            name: "Flaky-Host".into(),
            role: "host".into(),
            compute_score: 1200,
        },
        WorkerDescriptor {
            id: "steady_laptop".into(),
            name: "Steady-Laptop".into(),
            role: "local".into(),
            compute_score: 200,
        },
    ];

    let report = run_collaborative_schedule(
        (0..10).collect(),
        workers,
        exec,
        SchedulerConfig::default(),
        None,
    )
    .await
    .expect("job must survive flaky host disconnect via failover");

    assert_eq!(report.outcomes.len(), 10);
    for (idx, val) in &report.outcomes {
        assert_eq!(*val, idx * 10);
    }
    assert!(report.retries >= 1, "failed tasks should have been retried");
}
