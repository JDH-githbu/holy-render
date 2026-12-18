use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{bail, Result};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, oneshot};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerDescriptor {
    pub id: String,
    pub name: String,
    /// "host" or "local"
    pub role: String,
    pub compute_score: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskCompletionSummary {
    pub task_index: usize,
    pub worker_id: String,
    pub worker_name: String,
    pub worker_role: String,
    pub elapsed_ms: u64,
    pub was_rescued: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScheduleReport<O> {
    pub outcomes: Vec<(usize, O)>,
    pub summaries: Vec<TaskCompletionSummary>,
    pub tasks_by_worker: HashMap<String, usize>,
    pub straggler_rescues: usize,
    pub retries: usize,
    pub elapsed_ms: u64,
}

#[derive(Debug, Clone)]
pub enum SchedulerEvent {
    TaskAssigned {
        task_index: usize,
        attempt_id: u64,
        worker_id: String,
        worker_name: String,
        worker_role: String,
        is_rescue: bool,
    },
    TaskCompleted {
        task_index: usize,
        worker_id: String,
        worker_name: String,
        worker_role: String,
        elapsed_ms: u64,
        completed_count: usize,
        total_tasks: usize,
        was_rescued: bool,
    },
    TaskFailed {
        task_index: usize,
        worker_id: String,
        error: String,
        will_retry: bool,
    },
    StragglerRescued {
        task_index: usize,
        slow_worker_id: String,
        fast_worker_id: String,
    },
}

#[async_trait]
pub trait TaskExecutor<T, O>: Send + Sync
where
    T: Clone + Send + Sync + 'static,
    O: Send + 'static,
{
    async fn execute(
        &self,
        worker_id: &str,
        task_index: usize,
        attempt_id: u64,
        task: T,
        cancel_rx: oneshot::Receiver<()>,
    ) -> Result<O>;
}

struct RunningAttempt {
    worker_id: String,
    started_at: Instant,
    is_rescue: bool,
    cancel_tx: Option<oneshot::Sender<()>>,
    join_handle: tokio::task::JoinHandle<()>,
}

struct WorkerState {
    desc: WorkerDescriptor,
    busy: Option<(usize, u64)>,
    ema_task_ms: Option<f64>,
    completed_count: usize,
    consecutive_failures: usize,
    dead: bool,
}

impl WorkerState {
    /// Estimate duration for one task on this worker using EMA if available,
    /// otherwise inversely proportional to `compute_score` relative to cluster baseline.
    fn estimate_task_ms(&self, fastest_observed_ms: f64, max_score: u32) -> f64 {
        if let Some(ema) = self.ema_task_ms {
            return ema.max(1.0);
        }
        let ratio = (max_score.max(1) as f64) / (self.desc.compute_score.max(1) as f64);
        (fastest_observed_ms * ratio).max(1.0)
    }
}

enum WorkerMsg<O> {
    Done {
        worker_id: String,
        task_index: usize,
        attempt_id: u64,
        elapsed_ms: u64,
        result: Result<O>,
    },
}

#[derive(Debug, Clone)]
pub struct SchedulerConfig {
    pub max_task_retries: usize,
    pub max_worker_consecutive_failures: usize,
    pub enable_speculative_rescue: bool,
    pub rescue_threshold_ratio: f64,
    pub rescue_tick_ms: u64,
}

impl Default for SchedulerConfig {
    fn default() -> Self {
        Self {
            max_task_retries: 3,
            max_worker_consecutive_failures: 3,
            enable_speculative_rescue: true,
            rescue_threshold_ratio: 1.25,
            rescue_tick_ms: 40,
        }
    }
}

/// Run collaborative adaptive work-stealing + Speculative Straggler Rescue across N heterogeneous workers.
pub async fn run_collaborative_schedule<T, O, E>(
    tasks: Vec<T>,
    workers: Vec<WorkerDescriptor>,
    executor: Arc<E>,
    config: SchedulerConfig,
    event_tx: Option<mpsc::UnboundedSender<SchedulerEvent>>,
) -> Result<ScheduleReport<O>>
where
    T: Clone + Send + Sync + 'static,
    O: Send + 'static,
    E: TaskExecutor<T, O> + 'static,
{
    let t_start = Instant::now();
    if tasks.is_empty() {
        return Ok(ScheduleReport {
            outcomes: Vec::new(),
            summaries: Vec::new(),
            tasks_by_worker: HashMap::new(),
            straggler_rescues: 0,
            retries: 0,
            elapsed_ms: 0,
        });
    }
    if workers.is_empty() {
        bail!("Cannot schedule render job with 0 workers");
    }

    let total_tasks = tasks.len();
    let max_score = workers.iter().map(|w| w.compute_score).max().unwrap_or(100);

    // Order workers strongest first so fast GPU hosts pick up tasks immediately
    let mut sorted_workers = workers;
    sorted_workers.sort_by_key(|worker| std::cmp::Reverse(worker.compute_score));
    let worker_order: Vec<String> = sorted_workers.iter().map(|w| w.id.clone()).collect();

    let mut worker_states: HashMap<String, WorkerState> = sorted_workers
        .into_iter()
        .map(|desc| {
            (
                desc.id.clone(),
                WorkerState {
                    desc,
                    busy: None,
                    ema_task_ms: None,
                    completed_count: 0,
                    consecutive_failures: 0,
                    dead: false,
                },
            )
        })
        .collect();

    if worker_states.len() != worker_order.len() {
        bail!("Each worker must have a unique ID");
    }

    let mut pending: VecDeque<usize> = (0..total_tasks).collect();
    let mut in_flight: HashMap<(usize, u64), RunningAttempt> = HashMap::new();
    let mut cancelled_handles: Vec<tokio::task::JoinHandle<()>> = Vec::new();
    let mut completed: HashMap<usize, O> = HashMap::new();
    let mut summaries: Vec<TaskCompletionSummary> = Vec::with_capacity(total_tasks);
    let mut task_failures: HashMap<usize, usize> = HashMap::new();
    let mut next_attempt_id = 1u64;
    let mut straggler_rescues = 0usize;
    let mut total_retries = 0usize;

    let (msg_tx, mut msg_rx) = mpsc::unbounded_channel::<WorkerMsg<O>>();
    let mut rescue_interval =
        tokio::time::interval(Duration::from_millis(config.rescue_tick_ms.max(10)));
    rescue_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        // Compute fastest observed EMA task time (fallback 100ms until first task finishes)
        let fastest_ema = worker_states
            .values()
            .filter_map(|w| w.ema_task_ms)
            .fold(f64::INFINITY, f64::min);
        let baseline_fast_ms = if fastest_ema.is_finite() {
            fastest_ema.max(1.0)
        } else {
            100.0
        };

        // 1. Dispatch pending tasks to all idle alive workers (strongest first)
        for wid in &worker_order {
            let can_take = worker_states
                .get(wid)
                .map(|w| !w.dead && w.busy.is_none())
                .unwrap_or(false);
            if !can_take {
                continue;
            }

            if let Some(task_idx) = pending.pop_front() {
                let attempt_id = next_attempt_id;
                next_attempt_id += 1;

                let (cancel_tx, cancel_rx) = oneshot::channel();
                let wstate = worker_states.get_mut(wid).unwrap();
                wstate.busy = Some((task_idx, attempt_id));
                let wname = wstate.desc.name.clone();
                let wrole = wstate.desc.role.clone();

                let exec = Arc::clone(&executor);
                let task_clone = tasks[task_idx].clone();
                let wid_clone = wid.clone();
                let tx_clone = msg_tx.clone();
                let join_handle = tokio::spawn(async move {
                    let t0 = Instant::now();
                    let result = exec
                        .execute(&wid_clone, task_idx, attempt_id, task_clone, cancel_rx)
                        .await;
                    let _ = tx_clone.send(WorkerMsg::Done {
                        worker_id: wid_clone,
                        task_index: task_idx,
                        attempt_id,
                        elapsed_ms: t0.elapsed().as_millis() as u64,
                        result,
                    });
                });

                in_flight.insert(
                    (task_idx, attempt_id),
                    RunningAttempt {
                        worker_id: wid.clone(),
                        started_at: Instant::now(),
                        is_rescue: false,
                        cancel_tx: Some(cancel_tx),
                        join_handle,
                    },
                );

                if let Some(ref tx) = event_tx {
                    let _ = tx.send(SchedulerEvent::TaskAssigned {
                        task_index: task_idx,
                        attempt_id,
                        worker_id: wid.clone(),
                        worker_name: wname,
                        worker_role: wrole,
                        is_rescue: false,
                    });
                }
            }
        }

        // 2. Speculative Straggler Rescue when pending queue is empty
        if config.enable_speculative_rescue && pending.is_empty() && completed.len() < total_tasks {
            for wid in &worker_order {
                let Some(idle_w) = worker_states.get(wid) else {
                    continue;
                };
                if idle_w.dead || idle_w.busy.is_some() {
                    continue;
                }
                let idle_est_ms = idle_w.estimate_task_ms(baseline_fast_ms, max_score);

                // Find slowest straggler task with only 1 active attempt
                let mut best_candidate: Option<(usize, String, f64)> = None;
                let mut counts_per_task: HashMap<usize, usize> = HashMap::new();
                for (t_idx, _) in in_flight.keys() {
                    *counts_per_task.entry(*t_idx).or_insert(0) += 1;
                }

                for ((t_idx, _), attempt) in &in_flight {
                    if completed.contains_key(t_idx) {
                        continue;
                    }
                    if counts_per_task.get(t_idx).copied().unwrap_or(0) >= 2 {
                        continue;
                    }
                    if attempt.worker_id == *wid {
                        continue;
                    }
                    let slow_w = match worker_states.get(&attempt.worker_id) {
                        Some(w) => w,
                        None => continue,
                    };
                    let elapsed_ms = attempt.started_at.elapsed().as_millis() as f64;
                    let slow_est_total = slow_w.estimate_task_ms(baseline_fast_ms, max_score);
                    let remaining_est = (slow_est_total - elapsed_ms).max(slow_est_total * 0.25);

                    let clearly_slower = remaining_est
                        > idle_est_ms * config.rescue_threshold_ratio
                        || (elapsed_ms > idle_est_ms * 1.5
                            && slow_w.desc.compute_score < idle_w.desc.compute_score);

                    if clearly_slower {
                        match &best_candidate {
                            Some((_, _, best_rem)) if *best_rem >= remaining_est => {}
                            _ => {
                                best_candidate =
                                    Some((*t_idx, attempt.worker_id.clone(), remaining_est));
                            }
                        }
                    }
                }

                if let Some((task_idx, slow_wid, _)) = best_candidate {
                    let attempt_id = next_attempt_id;
                    next_attempt_id += 1;
                    straggler_rescues += 1;

                    let (cancel_tx, cancel_rx) = oneshot::channel();
                    let wstate = worker_states.get_mut(wid).unwrap();
                    wstate.busy = Some((task_idx, attempt_id));
                    let wname = wstate.desc.name.clone();
                    let wrole = wstate.desc.role.clone();

                    let exec = Arc::clone(&executor);
                    let task_clone = tasks[task_idx].clone();
                    let wid_clone = wid.clone();
                    let tx_clone = msg_tx.clone();
                    let join_handle = tokio::spawn(async move {
                        let t0 = Instant::now();
                        let result = exec
                            .execute(&wid_clone, task_idx, attempt_id, task_clone, cancel_rx)
                            .await;
                        let _ = tx_clone.send(WorkerMsg::Done {
                            worker_id: wid_clone,
                            task_index: task_idx,
                            attempt_id,
                            elapsed_ms: t0.elapsed().as_millis() as u64,
                            result,
                        });
                    });

                    in_flight.insert(
                        (task_idx, attempt_id),
                        RunningAttempt {
                            worker_id: wid.clone(),
                            started_at: Instant::now(),
                            is_rescue: true,
                            cancel_tx: Some(cancel_tx),
                            join_handle,
                        },
                    );

                    if let Some(ref tx) = event_tx {
                        let _ = tx.send(SchedulerEvent::StragglerRescued {
                            task_index: task_idx,
                            slow_worker_id: slow_wid,
                            fast_worker_id: wid.clone(),
                        });
                        let _ = tx.send(SchedulerEvent::TaskAssigned {
                            task_index: task_idx,
                            attempt_id,
                            worker_id: wid.clone(),
                            worker_name: wname,
                            worker_role: wrole,
                            is_rescue: true,
                        });
                    }
                }
            }
        }

        if completed.len() == total_tasks {
            // Cancel any leftover duplicate attempts and wait briefly for clean child-process teardown
            for (_, mut att) in in_flight.drain() {
                if let Some(tx) = att.cancel_tx.take() {
                    let _ = tx.send(());
                }
                cancelled_handles.push(att.join_handle);
            }
            let _ = tokio::time::timeout(
                Duration::from_millis(500),
                futures_util::future::join_all(cancelled_handles.drain(..)),
            )
            .await;
            break;
        }

        // Verify at least one worker is alive or in-flight
        let alive_workers = worker_states.values().filter(|w| !w.dead).count();
        if alive_workers == 0 && in_flight.is_empty() {
            bail!(
                "All workers failed before completing render job ({}/{total_tasks} completed)",
                completed.len()
            );
        }

        tokio::select! {
            Some(msg) = msg_rx.recv() => {
                let WorkerMsg::Done {
                    worker_id,
                    task_index,
                    attempt_id,
                    elapsed_ms,
                    result,
                } = msg;

                let finished_attempt = in_flight.remove(&(task_index, attempt_id));
                let was_rescue = finished_attempt.as_ref().map(|a| a.is_rescue).unwrap_or(false);

                if let Some(w) = worker_states.get_mut(&worker_id) {
                    if w.busy == Some((task_index, attempt_id)) {
                        w.busy = None;
                    }
                }

                match result {
                    Ok(outcome) => {
                        let (wname, wrole) = if let Some(w) = worker_states.get_mut(&worker_id) {
                            w.consecutive_failures = 0;
                            let sample = (elapsed_ms as f64).max(1.0);
                            w.ema_task_ms = Some(match w.ema_task_ms {
                                Some(prev) => prev * 0.65 + sample * 0.35,
                                None => sample,
                            });
                            (w.desc.name.clone(), w.desc.role.clone())
                        } else {
                            (worker_id.clone(), "unknown".to_string())
                        };

                        if let std::collections::hash_map::Entry::Vacant(e) = completed.entry(task_index) {
                            e.insert(outcome);
                            if let Some(w) = worker_states.get_mut(&worker_id) {
                                w.completed_count += 1;
                            }
                            summaries.push(TaskCompletionSummary {
                                task_index,
                                worker_id: worker_id.clone(),
                                worker_name: wname.clone(),
                                worker_role: wrole.clone(),
                                elapsed_ms,
                                was_rescued: was_rescue,
                            });

                            // Cancel any slower duplicate attempt(s) for this same task
                            let dup_keys: Vec<(usize, u64)> = in_flight
                                .keys()
                                .filter(|(ti, _)| *ti == task_index)
                                .copied()
                                .collect();
                            for k in dup_keys {
                                if let Some(mut dup) = in_flight.remove(&k) {
                                    if let Some(tx) = dup.cancel_tx.take() {
                                        let _ = tx.send(());
                                    }
                                    cancelled_handles.push(dup.join_handle);
                                    if let Some(w) = worker_states.get_mut(&dup.worker_id) {
                                        if w.busy == Some(k) {
                                            w.busy = None;
                                        }
                                    }
                                }
                            }

                            if let Some(ref tx) = event_tx {
                                let _ = tx.send(SchedulerEvent::TaskCompleted {
                                    task_index,
                                    worker_id,
                                    worker_name: wname,
                                    worker_role: wrole,
                                    elapsed_ms,
                                    completed_count: completed.len(),
                                    total_tasks,
                                    was_rescued: was_rescue,
                                });
                            }
                        }
                    }
                    Err(err) => {
                        // Ignore errors from already-completed (cancelled duplicate) tasks
                        if completed.contains_key(&task_index) {
                            continue;
                        }

                        let other_alive = worker_states
                            .values()
                            .filter(|ow| ow.desc.id != worker_id && !ow.dead)
                            .count();
                        if let Some(w) = worker_states.get_mut(&worker_id) {
                            w.consecutive_failures += 1;
                            if w.consecutive_failures >= config.max_worker_consecutive_failures
                                && other_alive > 0
                            {
                                w.dead = true;
                            }
                        }

                        let has_other_attempt = in_flight.keys().any(|(ti, _)| *ti == task_index);
                        let fail_count = task_failures.entry(task_index).or_insert(0);
                        *fail_count += 1;
                        let will_retry = !has_other_attempt && *fail_count <= config.max_task_retries;

                        if let Some(ref tx) = event_tx {
                            let _ = tx.send(SchedulerEvent::TaskFailed {
                                task_index,
                                worker_id: worker_id.clone(),
                                error: err.to_string(),
                                will_retry,
                            });
                        }

                        if will_retry {
                            total_retries += 1;
                            pending.push_front(task_index);
                        } else if !has_other_attempt {
                            bail!(
                                "Task #{task_index} failed after {} attempts (last error on {worker_id}: {err})",
                                *fail_count
                            );
                        }
                    }
                }
            }
            _ = rescue_interval.tick() => {
                // Re-evaluate speculative straggler rescue on timer tick
            }
        }
    }

    let mut outcomes: Vec<(usize, O)> = completed.into_iter().collect();
    outcomes.sort_by_key(|(idx, _)| *idx);
    summaries.sort_by_key(|s| s.task_index);

    let tasks_by_worker = worker_states
        .into_values()
        .map(|w| (w.desc.id, w.completed_count))
        .collect();

    Ok(ScheduleReport {
        outcomes,
        summaries,
        tasks_by_worker,
        straggler_rescues,
        retries: total_retries,
        elapsed_ms: t_start.elapsed().as_millis() as u64,
    })
}
