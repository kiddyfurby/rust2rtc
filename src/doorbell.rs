use crate::config::DoorbellConfig;
use crate::sip::SipManager;
use anyhow::Result;
use serde::Serialize;
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;
use tracing::{info, warn};

const PAIR_CORRELATION_WINDOW: Duration = Duration::from_secs(10);
const RE_ARM_WINDOW: Duration = Duration::from_secs(5);
const MAX_BENCH_SAMPLES: usize = 50;

#[derive(Debug, Clone, Serialize)]
pub struct DoorbellBenchSample {
    pub timestamp_utc: String,
    pub stream: String,
    pub winner: String,
    pub loser: String,
    pub delta_ms: u64,
}

#[derive(Default)]
struct StreamDoorbellState {
    last_triggered_at: Option<Instant>,
    pending_first: Option<(&'static str, Instant)>,
    last_bench_at: Option<Instant>,
    baichuan_wins: u64,
    ha_ws_wins: u64,
    samples: VecDeque<DoorbellBenchSample>,
}

/// Coordinates doorbell button triggers from multiple detectors (Home Assistant WS
/// `binary_sensor.*_visitor` and native Reolink Baichuan TCP 9000 push events),
/// debounces duplicate calls, and benchmarks detector latency side-by-side.
pub struct DoorbellCoordinator {
    sip_manager: Arc<SipManager>,
    doorbells: HashMap<String, DoorbellConfig>,
    state: Mutex<HashMap<String, StreamDoorbellState>>,
}

impl DoorbellCoordinator {
    pub fn new(sip_manager: Arc<SipManager>, doorbells: HashMap<String, DoorbellConfig>) -> Self {
        Self {
            sip_manager,
            doorbells,
            state: Mutex::new(HashMap::new()),
        }
    }

    /// Record a button press detection from `source` (`"baichuan"` or `"ha_ws"`).
    /// Returns `true` if this press initiated a SIP doorbell call, or `false` if
    /// debounced by `cooldown_seconds`. Latency between paired detections from both
    /// sources is always recorded regardless of cooldown.
    pub async fn on_press(&self, stream_name: &str, source: &'static str, cfg: &DoorbellConfig) -> bool {
        let now = Instant::now();
        let cooldown_dur = Duration::from_secs(cfg.cooldown_seconds);
        let mut cooldown_left: Option<u64> = None;

        {
            let mut map = self.state.lock().await;
            let entry = map.entry(stream_name.to_string()).or_default();

            if let Some((first_src, first_at)) = entry.pending_first {
                let elapsed = now.duration_since(first_at);
                if elapsed <= PAIR_CORRELATION_WINDOW && first_src != source {
                    let delta_ms = elapsed.as_millis() as u64;
                    if first_src == "baichuan" {
                        entry.baichuan_wins += 1;
                    } else if first_src == "ha_ws" {
                        entry.ha_ws_wins += 1;
                    }
                    let sample = DoorbellBenchSample {
                        timestamp_utc: chrono::Utc::now().to_rfc3339(),
                        stream: stream_name.to_string(),
                        winner: first_src.to_string(),
                        loser: source.to_string(),
                        delta_ms,
                    };
                    if entry.samples.len() >= MAX_BENCH_SAMPLES {
                        entry.samples.pop_front();
                    }
                    entry.samples.push_back(sample);
                    entry.pending_first = None;
                    entry.last_bench_at = Some(now);
                    info!(
                        stream = %stream_name,
                        winner = first_src,
                        loser = source,
                        delta_ms = delta_ms,
                        baichuan_wins = entry.baichuan_wins,
                        ha_ws_wins = entry.ha_ws_wins,
                        "Doorbell trigger benchmark"
                    );
                } else if elapsed > PAIR_CORRELATION_WINDOW {
                    entry.pending_first = Some((source, now));
                }
            } else if entry
                .last_bench_at
                .is_none_or(|t| now.duration_since(t) >= RE_ARM_WINDOW)
            {
                entry.pending_first = Some((source, now));
            }

            if let Some(last_time) = entry.last_triggered_at {
                let since = now.duration_since(last_time);
                if since < cooldown_dur {
                    cooldown_left = Some((cooldown_dur - since).as_secs());
                } else {
                    entry.last_triggered_at = Some(now);
                }
            } else {
                entry.last_triggered_at = Some(now);
            }
        }

        if let Some(left_sec) = cooldown_left {
            info!(
                stream = %stream_name,
                source = source,
                cooldown_left_sec = left_sec,
                "Doorbell trigger ignored due to active cooldown"
            );
            return false;
        }

        info!(
            stream = %stream_name,
            source = source,
            targets = ?cfg.sip_targets,
            conference = cfg.conference,
            preview_timeout_secs = cfg.preview_timeout_secs,
            "Doorbell button pressed! Initiating intercom call"
        );

        let sip = Arc::clone(&self.sip_manager);
        let stream = stream_name.to_string();
        let doorbell_cfg = cfg.clone();
        tokio::spawn(async move {
            if let Err(e) = sip.trigger_doorbell_call(&stream, &doorbell_cfg).await {
                warn!(stream = %stream, source = source, "Error during doorbell call trigger: {}", e);
            }
        });

        true
    }

    /// Manually initiate the configured doorbell conference/parallel call for a stream.
    pub async fn manual_ring(&self, stream_name: &str) -> Result<()> {
        let cfg = self
            .doorbells
            .get(stream_name)
            .ok_or_else(|| anyhow::anyhow!("No doorbell configured for stream '{}'", stream_name))?;
        self.sip_manager.trigger_doorbell_call(stream_name, cfg).await
    }

    /// Return accumulated trigger latency benchmark statistics for `/api/doorbell/benchmark`.
    pub async fn benchmark_snapshot(&self) -> serde_json::Value {
        let map = self.state.lock().await;
        let mut streams = serde_json::Map::new();
        for (name, st) in map.iter() {
            let deltas: Vec<u64> = st.samples.iter().map(|s| s.delta_ms).collect();
            let min_ms = deltas.iter().copied().min();
            let max_ms = deltas.iter().copied().max();
            let avg_ms = if deltas.is_empty() {
                None
            } else {
                Some(deltas.iter().sum::<u64>() / deltas.len() as u64)
            };
            let samples: Vec<&DoorbellBenchSample> = st.samples.iter().collect();
            streams.insert(
                name.clone(),
                serde_json::json!({
                    "baichuan_wins": st.baichuan_wins,
                    "ha_ws_wins": st.ha_ws_wins,
                    "paired_events": deltas.len(),
                    "delta_ms_min": min_ms,
                    "delta_ms_avg": avg_ms,
                    "delta_ms_max": max_ms,
                    "recent_samples": samples,
                }),
            );
        }
        serde_json::json!({ "doorbells": streams })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ffmpeg::FfmpegManager;
    use crate::streams::StreamManager;

    #[tokio::test]
    async fn benchmark_records_faster_source_and_deduplicates_cooldown() {
        let stream_mgr = Arc::new(StreamManager::new());
        let ffmpeg_mgr = Arc::new(FfmpegManager::new("ffmpeg".into(), "".into(), None, HashMap::new()));
        let sip = Arc::new(SipManager::new(stream_mgr, ffmpeg_mgr, 8554));

        let mut doorbells = HashMap::new();
        let cfg = DoorbellConfig {
            entity: "binary_sensor.doorbell_visitor".to_string(),
            baichuan: Some("baichuan://admin:pw@127.0.0.1:9000".to_string()),
            sip_targets: vec!["105".to_string()],
            ha_destination: None,
            conference: true,
            preview_timeout_secs: 30,
            cooldown_seconds: 15,
        };
        doorbells.insert("doorbell".to_string(), cfg.clone());

        let coord = DoorbellCoordinator::new(sip, doorbells);

        assert!(coord.on_press("doorbell", "baichuan", &cfg).await);
        tokio::time::sleep(Duration::from_millis(25)).await;
        // Second source within cooldown must NOT place a duplicate call, but MUST record delta
        assert!(!coord.on_press("doorbell", "ha_ws", &cfg).await);

        let snap = coord.benchmark_snapshot().await;
        let db = &snap["doorbells"]["doorbell"];
        assert_eq!(db["baichuan_wins"], 1);
        assert_eq!(db["ha_ws_wins"], 0);
        assert_eq!(db["paired_events"], 1);
        assert!(db["delta_ms_min"].as_u64().unwrap() >= 20);
    }
}
