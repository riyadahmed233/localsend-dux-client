use crate::{
    desktop::{self, Desktop, Notice},
    storage::{Downloads, filename},
};
use anyhow::{Context, Result, bail, ensure};
use localsend::http::server::{
    ServerHandle,
    common::save::FileUploadTarget,
    v2::{PrepareUploadDecisionV2, ServerEventV2, SessionEndReasonV2},
};
use localsend::model::transfer::FileDto;
use std::{
    collections::HashMap,
    fs::File,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    sync::{mpsc, oneshot, watch},
    task::{Id, JoinSet},
    time::{Instant, timeout_at},
};

const OFFER_TIME: Duration = Duration::from_secs(25);
const IDLE_TIME: Duration = Duration::from_secs(90);
const CANCEL: &[&str] = &["cancel", "Cancel"];

struct Offer {
    id: String,
    sender: String,
    files: HashMap<String, FileDto>,
    bytes: u64,
    decision: oneshot::Sender<PrepareUploadDecisionV2>,
    notice: Notice,
    expires: Instant,
}

struct Transfer {
    id: String,
    sender: String,
    count: usize,
    total: u64,
    saved: Vec<PathBuf>,
    saved_bytes: u64,
    downloads: Downloads,
    notice: Notice,
    ended: Option<SessionEndReasonV2>,
    cancelled: bool,
    rebind: bool,
    progress: HashMap<Id, (Arc<AtomicU64>, FileDto)>,
    jobs: JoinSet<Result<File>>,
    last_bytes: u64,
    last_activity: Instant,
    last_progress: Option<i32>,
    notice_open: bool,
    error: Option<String>,
}

impl Transfer {
    async fn start(mut offer: Offer, downloads: Downloads) -> Option<Self> {
        if offer.decision.send(PrepareUploadDecisionV2::Accept(offer.files.keys().cloned().collect())).is_err() {
            offer.notice.close().await;
            return None;
        }
        Some(Self {
            id: offer.id,
            sender: offer.sender,
            count: offer.files.len(),
            total: offer.bytes,
            saved: Vec::new(),
            saved_bytes: 0,
            downloads,
            notice: offer.notice,
            ended: None,
            cancelled: false,
            rebind: false,
            progress: HashMap::new(),
            jobs: JoinSet::new(),
            last_bytes: 0,
            last_activity: Instant::now(),
            last_progress: Some(0),
            notice_open: true,
            error: None,
        })
    }

    fn upload(&mut self, file: FileDto, target: oneshot::Sender<FileUploadTarget>) {
        if self.ended.is_some() {
            return;
        }
        let staged = match self.downloads.stage() {
            Ok(staged) => staged,
            Err(err) => {
                self.error = Some(format!("{err:#}"));
                return;
            }
        };
        self.last_activity = Instant::now();
        let progress = Arc::new(AtomicU64::new(0));
        // Keep the FD alive until upstream releases it even if the session is dropped.
        let worker = tokio::spawn(receive(staged, target, progress.clone()));
        let job = self.jobs.spawn(async move { worker.await? });
        self.progress.insert(job.id(), (progress, file));
    }

    fn complete(&mut self, id: Id, result: Result<File>) {
        let Some((_, file)) = self.progress.remove(&id) else { return };
        if self.cancelled {
            return;
        }
        let result = result.and_then(|staged| self.downloads.publish(&staged, &file.file_name).context("Saving in Downloads"));
        match result {
            Ok(path) => {
                self.saved_bytes += file.size;
                self.saved.push(path);
            }
            Err(err) => self.error = Some(format!("{err:#}")),
        }
        self.last_activity = Instant::now();
    }

    async fn progress(&mut self) -> bool {
        let bytes = self.progress.values().fold(self.saved_bytes, |total, (written, _)| total.saturating_add(written.load(Ordering::Relaxed))).min(self.total);
        if bytes != self.last_bytes {
            self.last_bytes = bytes;
            self.last_activity = Instant::now();
        }
        if self.last_activity.elapsed() >= IDLE_TIME {
            return false;
        }
        let percent = if self.total == 0 { 0 } else { ((u128::from(bytes) * 100) / u128::from(self.total)) as i32 };
        if self.notice_open && self.last_progress != Some(percent) {
            self.last_progress = Some(percent);
            let body = format!("{} · {percent}% · {} / {}", self.sender, size(bytes), size(self.total));
            if let Err(err) = self.notice.show("Receiving files", &body, CANCEL, 0, Some(percent)).await {
                tracing::warn!("Progress notification unavailable: {err:#}");
                self.notice_open = false;
            }
        }
        true
    }
}

async fn receive(file: File, target: oneshot::Sender<FileUploadTarget>, progress: Arc<AtomicU64>) -> Result<File> {
    let (result_tx, result_rx) = oneshot::channel();
    let (progress_tx, mut progress_rx) = mpsc::channel(8);
    target.send(FileUploadTarget::Path { path: Downloads::fd_path(&file), result_tx, progress_tx: Some(progress_tx) }).map_err(|_| anyhow::anyhow!("Upload already ended"))?;
    // Upstream may still be opening /proc/self/fd/N after its request is
    // cancelled. Keep the descriptor until the writer drops its progress sender.
    let (result, ()) = tokio::join!(result_rx, async {
        while let Some(bytes) = progress_rx.recv().await {
            progress.store(bytes, Ordering::Relaxed);
        }
    });
    result.context("Upload interrupted")?.map_err(anyhow::Error::msg)?;
    tokio::task::spawn_blocking(move || {
        file.sync_all().context("Syncing received file")?;
        Ok(file)
    })
    .await?
}

async fn offer_notice(desktop: &Desktop, sender: &str, files: usize, bytes: u64, verified: bool) -> Result<Notice> {
    ensure!(desktop.unlocked().await, "Session locked or unavailable");
    let mut notice = Notice::new(&desktop.bus).await?;
    let identity = if verified { "Alias is self-reported" } else { "Identity unverified" };
    notice.show("Incoming LocalSend offer", &format!("{sender} · {files} file(s) · {}\n{identity}", size(bytes)), &["accept", "Accept", "decline", "Decline"], OFFER_TIME.as_millis() as i32, None).await?;
    Ok(notice)
}

fn total_size(files: &HashMap<String, FileDto>) -> Result<u64> {
    ensure!((1..=256).contains(&files.len()), "Unsupported file count");
    files.values().try_fold(0u64, |total, file| {
        filename(&file.file_name)?;
        total.checked_add(file.size).context("Invalid total size")
    })
}

pub async fn run(home: &Path, desktop: &mut Desktop, server: &ServerHandle, mut events: mpsc::Receiver<ServerEventV2>, tray_cancel: &mut mpsc::Receiver<()>, refresh: &watch::Sender<()>, shutdown: &mut tokio::signal::unix::Signal) -> Result<bool> {
    let mut offer: Option<Offer> = None;
    let mut transfer: Option<Transfer> = None;
    let mut ticks = tokio::time::interval(Duration::from_secs(1));
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        let receiving = transfer.is_some();
        let (jobs, active_notice) = match transfer.as_mut() {
            Some(active) => ((!active.jobs.is_empty()).then_some(&mut active.jobs), (active.notice_open && !active.cancelled).then_some(&mut active.notice)),
            None => (None, None),
        };
        tokio::select! {
            _ = shutdown.recv() => {
                decline(&mut offer).await;
                if let Some(active) = transfer.as_mut() { active.notice.close().await; }
                return Ok(false);
            }
            transition = desktop.transition() => {
                let resumed = transition?;
                decline(&mut offer).await;
                if resumed {
                    refresh.send_replace(());
                } else if desktop.sleeping && let Some(active) = transfer.as_mut() {
                    cancel(server, active, "Transfer interrupted by suspend").await;
                }
            }
            Some(()) = tray_cancel.recv() => {
                decline(&mut offer).await;
                if let Some(active) = transfer.as_mut() {
                    cancel(server, active, "Cancelled on this device").await;
                }
            }
            action = async {
                let offer = offer.as_mut().unwrap();
                timeout_at(offer.expires, offer.notice.action()).await.ok().flatten()
            }, if offer.is_some() => {
                if action.as_deref() == Some("accept") {
                    let pending = offer.as_mut().unwrap();
                    if Instant::now() < pending.expires && !pending.decision.is_closed() && desktop.unlocked().await {
                        match Downloads::open(home, pending.bytes) {
                            Ok(downloads) => {
                                pending.notice.close().await;
                                let shown = pending.notice.show("Receiving files", &pending.sender, CANCEL, 0, Some(0)).await;
                                if shown.is_ok() && pending.notice.current_owner().await && desktop.unlocked().await
                                    && Instant::now() < pending.expires
                                {
                                    // Invalidate even if a full lock cycle happened during the checks.
                                    tokio::select! {
                                        biased;
                                        transition = desktop.transition() => {
                                            if transition? { refresh.send_replace(()); }
                                        }
                                        _ = std::future::ready(()) => transfer = Transfer::start(offer.take().unwrap(), downloads).await,
                                    }
                                }
                            }
                            Err(err) => finish_notice(&desktop.bus, "Cannot receive files", format!("{err:#}"), Vec::new()),
                        }
                    }
                }
                decline(&mut offer).await;
            }
            event = events.recv() => match event.context("LocalSend event channel closed")? {
                ServerEventV2::PrepareUpload { session_id, info, files, decision_tx, sender_fingerprint, .. } => {
                    if offer.is_some() || transfer.is_some() || decision_tx.is_closed() {
                        let _ = decision_tx.send(PrepareUploadDecisionV2::Decline);
                        continue;
                    }
                    let sender = desktop::display(&info.alias);
                    let expires = Instant::now() + OFFER_TIME;
                    let result = async {
                        let bytes = total_size(&files)?;
                        let notice = offer_notice(desktop, &sender, files.len(), bytes, sender_fingerprint.is_some()).await?;
                        Ok::<_, anyhow::Error>((bytes, notice))
                    }.await;
                    match result {
                        Ok((bytes, notice)) => offer = Some(Offer { id: session_id, sender, files, bytes, decision: decision_tx, notice, expires }),
                        Err(err) => {
                            let _ = decision_tx.send(PrepareUploadDecisionV2::Decline);
                            tracing::warn!("Offer declined: {err:#}");
                        }
                    }
                }
                ServerEventV2::PrepareUploadAborted { session_id } => {
                    if offer.as_ref().is_some_and(|pending| pending.id == session_id) {
                        decline(&mut offer).await;
                    }
                }
                ServerEventV2::FileUpload { session_id, file, target_tx, .. } => {
                    if let Some(active) = transfer.as_mut().filter(|active| active.id == session_id) {
                        active.upload(file, target_tx);
                    }
                }
                ServerEventV2::SessionEnd { session_id, reason } => {
                    if let Some(active) = transfer.as_mut().filter(|active| active.id == session_id) {
                        active.cancelled |= matches!(reason, SessionEndReasonV2::Cancelled);
                        active.ended = Some(reason);
                    }
                }
                ServerEventV2::ListenerFailed { error } => {
                    decline(&mut offer).await;
                    if let Some(active) = transfer.as_mut() { active.notice.close().await; }
                    bail!("LocalSend listener stopped: {error}");
                }
                _ => (),
            },
            job = async { jobs.unwrap().join_next_with_id().await }, if jobs.is_some() => {
                let (id, result) = job.context("Upload worker missing")??;
                transfer.as_mut().unwrap().complete(id, result);
            }
            action = async { active_notice.unwrap().action().await }, if active_notice.is_some() => {
                let active = transfer.as_mut().unwrap();
                match action.as_deref() {
                    Some("cancel") if active.notice.current_owner().await => cancel(server, active, "Cancelled on this device").await,
                    None => active.notice_open = false,
                    _ => (),
                }
            }
            _ = ticks.tick(), if receiving => {
                let active = transfer.as_mut().unwrap();
                if !active.cancelled && !active.progress().await {
                    cancel(server, active, "Transfer timed out").await;
                }
            }
        }
        if transfer.as_ref().is_some_and(|active| active.ended.is_some() && (active.cancelled || active.jobs.is_empty())) {
            let mut active = transfer.take().unwrap();
            active.notice.close().await;
            let body = format!("{} · saved {} of {} file(s){}", active.sender, active.saved.len(), active.count, active.error.as_ref().map(|e| format!("\n{e}")).unwrap_or_default());
            let title = if active.cancelled {
                "Transfer cancelled"
            } else if active.saved.len() == active.count {
                "Transfer complete"
            } else {
                "Transfer incomplete"
            };
            finish_notice(&desktop.bus, title, body, active.saved);
            if active.rebind || (active.cancelled && !active.jobs.is_empty()) {
                // The core revokes upload tokens on cancel but does not stop
                // bodies already in flight. Rebind to close those connections.
                return Ok(true);
            }
        }
    }
}

async fn decline(offer: &mut Option<Offer>) {
    if let Some(mut offer) = offer.take() {
        let _ = offer.decision.send(PrepareUploadDecisionV2::Decline);
        offer.notice.close().await;
    }
}

async fn cancel(server: &ServerHandle, active: &mut Transfer, reason: &str) {
    active.cancelled = true;
    active.error = Some(reason.into());
    active.ended = Some(SessionEndReasonV2::Cancelled);
    active.rebind = !server.cancel_v2_session(&active.id).await;
}

fn finish_notice(bus: &zbus::Connection, title: &'static str, body: String, paths: Vec<PathBuf>) {
    tracing::info!("{title}: {body}");
    let bus = bus.clone();
    tokio::spawn(async move {
        let result = async {
            let mut notice = Notice::new(&bus).await?;
            let actions: &[&str] = if paths.is_empty() { &[] } else { &["show", "Show in Files"] };
            notice.show(title, &body, actions, 10_000, None).await?;
            let expiry = Instant::now() + Duration::from_secs(10);
            if matches!(timeout_at(expiry, notice.action()).await, Ok(Some(action)) if action == "show") && !paths.is_empty() && notice.current_owner().await {
                desktop::show_files(&bus, &paths).await?;
            }
            notice.close().await;
            Ok::<_, anyhow::Error>(())
        }
        .await;
        if let Err(err) = result {
            tracing::warn!("Could not show transfer result: {err:#}");
        }
    });
}

fn size(bytes: u64) -> String {
    if bytes < 1024 {
        return format!("{bytes} B");
    }
    let exponent = ((63 - bytes.leading_zeros()) / 10) as usize;
    format!("{:.1} {}", bytes as f64 / (1u64 << (exponent * 10)) as f64, ["B", "KiB", "MiB", "GiB", "TiB", "PiB", "EiB"][exponent])
}
