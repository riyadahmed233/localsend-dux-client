mod desktop;
mod receiver;
mod storage;

use anyhow::{Context, Result, bail};
use futures_util::StreamExt;
use localsend::discovery::{self, DEFAULT_DISCOVERY_TIMEOUT, DeviceIdentity, DiscoveryConfig};
use localsend::http::server::{self, ServerConfigV2, TlsConfig};
use localsend::http::state::ClientInfo;
use localsend::model::discovery::{DeviceType, PROTOCOL_VERSION_V2, ProtocolType};
use localsend::multicast::{DEFAULT_MULTICAST_GROUP, DEFAULT_MULTICAST_GROUP_V6, DEFAULT_PORT, MulticastDevice};
use std::{env, path::PathBuf, time::Duration};
use tokio::sync::{mpsc, oneshot, watch};

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt().with_writer(std::io::stderr).init();
    let home = PathBuf::from(env::var_os("HOME").context("HOME is unset")?);
    let state = env::var_os("STATE_DIRECTORY").map(PathBuf::from).unwrap_or_else(|| env::var_os("XDG_STATE_HOME").map(PathBuf::from).unwrap_or_else(|| home.join(".local/state")).join("localsend-native"));
    std::fs::create_dir_all(state.parent().context("Invalid state directory")?)?;
    let (identity, fingerprint) = storage::identity(&state)?;
    let alias = env::var("LOCALSEND_ALIAS").unwrap_or_else(|_| "Riyad PC".into());
    anyhow::ensure!(!alias.trim().is_empty() && alias.len() <= 128 && !alias.chars().any(char::is_control), "Invalid LOCALSEND_ALIAS");
    let mut desktop = tokio::time::timeout(Duration::from_secs(5), desktop::Desktop::connect()).await??;
    let (discovery_refresh, refresh) = watch::channel(());
    let mut network = tokio::spawn(watch_network(discovery_refresh.clone()));
    let mut discovery = None;
    let (cancel_tx, mut cancel_rx) = mpsc::channel(1);
    let _tray = tokio::spawn(desktop::tray(cancel_tx));
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let mut refresh = Some(refresh);
    loop {
        let (stop, stop_rx) = oneshot::channel();
        let (event_tx, events) = mpsc::channel(32);
        let server = server::start_with_port(
            DEFAULT_PORT,
            Some(TlsConfig { cert: identity.cert_pem.clone(), private_key: identity.private_key_pem.clone() }),
            ClientInfo {
                alias: alias.clone(),
                version: PROTOCOL_VERSION_V2.into(),
                device_model: Some("Linux".into()),
                device_type: Some(DeviceType::Desktop),
                token: fingerprint.clone(),
            },
            None,
            Some(ServerConfigV2 { pin: None, verify_checksums: true, event_tx }),
            Default::default(),
            stop_rx,
        )
        .await
        .context("Could not start LocalSend on TCP 53317; stop any other receiver before starting this one")?;
        let discovery = discovery.get_or_insert_with(|| tokio::spawn(advertise(alias.clone(), fingerprint.clone(), identity.clone(), refresh.take().unwrap())));
        let result = tokio::select! {
            result = receiver::run(&home, &mut desktop, &server, events, &mut cancel_rx, &discovery_refresh, &mut terminate) => result,
            result = &mut network => result?.map(|()| false),
            result = discovery => result?.map(|()| false),
        };
        drop(stop);
        server.wait_stopped().await;
        if !result? {
            return Ok(());
        }
        discovery_refresh.send_replace(());
    }
}

async fn watch_network(refresh: watch::Sender<()>) -> Result<()> {
    use rtnetlink::{MulticastGroup, new_multicast_connection};
    let (connection, _, mut messages) = new_multicast_connection(&[MulticastGroup::Link, MulticastGroup::Ipv4Ifaddr, MulticastGroup::Ipv6Ifaddr, MulticastGroup::Ipv4Route, MulticastGroup::Ipv6Route])?;
    tokio::spawn(connection);
    while messages.next().await.is_some() {
        refresh.send_replace(());
    }
    bail!("Network change monitor disconnected")
}

async fn advertise(alias: String, fingerprint: String, identity: DeviceIdentity, mut refresh: watch::Receiver<()>) -> Result<()> {
    loop {
        let (stop, stopped) = oneshot::channel();
        let (event_tx, mut events) = mpsc::channel(32);
        let handle = discovery::start(
            DiscoveryConfig {
                group: DEFAULT_MULTICAST_GROUP,
                group_v6: Some(DEFAULT_MULTICAST_GROUP_V6),
                port: DEFAULT_PORT,
                interface_filter: Default::default(),
                identity: identity.clone(),
                device: MulticastDevice {
                    alias: alias.clone(),
                    version: PROTOCOL_VERSION_V2.into(),
                    device_model: Some("Linux".into()),
                    device_type: Some(DeviceType::Desktop),
                    fingerprint: fingerprint.clone(),
                    port: DEFAULT_PORT,
                    protocol: ProtocolType::Https,
                    download: false,
                },
                timeout: DEFAULT_DISCOVERY_TIMEOUT,
                event_tx: Some(event_tx),
            },
            stopped,
        )
        .await;
        if let Some(error) = handle.multicast_error() {
            tracing::warn!("Discovery unavailable: {error:#}");
        }
        handle.announce().await;
        loop {
            tokio::select! {
                result = refresh.changed() => { result?; break; }
                event = events.recv() => match event {
                    Some(discovery::DiscoveryEvent::MulticastFailed) => break,
                    Some(_) => (),
                    None => bail!("Discovery event channel closed"),
                }
            }
        }
        drop(stop);
        handle.wait_stopped().await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        refresh.borrow_and_update();
    }
}
