use anyhow::{Context, Result, ensure};
use futures_util::StreamExt;
use ksni::TrayMethods;
use std::{env, path::PathBuf, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
    sync::mpsc,
    time::timeout,
};
use zbus::{
    Connection, MatchRule, MessageStream, Proxy,
    message::Type,
    names::OwnedUniqueName,
    zvariant::{OwnedObjectPath, OwnedValue, Value},
};

const SYSTEMD: &str = "org.freedesktop.systemd1";
const LOGIN: &str = "org.freedesktop.login1";
const NOTIFICATIONS: &str = "org.freedesktop.Notifications";
const NOTIFICATION_PATH: &str = "/org/freedesktop/Notifications";
const ICON: &str = "localsend-native-symbolic";
const RPC: Duration = Duration::from_secs(2);

pub struct Desktop {
    pub bus: Connection,
    system: Connection,
    session: OwnedObjectPath,
    locker: OwnedObjectPath,
    command_socket: PathBuf,
    locker_events: MessageStream,
    session_events: MessageStream,
    sleep_events: MessageStream,
    pub sleeping: bool,
}

impl Desktop {
    pub async fn connect() -> Result<Self> {
        let bus = Connection::session().await?;
        let system = Connection::system().await?;
        let manager = Proxy::new(&system, LOGIN, "/org/freedesktop/login1", "org.freedesktop.login1.Manager").await?;
        let user: OwnedObjectPath = manager.call("GetUserByPID", &(std::process::id(),)).await?;
        let user = Proxy::new(&system, LOGIN, user, "org.freedesktop.login1.User").await?;
        let (_, session): (String, OwnedObjectPath) = user.get_property("Display").await?;
        ensure!(session.as_str() != "/", "No graphical logind session");
        let manager = Proxy::new(&bus, SYSTEMD, "/org/freedesktop/systemd1", "org.freedesktop.systemd1.Manager").await?;
        let locker: OwnedObjectPath = manager.call("LoadUnit", &("desktop-lock.service",)).await.context("The graphical session must provide desktop-lock.service")?;
        let locker_unit = Proxy::new(&bus, SYSTEMD, locker.clone(), "org.freedesktop.systemd1.Unit").await?;
        let load_state: String = locker_unit.get_property("LoadState").await?;
        ensure!(load_state == "loaded", "desktop-lock.service is not loaded");
        let systemd_owner = owner(&bus, SYSTEMD).await?;
        let login_owner = owner(&system, LOGIN).await?;
        let locker_events = signals(&bus, systemd_owner.as_str(), locker.as_str()).await?;
        manager.call::<_, _, ()>("Subscribe", &()).await?;
        let session_events = signals(&system, login_owner.as_str(), session.as_str()).await?;
        let sleep_events = signals(&system, login_owner.as_str(), "/org/freedesktop/login1").await?;
        let command_socket = PathBuf::from(env::var_os("XDG_RUNTIME_DIR").context("XDG_RUNTIME_DIR is unset")?).join("hypr").join(env::var("HYPRLAND_INSTANCE_SIGNATURE").context("Hyprland is not available")?).join(".socket.sock");
        Ok(Self {
            bus,
            system,
            session,
            locker,
            command_socket,
            locker_events,
            session_events,
            sleep_events,
            sleeping: false,
        })
    }

    pub async fn unlocked(&self) -> bool {
        matches!(timeout(RPC, self.check_unlocked()).await, Ok(Ok(())))
    }

    async fn check_unlocked(&self) -> Result<()> {
        ensure!(!self.sleeping);
        let mut socket = UnixStream::connect(&self.command_socket).await?;
        socket.write_all(b"j/locked").await?;
        let mut reply = Vec::new();
        socket.take(1024).read_to_end(&mut reply).await?;
        ensure!(serde_json::from_slice::<serde_json::Value>(&reply)?["locked"].as_bool() == Some(false));
        // Call Properties.Get directly: an approval must never use cached lock state.
        let session = Proxy::new(&self.system, LOGIN, self.session.clone(), "org.freedesktop.DBus.Properties").await?;
        let locked: OwnedValue = session.call("Get", &("org.freedesktop.login1.Session", "LockedHint")).await?;
        let active: OwnedValue = session.call("Get", &("org.freedesktop.login1.Session", "Active")).await?;
        ensure!(!bool::try_from(locked)? && bool::try_from(active)?);
        let locker = Proxy::new(&self.bus, SYSTEMD, self.locker.clone(), "org.freedesktop.DBus.Properties").await?;
        let state: OwnedValue = locker.call("Get", &("org.freedesktop.systemd1.Unit", "ActiveState")).await?;
        ensure!(<&str>::try_from(&state)? == "inactive");
        Ok(())
    }

    // Every lock-related transition invalidates approvals, including an entire
    // lock/unlock cycle that happens between two point-in-time queries.
    pub async fn transition(&mut self) -> Result<bool> {
        loop {
            let (message, source) = tokio::select! {
                msg = self.locker_events.next() => (msg, 0),
                msg = self.session_events.next() => (msg, 1),
                msg = self.sleep_events.next() => (msg, 2),
            };
            let message = message.context("Desktop state signal stream closed")??;
            let header = message.header();
            match (source, header.member().map(|member| member.as_str())) {
                (0, Some("PropertiesChanged")) => return Ok(false),
                (1, Some("Lock" | "Unlock")) => return Ok(false),
                (1, Some("PropertiesChanged")) => {
                    let body = message.body();
                    let (_, changed, invalidated): (String, std::collections::HashMap<&str, Value<'_>>, Vec<&str>) = body.deserialize()?;
                    if ["LockedHint", "Active"].iter().any(|key| changed.contains_key(key) || invalidated.contains(key)) {
                        return Ok(false);
                    }
                }
                (2, Some("PrepareForSleep")) => {
                    self.sleeping = message.body().deserialize::<bool>()?;
                    return Ok(!self.sleeping);
                }
                _ => (),
            }
        }
    }
}

async fn signals(bus: &Connection, sender: &str, path: &str) -> Result<MessageStream> {
    let rule = MatchRule::builder().msg_type(Type::Signal).sender(sender)?.path(path)?.build().into_owned();
    Ok(MessageStream::for_match_rule(rule, bus, Some(64)).await?)
}

async fn owner(bus: &Connection, name: &str) -> Result<OwnedUniqueName> {
    Ok(zbus::fdo::DBusProxy::new(bus).await?.get_name_owner(name.try_into()?).await?)
}

pub struct Notice {
    proxy: Proxy<'static>,
    stream: MessageStream,
    owner: OwnedUniqueName,
    id: u32,
    markup: bool,
}

impl Notice {
    pub async fn new(bus: &Connection) -> Result<Self> {
        timeout(RPC, async {
            let owner = owner(bus, NOTIFICATIONS).await?;
            let proxy = Proxy::new_owned(bus.clone(), owner.clone(), NOTIFICATION_PATH, NOTIFICATIONS).await?;
            let caps: Vec<String> = proxy.call("GetCapabilities", &()).await?;
            ensure!(caps.iter().any(|cap| cap == "actions"), "Notification server does not support actions");
            let stream = signals(bus, owner.as_str(), NOTIFICATION_PATH).await?;
            Ok(Self { proxy, stream, owner, id: 0, markup: caps.iter().any(|cap| cap == "body-markup") })
        })
        .await?
    }

    pub async fn current_owner(&self) -> bool {
        matches!(timeout(RPC, owner(self.proxy.connection(), NOTIFICATIONS)).await, Ok(Ok(owner)) if owner == self.owner)
    }

    pub async fn show(&mut self, title: &str, body: &str, actions: &[&str], expiry: i32, progress: Option<i32>) -> Result<()> {
        let body = if self.markup { body.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;") } else { body.to_owned() };
        let mut hints = std::collections::HashMap::<&str, Value<'_>>::from([("desktop-entry", Value::from("localsend-native"))]);
        if let Some(value) = progress {
            hints.insert("value", Value::from(value));
            hints.insert("suppress-sound", Value::from(true));
        }
        self.id = timeout(RPC, self.proxy.call("Notify", &("LocalSend Native", self.id, ICON, title, body, actions, hints, expiry))).await??;
        ensure!(self.id != 0, "Notification server returned an invalid ID");
        Ok(())
    }

    pub async fn action(&mut self) -> Option<String> {
        while let Some(Ok(message)) = self.stream.next().await {
            let header = message.header();
            if header.interface().map(|name| name.as_str()) != Some(NOTIFICATIONS) {
                continue;
            }
            match header.member().map(|member| member.as_str()) {
                Some("ActionInvoked") => {
                    if let Ok((id, action)) = message.body().deserialize::<(u32, String)>()
                        && id == self.id
                    {
                        return Some(action);
                    }
                }
                Some("NotificationClosed") => {
                    if let Ok((id, _)) = message.body().deserialize::<(u32, u32)>()
                        && id == self.id
                    {
                        self.id = 0;
                        return None;
                    }
                }
                _ => (),
            }
        }
        None
    }

    pub async fn close(&mut self) {
        if self.id != 0 {
            let _ = timeout(RPC, self.proxy.call::<_, _, ()>("CloseNotification", &(self.id,))).await;
            self.id = 0;
        }
    }
}

pub async fn show_files(bus: &Connection, paths: &[PathBuf]) -> Result<()> {
    let uris: Vec<_> = paths.iter().filter_map(|path| url::Url::from_file_path(path).ok()).map(|uri| uri.to_string()).collect();
    let files = Proxy::new(bus, "org.freedesktop.FileManager1", "/org/freedesktop/FileManager1", "org.freedesktop.FileManager1").await?;
    timeout(RPC, files.call::<_, _, ()>("ShowItems", &(uris, ""))).await??;
    Ok(())
}

pub fn display(text: &str) -> String {
    text.chars().filter(|c| !c.is_control() && !matches!(c, '\u{061c}' | '\u{200e}'..='\u{200f}' | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}')).take(80).collect()
}

pub async fn tray(cancel: mpsc::Sender<()>) -> Option<ksni::Handle<Tray>> {
    match Tray(cancel).assume_sni_available(true).spawn().await {
        Ok(handle) => Some(handle),
        Err(err) => {
            tracing::warn!("StatusNotifierItem unavailable: {err}");
            None
        }
    }
}

pub struct Tray(mpsc::Sender<()>);

impl ksni::Tray for Tray {
    fn id(&self) -> String {
        "localsend-native".into()
    }
    fn title(&self) -> String {
        "LocalSend Native".into()
    }
    fn icon_pixmap(&self) -> Vec<ksni::Icon> {
        // The tray must also work when running from Cargo without an installed icon theme.
        let mask = [
            "................",
            ".......##.......",
            ".......##.......",
            ".......##.......",
            ".......##.......",
            "....#..##..#....",
            "....##.##.##....",
            ".....######.....",
            "......####......",
            ".......##.......",
            ".##..........##.",
            ".##..........##.",
            ".##..........##.",
            ".##############.",
            ".##############.",
            "................",
        ];
        vec![ksni::Icon {
            width: 16,
            height: 16,
            data: mask.iter().flat_map(|row| row.bytes()).flat_map(|pixel| if pixel == b'#' { [255, 160, 160, 160] } else { [0; 4] }).collect(),
        }]
    }
    fn menu(&self) -> Vec<ksni::MenuItem<Self>> {
        vec![
            ksni::menu::StandardItem {
                label: "Cancel current transfer".into(),
                activate: Box::new(|tray: &mut Self| {
                    let _ = tray.0.try_send(());
                }),
                ..Default::default()
            }
            .into(),
        ]
    }
}
