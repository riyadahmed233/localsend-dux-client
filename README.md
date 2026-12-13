# LocalSend Native

A receive-first LocalSend client for Arch Linux, Hyprland, UWSM, and Dux Shell. It advertises as **Riyad PC** and runs as one graphical-session user service. Offers and progress use Dux's Freedesktop notifications and inherit its Graphite styling. There is no application window; **Show in Files** explicitly asks Dux Files to highlight the saved files.

## Build and try

With `rustup` and the Arch build tools already available:

```sh
cargo test --locked
(cd packaging && makepkg)
```

The package installs the binary, a user unit, and a symbolic icon. It leaves the unit disabled. Before a live trial, coordinate a handover from the existing receiver: only one receiver should use UDP and TCP port 53317. Keep the official installation for rollback.

After approving package installation and the handover, install the built package and enable the service for the next graphical login:

```sh
systemctl --user daemon-reload
systemctl --user enable localsend-native.service
```

To roll back, run `systemctl --user disable --now localsend-native.service` and start the official receiver again. For logs, use `journalctl --user -u localsend-native.service`.

The unit uses UWSM's `HYPRLAND_INSTANCE_SIGNATURE` and the existing `desktop-lock.service`. It observes the lock unit and logind, and checks the Hyprland `locked` IPC command and active session immediately before approval. Use the existing lock path so even a full lock/unlock cycle invalidates an offer. A locker launched outside that unit needs to report its transitions to logind; Hyprland's point-in-time query alone cannot report a past lock.

`LOCALSEND_ALIAS` is the only app setting. Set it in a user-unit drop-in if the default name needs to change. The private certificate and key are stored in the systemd state directory (`~/.local/state/localsend-native/identity.pem` by default, mode `0600`). Each sender still needs explicit approval. A certificate proves possession of a key; the sender's displayed name is self-reported.

## Receiving

- **Accept** and **Decline** apply only to the current offer. Offers expire after 25 seconds. A missing notification server, dismissal, default click, or missing lock information cannot approve an offer. Dux controls Do Not Disturb: if it suppresses the popup and keeps the offer in the notification center, approval still requires a click on **Accept** before expiry.
- Accepted files land directly in `~/Downloads`. The directory must support Linux `O_TMPFILE` (for example ext4 or btrfs) and cannot be a symlink. Files are published only after length and any supplied checksum have been verified. Existing entries are preserved with numbered collision suffixes. Declines and incomplete uploads leave no partial files. Completed files remain if a later file fails or the transfer is cancelled.
- One notification is updated for progress. Cancel from that notification or the tray menu; transfers without activity expire after 90 seconds. Suspend invalidates pending offers and cancels active transfers. Link, address and route changes trigger a fresh discovery announcement.

## Upstream

The [official Rust core](https://github.com/localsend/localsend/tree/5f952040f8c769db70fa915415248a3e95fdd71c/packages/core) and [CLI](https://github.com/localsend/localsend/tree/5f952040f8c769db70fa915415248a3e95fdd71c/cli) were reviewed before implementation. Both are Apache-2.0. The core is an in-repository `0.1.0` crate with evolving APIs; `Cargo.toml` pins the tested commit and `Cargo.lock` pins dependencies. Only the core's `discovery` feature is enabled explicitly. The CLI is a reference for integration, not a runtime dependency.

| Area | Core API and integration |
| --- | --- |
| Discovery | `discovery::start` and `announce` handle multicast and HTTPS registration. The core binds per interface; the app rebinds on routing notifications and resume. Multicast packets themselves are plaintext announcements. |
| Identity | `generate_self_signed` creates the TLS identity; the HTTPS server verifies the client certificate. The official v1.17 Android client source configures a client certificate. HTTP-only peers and clients that omit a TLS certificate cannot transfer. |
| Approval | `ServerEventV2::PrepareUpload` hands off a one-shot decision without accepting. Unlike the upstream CLI's pairing and text-preview paths, this app requires explicit approval for every offer. |
| Progress and saving | `FileUploadTarget::Path` reports write progress and checksum results. The CLI provides a pathname; this app supplies a pinned anonymous file through `/proc/self/fd`. The core may send HTTP success before final publication, so a local publication failure is reported by the desktop notification and journal. |
| Cancellation | `cancel_v2_session` invalidates tokens; the app rebinds the listener if it needs to stop in-flight bodies. |

## Verification

- `cargo test --locked` covers collision handling, symlink protection, path traversal, and published file contents. `cargo clippy --locked --all-targets -- -D warnings` checks the Rust targets.
- The pinned upstream discovery, v2 server, and TLS pinning suites passed (43 tests).
- The Arch package built without installation. The desktop entry and the enabled unit dependency graph passed validation using the staged executable.
- An isolated Linux network namespace with a mock desktop D-Bus and temporary Downloads exercised multicast announcements, address changes, simulated suspend/wake, HTTPS registration, explicit approval and refusal, dismissal and expiry, stale actions, lock transitions, unavailable actions, malformed offers, low free space, same-name files, checksum retry, short upload, cancellation before and during upload, and **Show in Files**. A read-only probe of the running Dux server confirmed `actions` and `body-markup`; the current Hyprland IPC and locker unit were also checked.
- **Pending physical validation:** with just this receiver running, check discovery from the official GrapheneOS app immediately after fresh login, decline a file, accept a single file and then a multi-file offer, and confirm correct Downloads contents and no focus or tile change. Check Dux popup/action rendering and expiry under Do Not Disturb, lock with an offer pending, and verify discovery after suspend and a network change. Confirm one service PID and no listener after logout.

## Sending follow-up

Sending is gated on the physical receive trial. The upstream CLI already shows how to drive the core's HTTPS prepare/upload APIs and pin the selected peer certificate. For file selection, start with a Dux Files action or a launcher entry; use the same nearby-device picker and an explicit **Send** confirmation for files, clipboard text, and screenshot selections. Dux Files already exposes `FileManager1` for revealing received files, and the installed shell has a launcher plugin API if standard actions cannot present the picker. No clipboard watcher, screenshot hook, or plugin is required for receiving.
