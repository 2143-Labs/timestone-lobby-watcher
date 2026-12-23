// lobby-watcher/src/main.rs
// Headless Timestone lobby watcher (private dev tool). Polls all Timestone
// lobbies every 15 s through the public Steamworks lobby-search API and emits
// structured tracing events (target "lobby_watcher", event "created"/"updated"/
// "deleted"/"poll") describing lobby lifecycle changes. Every created or
// deleted lobby is also appended to a plain-text history log (LOBBY_LOG_FILE,
// default ./lobby-watcher.log) - the seed of a future database. Runs as the
// logged-in Steam user; the account must own UMVC3 (appid 357190).
// Optional Discord integration (bot.rs): set DISCORD_TOKEN (+ optional
// DISCORD_GUILD_ID for instant command registration) to enable /mm.
mod bot;

use std::collections::HashMap;
use std::fs::OpenOptions;
use std::io::{IsTerminal, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use parking_lot::Mutex;
use steamworks::{
    Client, DistanceFilter, LobbyId, LobbyKey, LobbyListFilter, SResult, StringFilter,
    StringFilterKind,
};

pub(crate) const APP_ID: u32 = 357190; // Ultimate Marvel vs. Capcom 3
const POLL_INTERVAL: Duration = Duration::from_secs(15);
const SEARCH_DEADLINE: Duration = Duration::from_secs(20);
const INIT_RETRY: Duration = Duration::from_secs(5);
/// Give up after this many failed `SteamAPI_Init` attempts. Each failure leaks
/// a `/dev/urandom` fd inside the Steam client library, so a fresh process
/// (started by the wrapper) recovers the fd table.
const MAX_INIT_ATTEMPTS: u32 = 12;
/// Exit when no lobby poll completes for this long. The XDG-autostart wrapper
/// in dotfiles/nixos/steam-configuration.nix respawns the process after 10 s,
/// which is the only reliable recovery from a wedged Steamworks callback pipe.
const STALL_TIMEOUT: Duration = Duration::from_secs(120);
/// How often the watchdog thread checks the heartbeat.
const STALL_CHECK: Duration = Duration::from_secs(5);
const MAX_RESULTS: u64 = 50;
/// Lobby-data key every Timestone v0.6+ room sets to "1". The game's own room
/// search (UMVC3Hook/code/steam_lobby.cpp, SteamLobby_Search) applies no
/// open-slot filter, so full rooms stay listed and are not mistaken for closed.
const LOBBY_KEY: &str = "TimestoneRoom";
pub(crate) const EVENT_TARGET: &str = "lobby_watcher";
/// Env var for where the lifecycle log file is written.
const LOBBY_LOG_ENV: &str = "LOBBY_LOG_FILE";
/// Default lifecycle log path (current working directory).
const DEFAULT_LOBBY_LOG: &str = "lobby-watcher.log";

#[derive(Clone, Debug)]
pub(crate) struct Lobby {
    pub(crate) id: u64,
    pub(crate) name: String,
    pub(crate) host: String,
    pub(crate) protocol: String,
    pub(crate) members: usize,
    pub(crate) max_members: Option<usize>, // lobby member limit; None when Steam has no metadata
    pub(crate) owner: u64, // SteamID64 of the lobby owner (host-claimed for searched rooms, see owner_id) - join links need it
}

/// Every individual-account SteamID64: universe 1 (public), type 1
/// (individual), instance 1, account id 1..=u32::MAX.
const STEAMID64_INDIVIDUAL: std::ops::RangeInclusive<u64> =
    76_561_197_960_265_729..=76_561_202_255_233_023;

/// Owner SteamID64 for a lobby found by search. Steam reports the owner only
/// to lobby members, so `steam_owner` is 0 for searched lobbies; Timestone
/// v0.6.1+ rooms publish their owner's id under "hid" for the lobby list
/// (UMVC3Hook/code/lobby_room.cpp, PublishHostIcon). "hid" is host-claimed:
/// any room can name any account, so the result only targets join links and
/// must never be treated as proof of who hosts the room. Anything that is not
/// an individual SteamID64 stays 0.
fn owner_id(steam_owner: u64, hid: &str) -> u64 {
    if steam_owner != 0 {
        return steam_owner;
    }
    hid.parse()
        .ok()
        .filter(|id| STEAMID64_INDIVIDUAL.contains(id))
        .unwrap_or(0)
}

impl Lobby {
    fn read(mm: &steamworks::Matchmaking, id: LobbyId) -> Lobby {
        let data = |key: &str| mm.lobby_data(id, key).unwrap_or_default();
        Lobby {
            id: id.raw(),
            name: data("name"),
            host: data("username"),
            protocol: data("protocol"),
            members: mm.lobby_member_count(id),
            max_members: mm.lobby_member_limit(id),
            owner: owner_id(mm.lobby_owner(id).raw(), &data("hid")),
        }
    }

    // Structural comparison (id is always the same key). Ping is not tracked:
    // steamworks 0.13.1 exposes no lobby ping estimate.
    fn same(&self, other: &Lobby) -> bool {
        self.name == other.name
            && self.host == other.host
            && self.protocol == other.protocol
            && self.members == other.members
            && self.owner == other.owner
    }
}

pub(crate) struct WatcherState {
    pub(crate) prev: HashMap<u64, Lobby>,
    absent: HashMap<u64, Lobby>, // first-missed last poll -> last-seen data (deletion grace check)
    pub(crate) poll_index: u64,
    pending: bool, // a lobby-list request is in flight
    request_sent: Instant,
    next_poll: Instant,
    pub(crate) last_poll: Instant,
    lobby_log: PathBuf, // created/deleted events are appended here as text
}

/// True when no poll has completed within `timeout`. Both values are
/// milliseconds since the same process-local `Instant`, so a system clock jump
/// cannot trigger a false restart; a heartbeat ahead of `now` is never stale.
fn poll_is_stale(now_ms: u64, last_poll_ms: u64, timeout: Duration) -> bool {
    now_ms.saturating_sub(last_poll_ms) > timeout.as_millis() as u64
}

/// True once the init retry budget is spent.
fn init_exhausted(attempts: u32) -> bool {
    attempts >= MAX_INIT_ATTEMPTS
}

fn emit_event(event: &str, lobby: &Lobby) {
    tracing::info!(
        target: EVENT_TARGET,
        event = event,
        lobby.id = lobby.id,
        lobby.name = %lobby.name,
        lobby.host = %lobby.host,
        lobby.protocol = %lobby.protocol,
        lobby.members = lobby.members,
        lobby.owner = lobby.owner,
        "Timestone lobby {event}",
    );
}

/// Append a created/deleted lobby to the lifecycle text log.
fn append_lobby_event(path: &Path, event: &str, lobby: &Lobby) {
    let line = format!("{}\n", lobby_log_line(&utc_now(), event, lobby));
    append_log_line(path, &line);
}

/// One human-readable log line: UTC timestamp, event, then every lobby field.
fn lobby_log_line(now: &str, event: &str, lobby: &Lobby) -> String {
    format!(
        "{} {} id={} name={:?} host={:?} protocol={:?} members={} owner={}",
        now, event, lobby.id, lobby.name, lobby.host, lobby.protocol, lobby.members, lobby.owner,
    )
}

/// Append a single line to the lifecycle log. The file is opened append-only
/// per call, so restarts, log rotation, or a mid-run delete are tolerated; an
/// unwritable path only logs a warning and never stops the watcher.
fn append_log_line(path: &Path, line: &str) {
    if let Err(e) = (|| -> std::io::Result<()> {
        let mut f = OpenOptions::new().create(true).append(true).open(path)?;
        f.write_all(line.as_bytes())?;
        f.flush()
    })() {
        tracing::warn!(
            target: EVENT_TARGET,
            event = "log_failed",
            path = %path.display(),
            error = %e,
            "could not write lobby log",
        );
    }
}

/// Current UTC time as "YYYY-MM-DDTHH:MM:SSZ" (RFC 3339, no sub-seconds).
fn utc_now() -> String {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    utc_from_epoch(secs)
}

/// Format seconds since the Unix epoch as an RFC 3339 UTC timestamp.
fn utc_from_epoch(secs: u64) -> String {
    let days = secs / 86_400;
    let rem = secs % 86_400;
    let (h, m, s) = (rem / 3600, (rem % 3600) / 60, rem % 60);
    let (y, mo, d) = civil_from_days(days as i64);
    format!("{y:04}-{mo:02}-{d:02}T{h:02}:{m:02}:{s:02}Z")
}

/// Days since 1970-01-01 -> (year, month, day) in the proleptic Gregorian
/// calendar. Howard Hinnant's civil_from_days algorithm.
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = (if z >= 0 { z } else { z - 146_096 }) / 146_097;
    let doe = (z - era * 146_097) as u64; // [0, 146096]
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365; // [0, 399]
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); // [0, 365]
    let mp = (5 * doy + 2) / 153; // [0, 11]
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32; // [1, 31]
    let m = if mp < 10 { mp + 3 } else { mp - 9 }; // [1, 12]
    let y = if m <= 2 { y + 1 } else { y };
    (y, m as u32, d)
}

fn lobby_search_filter() -> LobbyListFilter<'static> {
    LobbyListFilter {
        string: Some(vec![StringFilter(
            LobbyKey::new(LOBBY_KEY),
            "1",
            StringFilterKind::Equal,
        )]),
        distance: Some(DistanceFilter::Worldwide),
        count: Some(MAX_RESULTS),
        ..Default::default()
    }
}

fn process_poll(state: &mut WatcherState, current: Vec<Lobby>) -> (u32, u32, u32) {
    let mut created = 0u32;
    let mut updated = 0u32;
    let mut deleted = 0u32;
    let mut next_prev: HashMap<u64, Lobby> = HashMap::new();
    let mut absent_next: HashMap<u64, Lobby> = HashMap::new();

    for lobby in &current {
        next_prev.insert(lobby.id, lobby.clone());
        match state.prev.get(&lobby.id) {
            // Back after a one-poll blip: neither new nor worth a deletion.
            None if state.absent.contains_key(&lobby.id) => {}
            None => {
                emit_event("created", lobby);
                append_lobby_event(&state.lobby_log, "created", lobby);
                created += 1;
            }
            Some(prev) if !prev.same(lobby) => {
                emit_event("updated", lobby);
                updated += 1;
            }
            _ => {}
        }
    }
    // Seen last poll, missing now: first absence - remember the last-seen
    // snapshot so a second consecutive absence can be reported as deleted.
    for lobby in state.prev.values() {
        if !next_prev.contains_key(&lobby.id) {
            absent_next.insert(lobby.id, lobby.clone());
        }
    }
    // Missing last poll already and still missing: destroyed (one-poll blip
    // grace). Back again = revived, and skipped in the created loop above.
    for (id, last_seen) in &state.absent {
        if next_prev.contains_key(id) {
            continue;
        }
        emit_event("deleted", last_seen);
        append_lobby_event(&state.lobby_log, "deleted", last_seen);
        deleted += 1;
    }

    tracing::info!(
        target: EVENT_TARGET,
        event = "poll",
        poll = state.poll_index,
        total = current.len(),
        created,
        deleted,
        updated,
        "lobby poll complete",
    );
    state.prev = next_prev;
    state.absent = absent_next;
    state.last_poll = Instant::now();
    (created, updated, deleted)
}

fn main() {
    // Colour only on a terminal: the autostart wrapper appends output to a file.
    tracing_subscriber::fmt()
        .with_ansi(std::io::stdout().is_terminal())
        .init();
    let started = Instant::now();

    // Steamworks delivers callbacks through the single-threaded loop below. If
    // its IPC pipe wedges, `run_callbacks` keeps returning while no callback is
    // ever delivered again (observed 2026-10-20: 11.5 h with no poll and no
    // error). A separate thread watches the last completed poll and exits,
    // because only a fresh process re-initialises Steamworks. It holds no lock
    // on `WatcherState`, so it still runs if the main loop deadlocks.
    let last_poll_ms = Arc::new(AtomicU64::new(started.elapsed().as_millis() as u64));
    let watchdog_beat = Arc::clone(&last_poll_ms);
    std::thread::spawn(move || loop {
        std::thread::sleep(STALL_CHECK);
        let now_ms = started.elapsed().as_millis() as u64;
        let beat = watchdog_beat.load(Ordering::Relaxed);
        if poll_is_stale(now_ms, beat, STALL_TIMEOUT) {
            let idle_secs = now_ms.saturating_sub(beat) / 1000;
            tracing::error!(
                target: EVENT_TARGET,
                event = "stalled",
                idle_secs,
                "no successful lobby poll in {idle_secs} s - exiting so the supervisor starts a fresh Steamworks client",
            );
            std::process::exit(1);
        }
    });

    let mut init_attempts = 0u32;
    let client = loop {
        match Client::init_app(APP_ID) {
            Ok(client) => break client,
            Err(e) => {
                init_attempts += 1;
                tracing::error!(
                    target: EVENT_TARGET,
                    event = "init_failed",
                    "SteamAPI init failed: {e:?} - attempt {init_attempts}/{MAX_INIT_ATTEMPTS} \
                     (Steam running and logged in, account owns UMVC3?)",
                );
                if init_exhausted(init_attempts) {
                    std::process::exit(1);
                }
                std::thread::sleep(INIT_RETRY);
            }
        }
    };
    let mm = client.matchmaking();

    // Plain-text history of created/deleted lobbies. Override the location
    // with LOBBY_LOG_FILE; the watcher never needs the log to keep polling.
    let lobby_log = PathBuf::from(match std::env::var(LOBBY_LOG_ENV) {
        Ok(path) if !path.trim().is_empty() => path,
        _ => DEFAULT_LOBBY_LOG.to_string(),
    });

    let state = Arc::new(Mutex::new(WatcherState {
        prev: HashMap::new(),
        absent: HashMap::new(),
        poll_index: 0,
        pending: false,
        request_sent: Instant::now(),
        next_poll: Instant::now(), // first search fires immediately
        last_poll: Instant::now(),
        lobby_log: lobby_log.clone(),
    }));

    match std::env::var("DISCORD_TOKEN") {
        Ok(token) => {
            let state2 = Arc::clone(&state);
            std::thread::spawn(move || bot::run(&token, state2));
            tracing::info!(
                target: EVENT_TARGET,
                event = "discord_start",
                "discord bot enabled (token from DISCORD_TOKEN)",
            );
        }
        Err(_) => tracing::warn!(
            target: EVENT_TARGET,
            event = "discord_disabled",
            "DISCORD_TOKEN not set - running watcher only",
        ),
    }

    tracing::info!(
        target: EVENT_TARGET,
        event = "start",
        "watching for Timestone lobbies every 15 s",
    );
    append_log_line(
        &lobby_log,
        &format!("{} start watcher pid={}\n", utc_now(), std::process::id()),
    );
    loop {
        client.run_callbacks();

        let mut st = state.lock();
        let now = Instant::now();
        if !st.pending && now >= st.next_poll {
            st.pending = true;
            st.request_sent = now;
            st.next_poll = now + POLL_INTERVAL; // next scheduled search
            mm.set_lobby_list_filter(lobby_search_filter());
            let state2 = Arc::clone(&state);
            let client2 = client.clone();
            let beat = Arc::clone(&last_poll_ms);
            mm.request_lobby_list(move |res: SResult<Vec<LobbyId>>| {
                let mut st = state2.lock();
                st.pending = false;
                match res {
                    Ok(ids) => {
                        let mm = client2.matchmaking();
                        let current: Vec<Lobby> =
                            ids.iter().map(|id| Lobby::read(&mm, *id)).collect();
                        st.poll_index += 1;
                        process_poll(&mut st, current);
                        beat.store(started.elapsed().as_millis() as u64, Ordering::Relaxed);
                    }
                    Err(e) => tracing::warn!(
                        target: EVENT_TARGET,
                        event = "search_failed",
                        "lobby search failed: {e:?}",
                    ),
                }
            });
        } else if st.pending && now.duration_since(st.request_sent) > SEARCH_DEADLINE {
            // A hung search: clear pending so the next iteration re-fires
            // (a new request cancels the previous one - documented crate behavior).
            st.pending = false;
            st.next_poll = now;
        }
        drop(st);

        std::thread::sleep(Duration::from_millis(50));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn init_retries_are_bounded() {
        assert!(!init_exhausted(0));
        assert!(!init_exhausted(MAX_INIT_ATTEMPTS - 1));
        assert!(init_exhausted(MAX_INIT_ATTEMPTS));
    }

    #[test]
    fn utc_from_epoch_is_rfc3339_utc() {
        assert_eq!(utc_from_epoch(0), "1970-01-01T00:00:00Z");
        // 2024 is a leap year.
        assert_eq!(utc_from_epoch(1_709_210_096), "2024-02-29T12:34:56Z");
        // 2100 is a leap-century year (divisible by 100, not 400): Feb has 28 days.
        assert_eq!(utc_from_epoch(4_107_456_000), "2100-02-28T00:00:00Z");
        assert_eq!(
            utc_from_epoch(4_107_456_000 + 86_400),
            "2100-03-01T00:00:00Z"
        );
    }

    #[test]
    fn log_line_is_one_escaped_row() {
        let lobby = Lobby {
            id: 109775999888744469,
            name: "Party \"Up\"".to_string(),
            host: "John\tDoe".to_string(),
            protocol: "1".to_string(),
            members: 2,
            max_members: Some(8),
            owner: 76561198000000000,
        };
        assert_eq!(
            lobby_log_line("2026-09-08T19:40:01Z", "created", &lobby),
            "2026-09-08T19:40:01Z created id=109775999888744469 \
             name=\"Party \\\"Up\\\"\" host=\"John\\tDoe\" \
             protocol=\"1\" members=2 owner=76561198000000000"
        );
    }

    /// A watcher whose previous poll saw exactly `prev` and that has no
    /// lobbies pending a deletion-grace check.
    fn watcher_with(prev: HashMap<u64, Lobby>) -> WatcherState {
        WatcherState {
            prev,
            absent: HashMap::new(),
            poll_index: 0,
            pending: false,
            request_sent: Instant::now(),
            next_poll: Instant::now(),
            last_poll: Instant::now(),
            lobby_log: PathBuf::new(),
        }
    }

    fn lobby(id: u64) -> Lobby {
        Lobby {
            id,
            name: format!("lobby {id}"),
            host: "host".to_string(),
            protocol: "0.3.6".to_string(),
            members: 1,
            max_members: Some(8),
            owner: 76561198027378405,
        }
    }

    #[test]
    fn search_filter_targets_v06_rooms() {
        assert_eq!(
            lobby_search_filter(),
            LobbyListFilter {
                string: Some(vec![StringFilter(
                    LobbyKey::new("TimestoneRoom"),
                    "1",
                    StringFilterKind::Equal,
                )]),
                distance: Some(DistanceFilter::Worldwide),
                count: Some(50),
                ..Default::default()
            }
        );
    }

    #[test]
    fn owner_id_falls_back_to_hid() {
        assert_eq!(owner_id(0, "76561198027378405"), 76561198027378405);
        assert_eq!(owner_id(5, "76561198027378405"), 5);
        assert_eq!(owner_id(0, ""), 0);
        assert_eq!(owner_id(0, "abc"), 0);
        assert_eq!(owner_id(0, "99999999999999999999999"), 0);
        assert_eq!(owner_id(0, "1"), 0);
        assert_eq!(owner_id(0, "76561197960265728"), 0);
        assert_eq!(owner_id(0, "76561202255233023"), 76561202255233023);
        assert_eq!(owner_id(0, "76561202255233024"), 0);
    }

    #[test]
    fn new_lobby_is_reported_created_and_then_kept() {
        let mut st = watcher_with(HashMap::new());
        let (created, _, _) = process_poll(&mut st, vec![lobby(1)]);
        assert_eq!(created, 1);
        // Still open next poll: neither created again nor deleted.
        let (created, _, deleted) = process_poll(&mut st, vec![lobby(1)]);
        assert_eq!((created, deleted), (0, 0));
    }

    #[test]
    fn deleted_fires_after_two_consecutive_absent_polls() {
        let mut st = watcher_with(HashMap::from([(7, lobby(7))]));
        // First poll without lobby 7: only remembered, not yet deleted.
        let (created, updated, deleted) = process_poll(&mut st, vec![]);
        assert_eq!((created, updated, deleted), (0, 0, 0));
        assert_eq!(st.absent.len(), 1);
        // Second consecutive poll without it: deleted.
        let (created, updated, deleted) = process_poll(&mut st, vec![]);
        assert_eq!((created, updated, deleted), (0, 0, 1));
        assert!(st.absent.is_empty());
    }

    #[test]
    fn one_poll_blip_is_neither_created_nor_deleted() {
        let mut st = watcher_with(HashMap::from([(7, lobby(7))]));
        // Missing for one poll: not deleted.
        let (_, _, deleted) = process_poll(&mut st, vec![]);
        assert_eq!(deleted, 0);
        // Back one poll later: revived, not re-created (and not deleted).
        let (created, _, deleted) = process_poll(&mut st, vec![lobby(7)]);
        assert_eq!((created, deleted), (0, 0));
    }

    #[test]
    fn stall_fires_only_after_the_timeout() {
        let timeout = Duration::from_secs(120);
        // Exactly at the deadline is not yet stale.
        assert!(!poll_is_stale(120_000, 0, timeout));
        assert!(poll_is_stale(120_001, 0, timeout));
        // A heartbeat newer than `now` (clock reset) is never stale.
        assert!(!poll_is_stale(1_000, 5_000, timeout));
    }
}
