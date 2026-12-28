//! SQLite storage: schema, file permissions, ingest writes, and API reads.
//!
//! All SQL uses bound parameters. Channel names and account names are stored
//! ASCII-lowercased in key columns so comparisons follow `CASEMAPPING=ascii`.

use std::fs::{OpenOptions, Permissions};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{bail, Context, Result};
use rusqlite::{params, Connection, OptionalExtension};
use serde::Serialize;
use serde_json::Value;

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS ingest_state (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    byte_offset INTEGER NOT NULL,
    inode INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS seen (
    msgid TEXT PRIMARY KEY
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS messages (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    msgid TEXT NOT NULL UNIQUE,
    conv TEXT NOT NULL,
    dm_a TEXT,
    dm_b TEXT,
    command TEXT NOT NULL,
    ts TEXT NOT NULL,
    prefix TEXT NOT NULL,
    account TEXT,
    target TEXT NOT NULL,
    target_account TEXT,
    text TEXT NOT NULL,
    tags TEXT NOT NULL,
    reply_to TEXT
);
CREATE INDEX IF NOT EXISTS messages_conv ON messages (conv, seq);
CREATE INDEX IF NOT EXISTS messages_reply ON messages (reply_to, seq);
CREATE INDEX IF NOT EXISTS messages_dm_a ON messages (dm_a, seq);
CREATE INDEX IF NOT EXISTS messages_dm_b ON messages (dm_b, seq);
CREATE TABLE IF NOT EXISTS reactions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    msgid TEXT NOT NULL,
    account_key TEXT NOT NULL,
    account TEXT NOT NULL,
    reaction TEXT NOT NULL,
    UNIQUE (msgid, account_key, reaction)
);
CREATE TABLE IF NOT EXISTS members (
    channel TEXT NOT NULL,
    account TEXT NOT NULL,
    PRIMARY KEY (channel, account)
) WITHOUT ROWID;
";

/// Separator inside DM conversation keys. Never valid in an account name.
const DM_SEP: char = '\u{1f}';

/// One conversation: a channel, or the unordered pair of two SASL accounts.
/// All names are ASCII-lowercased; DM accounts are sorted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Conv {
    Channel(String),
    Dm(String, String),
}

impl Conv {
    pub fn channel(name: &str) -> Self {
        Conv::Channel(name.to_ascii_lowercase())
    }

    pub fn dm(x: &str, y: &str) -> Self {
        let x = x.to_ascii_lowercase();
        let y = y.to_ascii_lowercase();
        if x <= y {
            Conv::Dm(x, y)
        } else {
            Conv::Dm(y, x)
        }
    }

    /// Stable string key stored in `messages.conv`.
    pub fn key(&self) -> String {
        match self {
            Conv::Channel(c) => format!("c:{c}"),
            Conv::Dm(a, b) => format!("d:{a}{DM_SEP}{b}"),
        }
    }

    pub fn from_key(key: &str) -> Option<Self> {
        if let Some(c) = key.strip_prefix("c:") {
            return Some(Conv::Channel(c.to_string()));
        }
        let rest = key.strip_prefix("d:")?;
        let (a, b) = rest.split_once(DM_SEP)?;
        Some(Conv::Dm(a.to_string(), b.to_string()))
    }

    /// Whether `account` may read this conversation right now.
    pub fn visible_to(&self, conn: &Connection, account: &str) -> Result<bool> {
        match self {
            Conv::Channel(c) => is_member(conn, c, account),
            Conv::Dm(a, b) => {
                let me = account.to_ascii_lowercase();
                Ok(*a == me || *b == me)
            }
        }
    }
}

/// A stored message as returned by the API.
#[derive(Debug, Clone, Serialize)]
pub struct Message {
    #[serde(skip)]
    pub seq: i64,
    #[serde(skip)]
    pub conv: String,
    pub msgid: String,
    pub ts: String,
    pub command: String,
    pub prefix: String,
    pub account: Option<String>,
    pub target: String,
    pub target_account: Option<String>,
    pub text: String,
    pub tags: Value,
    pub reply_to: Option<String>,
    pub reply_count: i64,
    pub reactions: Vec<Reaction>,
}

/// One reaction value on a message with who added it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Reaction {
    pub reaction: String,
    pub count: i64,
    pub accounts: Vec<String>,
}

/// Values for a new row in `messages`.
#[derive(Debug, Clone)]
pub struct NewMessage<'a> {
    pub msgid: &'a str,
    pub conv: &'a Conv,
    pub command: &'a str,
    pub ts: &'a str,
    pub prefix: &'a str,
    pub account: Option<&'a str>,
    pub target: &'a str,
    pub target_account: Option<&'a str>,
    pub text: &'a str,
    pub tags: &'a str,
    pub reply_to: Option<&'a str>,
}

/// A DM conversation in the caller's list.
#[derive(Debug, Clone, Serialize)]
pub struct DmSummary {
    pub peer: String,
    pub latest: Message,
}

/// A page of messages, oldest first.
#[derive(Debug, Clone, Serialize)]
pub struct Page {
    pub messages: Vec<Message>,
    pub has_more: bool,
}

/// Thread metadata for one channel message.
#[derive(Debug, Clone, Serialize)]
pub struct TagInfo {
    pub msgid: String,
    pub reply_to: Option<String>,
    pub reply_count: i64,
    pub reactions: Vec<Reaction>,
}

/// A thread root and its replies, oldest first.
#[derive(Debug, Clone, Serialize)]
pub struct Thread {
    pub parent: Message,
    pub replies: Vec<Message>,
    pub has_more: bool,
}

fn sidecar_paths(path: &Path) -> [PathBuf; 2] {
    let mut wal = path.as_os_str().to_owned();
    wal.push("-wal");
    let mut shm = path.as_os_str().to_owned();
    shm.push("-shm");
    [PathBuf::from(wal), PathBuf::from(shm)]
}

/// Create the parent directory `0700` and the database file `0600`.
/// Refuses a database path that exists but is not a regular file.
pub fn prepare_db_path(path: &Path) -> Result<()> {
    let parent = match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    };
    std::fs::create_dir_all(parent)
        .with_context(|| format!("create db directory {}", parent.display()))?;
    std::fs::set_permissions(parent, Permissions::from_mode(0o700))
        .with_context(|| format!("chmod 700 {}", parent.display()))?;
    match std::fs::symlink_metadata(path) {
        Ok(meta) if !meta.file_type().is_file() => {
            bail!("db path {} is not a regular file", path.display())
        }
        _ => {}
    }
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .open(path)
        .with_context(|| format!("open db {}", path.display()))?;
    file.set_permissions(Permissions::from_mode(0o600))
        .with_context(|| format!("chmod 600 {}", path.display()))?;
    Ok(())
}

/// Open (creating if needed) the database with private permissions and the
/// current schema. Safe to call repeatedly on the same file.
pub fn open(path: &Path) -> Result<Connection> {
    prepare_db_path(path)?;
    let conn = Connection::open(path).with_context(|| format!("open db {}", path.display()))?;
    conn.busy_timeout(Duration::from_secs(5))?;
    let _mode: String = conn.query_row("PRAGMA journal_mode = WAL", [], |r| r.get(0))?;
    conn.execute_batch(SCHEMA).context("create schema")?;
    for extra in sidecar_paths(path) {
        if extra.exists() {
            std::fs::set_permissions(&extra, Permissions::from_mode(0o600))
                .with_context(|| format!("chmod 600 {}", extra.display()))?;
        }
    }
    Ok(conn)
}

// ---------------------------------------------------------------- ingest state

/// Saved `(byte_offset, inode)` of the event log, if any.
pub fn load_state(conn: &Connection) -> Result<Option<(u64, u64)>> {
    let row: Option<(i64, i64)> = conn
        .query_row(
            "SELECT byte_offset, inode FROM ingest_state WHERE id = 1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    Ok(row.map(|(o, i)| (o as u64, i as u64)))
}

pub fn save_state(conn: &Connection, offset: u64, inode: u64) -> Result<()> {
    conn.execute(
        "INSERT INTO ingest_state (id, byte_offset, inode) VALUES (1, ?1, ?2)
         ON CONFLICT (id) DO UPDATE SET byte_offset = excluded.byte_offset,
                                        inode = excluded.inode",
        params![offset as i64, inode as i64],
    )?;
    Ok(())
}

// ---------------------------------------------------------------- ingest writes

/// Record `msgid` as processed. Returns `false` if it was already seen.
pub fn mark_seen(conn: &Connection, msgid: &str) -> Result<bool> {
    let n = conn.execute(
        "INSERT OR IGNORE INTO seen (msgid) VALUES (?1)",
        params![msgid],
    )?;
    Ok(n == 1)
}

pub fn insert_message(conn: &Connection, m: &NewMessage<'_>) -> Result<()> {
    let (dm_a, dm_b) = match m.conv {
        Conv::Dm(a, b) => (Some(a.as_str()), Some(b.as_str())),
        Conv::Channel(_) => (None, None),
    };
    conn.execute(
        "INSERT OR IGNORE INTO messages
            (msgid, conv, dm_a, dm_b, command, ts, prefix, account, target,
             target_account, text, tags, reply_to)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
        params![
            m.msgid,
            m.conv.key(),
            dm_a,
            dm_b,
            m.command,
            m.ts,
            m.prefix,
            m.account,
            m.target,
            m.target_account,
            m.text,
            m.tags,
            m.reply_to,
        ],
    )?;
    Ok(())
}

/// Conversation key of a stored message.
pub fn message_conv(conn: &Connection, msgid: &str) -> Result<Option<String>> {
    Ok(conn
        .query_row(
            "SELECT conv FROM messages WHERE msgid = ?1",
            params![msgid],
            |r| r.get(0),
        )
        .optional()?)
}

pub fn add_reaction(conn: &Connection, msgid: &str, account: &str, reaction: &str) -> Result<()> {
    conn.execute(
        "INSERT OR IGNORE INTO reactions (msgid, account_key, account, reaction)
         VALUES (?1, ?2, ?3, ?4)",
        params![msgid, account.to_ascii_lowercase(), account, reaction],
    )?;
    Ok(())
}

/// Remove `account`'s reaction `reaction` from `msgid`, or all of that
/// account's reactions on it when `reaction` is empty.
pub fn remove_reaction(
    conn: &Connection,
    msgid: &str,
    account: &str,
    reaction: &str,
) -> Result<()> {
    let key = account.to_ascii_lowercase();
    if reaction.is_empty() {
        conn.execute(
            "DELETE FROM reactions WHERE msgid = ?1 AND account_key = ?2",
            params![msgid, key],
        )?;
    } else {
        conn.execute(
            "DELETE FROM reactions WHERE msgid = ?1 AND account_key = ?2 AND reaction = ?3",
            params![msgid, key, reaction],
        )?;
    }
    Ok(())
}

pub fn join(conn: &Connection, channel: &str, account: &str) -> Result<()> {
    conn.execute(
        "INSERT OR IGNORE INTO members (channel, account) VALUES (?1, ?2)",
        params![channel.to_ascii_lowercase(), account.to_ascii_lowercase()],
    )?;
    Ok(())
}

pub fn leave(conn: &Connection, channel: &str, account: &str) -> Result<()> {
    conn.execute(
        "DELETE FROM members WHERE channel = ?1 AND account = ?2",
        params![channel.to_ascii_lowercase(), account.to_ascii_lowercase()],
    )?;
    Ok(())
}

// ---------------------------------------------------------------- reads

pub fn is_member(conn: &Connection, channel: &str, account: &str) -> Result<bool> {
    let hit: Option<i64> = conn
        .query_row(
            "SELECT 1 FROM members WHERE channel = ?1 AND account = ?2",
            params![channel.to_ascii_lowercase(), account.to_ascii_lowercase()],
            |r| r.get(0),
        )
        .optional()?;
    Ok(hit.is_some())
}

const MSG_COLS: &str = "seq, conv, msgid, ts, command, prefix, account, target, \
                        target_account, text, tags, reply_to";

fn row_to_message(r: &rusqlite::Row<'_>) -> rusqlite::Result<Message> {
    let tags: String = r.get(10)?;
    Ok(Message {
        seq: r.get(0)?,
        conv: r.get(1)?,
        msgid: r.get(2)?,
        ts: r.get(3)?,
        command: r.get(4)?,
        prefix: r.get(5)?,
        account: r.get(6)?,
        target: r.get(7)?,
        target_account: r.get(8)?,
        text: r.get(9)?,
        tags: serde_json::from_str(&tags).unwrap_or_else(|_| Value::Object(Default::default())),
        reply_to: r.get(11)?,
        reply_count: 0,
        reactions: Vec::new(),
    })
}

fn select_messages(
    conn: &Connection,
    tail: &str,
    params: impl rusqlite::Params,
) -> Result<Vec<Message>> {
    let sql = format!("SELECT {MSG_COLS} FROM messages {tail}");
    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt
        .query_map(params, row_to_message)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(rows)
}

/// Reactions on `msgid`, grouped by value in first-added order.
pub fn reactions(conn: &Connection, msgid: &str) -> Result<Vec<Reaction>> {
    let mut stmt =
        conn.prepare("SELECT reaction, account FROM reactions WHERE msgid = ?1 ORDER BY id")?;
    let rows = stmt
        .query_map(params![msgid], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut out: Vec<Reaction> = Vec::new();
    for (reaction, account) in rows {
        match out.iter_mut().find(|x| x.reaction == reaction) {
            Some(x) => {
                x.count += 1;
                x.accounts.push(account);
            }
            None => out.push(Reaction {
                reaction,
                count: 1,
                accounts: vec![account],
            }),
        }
    }
    Ok(out)
}

pub fn reply_count(conn: &Connection, msgid: &str) -> Result<i64> {
    Ok(conn.query_row(
        "SELECT COUNT(*) FROM messages WHERE reply_to = ?1",
        params![msgid],
        |r| r.get(0),
    )?)
}

fn decorate(conn: &Connection, m: &mut Message) -> Result<()> {
    m.reply_count = reply_count(conn, &m.msgid)?;
    m.reactions = reactions(conn, &m.msgid)?;
    Ok(())
}

/// One message by msgid, with reply count and reactions.
pub fn get_message(conn: &Connection, msgid: &str) -> Result<Option<Message>> {
    let mut rows = select_messages(conn, "WHERE msgid = ?1", params![msgid])?;
    let Some(mut m) = rows.pop() else {
        return Ok(None);
    };
    decorate(conn, &mut m)?;
    Ok(Some(m))
}

/// Latest message of every DM conversation `account` is part of, newest first.
pub fn list_dms(conn: &Connection, account: &str) -> Result<Vec<DmSummary>> {
    let me = account.to_ascii_lowercase();
    let latest = select_messages(
        conn,
        "WHERE seq IN (SELECT MAX(seq) FROM messages
                       WHERE dm_a = ?1 OR dm_b = ?1 GROUP BY conv)
         ORDER BY seq DESC",
        params![me],
    )?;
    let mut out = Vec::with_capacity(latest.len());
    for mut m in latest {
        decorate(conn, &mut m)?;
        let peer = peer_name(&m, &me);
        out.push(DmSummary { peer, latest: m });
    }
    Ok(out)
}

/// The other party of a DM message as the log spelled it.
fn peer_name(m: &Message, me: &str) -> String {
    let names = [m.account.as_deref(), m.target_account.as_deref()];
    if let Some(other) = names.iter().flatten().find(|n| !n.eq_ignore_ascii_case(me)) {
        return other.to_string();
    }
    match Conv::from_key(&m.conv) {
        Some(Conv::Dm(a, b)) if a == me => b,
        Some(Conv::Dm(a, _)) => a,
        _ => me.to_string(),
    }
}

/// A page of the DM conversation between `me` and `peer`, oldest first,
/// ending before `before` (exclusive) or at the newest message. `None` when
/// `before` is not a message in this conversation.
pub fn dm_page(
    conn: &Connection,
    me: &str,
    peer: &str,
    before: Option<&str>,
    limit: u32,
) -> Result<Option<Page>> {
    let conv = Conv::dm(me, peer).key();
    let before_seq = match before {
        Some(id) => {
            let seq: Option<i64> = conn
                .query_row(
                    "SELECT seq FROM messages WHERE msgid = ?1 AND conv = ?2",
                    params![id, conv],
                    |r| r.get(0),
                )
                .optional()?;
            match seq {
                Some(s) => s,
                None => return Ok(None),
            }
        }
        None => i64::MAX,
    };
    let mut messages = select_messages(
        conn,
        "WHERE conv = ?1 AND seq < ?2 ORDER BY seq DESC LIMIT ?3",
        params![conv, before_seq, i64::from(limit) + 1],
    )?;
    let has_more = messages.len() > limit as usize;
    messages.truncate(limit as usize);
    messages.reverse();
    for m in &mut messages {
        decorate(conn, m)?;
    }
    Ok(Some(Page { messages, has_more }))
}

/// Thread metadata for each requested msgid that is a message in `channel`.
pub fn channel_tags(conn: &Connection, channel: &str, msgids: &[String]) -> Result<Vec<TagInfo>> {
    let conv = Conv::channel(channel).key();
    let mut out = Vec::new();
    for id in msgids {
        let reply_to: Option<Option<String>> = conn
            .query_row(
                "SELECT reply_to FROM messages WHERE msgid = ?1 AND conv = ?2",
                params![id, conv],
                |r| r.get(0),
            )
            .optional()?;
        let Some(reply_to) = reply_to else {
            continue;
        };
        out.push(TagInfo {
            msgid: id.clone(),
            reply_to,
            reply_count: reply_count(conn, id)?,
            reactions: reactions(conn, id)?,
        });
    }
    Ok(out)
}

/// A message and its direct replies, if `account` may see its conversation.
/// Invisible and missing parents both return `None`.
pub fn thread(conn: &Connection, account: &str, msgid: &str, limit: u32) -> Result<Option<Thread>> {
    let Some(parent) = get_message(conn, msgid)? else {
        return Ok(None);
    };
    let Some(conv) = Conv::from_key(&parent.conv) else {
        return Ok(None);
    };
    if !conv.visible_to(conn, account)? {
        return Ok(None);
    }
    let mut replies = select_messages(
        conn,
        "WHERE reply_to = ?1 AND conv = ?2 ORDER BY seq ASC LIMIT ?3",
        params![msgid, parent.conv, i64::from(limit) + 1],
    )?;
    let has_more = replies.len() > limit as usize;
    replies.truncate(limit as usize);
    for m in &mut replies {
        decorate(conn, m)?;
    }
    Ok(Some(Thread {
        parent,
        replies,
        has_more,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn db() -> (tempfile::TempDir, Connection) {
        let dir = tempfile::tempdir().unwrap();
        let conn = open(&dir.path().join("data").join("h.sqlite3")).unwrap();
        (dir, conn)
    }

    fn put(conn: &Connection, msgid: &str, conv: &Conv, account: &str, reply_to: Option<&str>) {
        let target = match conv {
            Conv::Channel(c) => c.clone(),
            Conv::Dm(a, b) => {
                if a.eq_ignore_ascii_case(account) {
                    b.clone()
                } else {
                    a.clone()
                }
            }
        };
        let target_account = match conv {
            Conv::Dm(..) => Some(target.as_str()),
            Conv::Channel(_) => None,
        };
        insert_message(
            conn,
            &NewMessage {
                msgid,
                conv,
                command: "PRIVMSG",
                ts: "2026-12-28T00:00:00.000Z",
                prefix: "x!x@h",
                account: Some(account),
                target: &target,
                target_account,
                text: msgid,
                tags: "{}",
                reply_to,
            },
        )
        .unwrap();
    }

    #[test]
    fn conv_keys_round_trip_and_fold_case() {
        assert_eq!(Conv::dm("Bob", "alice"), Conv::dm("ALICE", "bob"));
        assert_eq!(Conv::channel("#Lab"), Conv::Channel("#lab".into()));
        for c in [Conv::channel("#lab"), Conv::dm("alice", "bob")] {
            assert_eq!(Conv::from_key(&c.key()), Some(c));
        }
        assert_eq!(Conv::from_key("x:y"), None);
        assert_eq!(Conv::from_key("d:nosep"), None);
    }

    #[test]
    fn open_sets_private_permissions_and_is_idempotent() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("data");
        std::fs::create_dir_all(&data).unwrap();
        std::fs::set_permissions(&data, Permissions::from_mode(0o755)).unwrap();
        let path = data.join("h.sqlite3");
        drop(open(&path).unwrap());
        let conn = open(&path).unwrap();
        let mode = |p: &Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(&data), 0o700);
        assert_eq!(mode(&path), 0o600);
        conn.execute_batch("CREATE TABLE IF NOT EXISTS probe (x)")
            .unwrap();
        drop(conn);
        assert!(open(&path).is_ok());
    }

    #[test]
    fn open_refuses_non_regular_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("h.sqlite3");
        std::fs::create_dir(&path).unwrap();
        assert!(open(&path).is_err());
    }

    #[test]
    fn ingest_state_round_trips() {
        let (_d, conn) = db();
        assert_eq!(load_state(&conn).unwrap(), None);
        save_state(&conn, 10, 99).unwrap();
        save_state(&conn, 20, 99).unwrap();
        assert_eq!(load_state(&conn).unwrap(), Some((20, 99)));
    }

    #[test]
    fn seen_dedups() {
        let (_d, conn) = db();
        assert!(mark_seen(&conn, "a").unwrap());
        assert!(!mark_seen(&conn, "a").unwrap());
    }

    #[test]
    fn membership_is_case_insensitive() {
        let (_d, conn) = db();
        join(&conn, "#Lab", "Alice").unwrap();
        join(&conn, "#lab", "alice").unwrap();
        assert!(is_member(&conn, "#LAB", "ALICE").unwrap());
        leave(&conn, "#lab", "ALICE").unwrap();
        assert!(!is_member(&conn, "#lab", "alice").unwrap());
    }

    #[test]
    fn reactions_group_and_remove() {
        let (_d, conn) = db();
        let c = Conv::channel("#lab");
        put(&conn, "m1", &c, "alice", None);
        add_reaction(&conn, "m1", "alice", "+1").unwrap();
        add_reaction(&conn, "m1", "Alice", "+1").unwrap();
        add_reaction(&conn, "m1", "bob", "+1").unwrap();
        add_reaction(&conn, "m1", "bob", "heart").unwrap();
        let r = reactions(&conn, "m1").unwrap();
        assert_eq!(r.len(), 2);
        assert_eq!(r[0].reaction, "+1");
        assert_eq!(r[0].count, 2);
        assert_eq!(r[0].accounts, vec!["alice", "bob"]);
        remove_reaction(&conn, "m1", "BOB", "+1").unwrap();
        assert_eq!(reactions(&conn, "m1").unwrap()[0].count, 1);
        remove_reaction(&conn, "m1", "bob", "").unwrap();
        assert_eq!(reactions(&conn, "m1").unwrap().len(), 1);
    }

    #[test]
    fn dm_listing_paging_and_privacy() {
        let (_d, conn) = db();
        let ab = Conv::dm("alice", "bob");
        let ac = Conv::dm("alice", "carol");
        put(&conn, "d1", &ab, "alice", None);
        put(&conn, "d2", &ab, "bob", None);
        put(&conn, "x1", &ac, "carol", None);
        put(&conn, "d3", &ab, "alice", Some("d1"));
        add_reaction(&conn, "d1", "bob", "+1").unwrap();

        let list = list_dms(&conn, "ALICE").unwrap();
        assert_eq!(list.len(), 2);
        assert_eq!(list[0].peer, "bob");
        assert_eq!(list[0].latest.msgid, "d3");
        assert_eq!(list[1].peer, "carol");
        let carol = list_dms(&conn, "carol").unwrap();
        assert_eq!(carol.len(), 1);
        assert_eq!(carol[0].peer, "alice");
        assert!(list_dms(&conn, "dave").unwrap().is_empty());

        let page = dm_page(&conn, "bob", "Alice", None, 2).unwrap().unwrap();
        let ids: Vec<_> = page.messages.iter().map(|m| m.msgid.as_str()).collect();
        assert_eq!(ids, ["d2", "d3"]);
        assert!(page.has_more);
        let older = dm_page(&conn, "bob", "alice", Some("d2"), 2)
            .unwrap()
            .unwrap();
        assert_eq!(older.messages.len(), 1);
        assert_eq!(older.messages[0].msgid, "d1");
        assert_eq!(older.messages[0].reply_count, 1);
        assert_eq!(older.messages[0].reactions[0].accounts, vec!["bob"]);
        assert!(!older.has_more);
        // A cursor from another conversation is not usable and leaks nothing.
        assert!(dm_page(&conn, "bob", "alice", Some("x1"), 2)
            .unwrap()
            .is_none());
        // carol asking for "bob" sees only her own (empty) conversation.
        let none = dm_page(&conn, "carol", "bob", None, 50).unwrap().unwrap();
        assert!(none.messages.is_empty());
    }

    #[test]
    fn peer_name_falls_back_to_conv_key() {
        let m = Message {
            seq: 1,
            conv: Conv::dm("alice", "bob").key(),
            msgid: "m".into(),
            ts: String::new(),
            command: "PRIVMSG".into(),
            prefix: String::new(),
            account: None,
            target: "bob".into(),
            target_account: None,
            text: String::new(),
            tags: Value::Null,
            reply_to: None,
            reply_count: 0,
            reactions: Vec::new(),
        };
        assert_eq!(peer_name(&m, "alice"), "bob");
        assert_eq!(peer_name(&m, "bob"), "alice");
        let chan = Message {
            conv: "c:#x".into(),
            ..m.clone()
        };
        assert_eq!(peer_name(&chan, "alice"), "alice");
        let me = Message {
            account: Some("Alice".into()),
            target_account: Some("alice".into()),
            conv: Conv::dm("alice", "alice").key(),
            ..m
        };
        assert_eq!(peer_name(&me, "alice"), "alice");
    }

    #[test]
    fn channel_tags_and_threads() {
        let (_d, conn) = db();
        let lab = Conv::channel("#lab");
        let other = Conv::channel("#other");
        put(&conn, "c1", &lab, "alice", None);
        put(&conn, "c2", &lab, "bob", Some("c1"));
        put(&conn, "c3", &lab, "bob", Some("c1"));
        put(&conn, "o1", &other, "bob", None);
        add_reaction(&conn, "c1", "bob", "+1").unwrap();
        join(&conn, "#lab", "bob").unwrap();

        let ids: Vec<String> = ["c1", "c2", "o1", "nope"].map(String::from).to_vec();
        let tags = channel_tags(&conn, "#LAB", &ids).unwrap();
        assert_eq!(tags.len(), 2);
        assert_eq!(tags[0].msgid, "c1");
        assert_eq!(tags[0].reply_count, 2);
        assert_eq!(tags[0].reactions[0].reaction, "+1");
        assert_eq!(tags[1].reply_to.as_deref(), Some("c1"));

        let t = thread(&conn, "bob", "c1", 1).unwrap().unwrap();
        assert_eq!(t.parent.msgid, "c1");
        assert_eq!(t.replies.len(), 1);
        assert_eq!(t.replies[0].msgid, "c2");
        assert!(t.has_more);
        assert!(thread(&conn, "carol", "c1", 10).unwrap().is_none());
        assert!(thread(&conn, "bob", "missing", 10).unwrap().is_none());
        assert!(thread(&conn, "bob", "o1", 10).unwrap().is_none());

        let ab = Conv::dm("alice", "bob");
        put(&conn, "d1", &ab, "alice", None);
        assert!(thread(&conn, "Bob", "d1", 10).unwrap().is_some());
        assert!(thread(&conn, "carol", "d1", 10).unwrap().is_none());
        assert_eq!(get_message(&conn, "d1").unwrap().unwrap().text, "d1");
        assert!(get_message(&conn, "zz").unwrap().is_none());
        assert_eq!(message_conv(&conn, "d1").unwrap(), Some(ab.key()));
    }

    #[test]
    fn bad_tags_json_reads_as_empty_object() {
        let (_d, conn) = db();
        let c = Conv::channel("#lab");
        insert_message(
            &conn,
            &NewMessage {
                msgid: "m",
                conv: &c,
                command: "NOTICE",
                ts: "t",
                prefix: "p",
                account: None,
                target: "#lab",
                target_account: None,
                text: "hi",
                tags: "not json",
                reply_to: None,
            },
        )
        .unwrap();
        let m = get_message(&conn, "m").unwrap().unwrap();
        assert_eq!(m.tags, serde_json::json!({}));
        assert!(m.account.is_none());
    }
}
