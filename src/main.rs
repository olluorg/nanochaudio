use anyhow::{bail, Context, Result};
use chrono::{DateTime, NaiveDate, NaiveDateTime, NaiveTime, Utc};
use chrono_tz::Tz;
use reqwest::{Client, Url};
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::HashSet;
use std::process::Stdio;
use std::time::Duration;
use tokio::io::AsyncBufReadExt;

mod admin_ui;

#[derive(Deserialize)]
struct Config {
    service_chat_id: i64,
    media_bot_id: i64,
    media_bot_username: String,
    timezone: Tz,
    database: String,
    yt_dlp: String,
    #[serde(default)]
    source_admin_ids: Vec<i64>,
    topics: Vec<Topic>,
}

#[derive(Deserialize)]
struct Topic {
    id: String,
    channel_id: i64,
    #[serde(default)]
    channel_username: Option<String>,
    #[serde(default)]
    name: Option<String>,
    times: Vec<NaiveTime>,
    ready_target: u32,
    #[serde(default)]
    start_ready: u32,
    min_seconds: u32,
    max_seconds: u32,
    #[serde(default)]
    sources: Vec<String>,
}

impl Config {
    fn validate(&mut self) -> Result<()> {
        if self.service_chat_id >= 0
            || self.media_bot_id <= 0
            || self.media_bot_username.is_empty()
            || !self
                .media_bot_username
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || c == b'_')
            || self.topics.is_empty()
        {
            bail!("Invalid service chat, media bot or topics");
        }
        let mut ids = HashSet::new();
        let mut channels = HashSet::new();
        for topic in &mut self.topics {
            topic.times.sort_unstable();
            if topic.id.is_empty()
                || topic.id.len() > 48
                || !topic
                    .id
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || c == b'_')
                || !ids.insert(&topic.id)
                || !channels.insert(topic.channel_id)
                || topic.channel_id >= 0
                || topic.channel_id == self.service_chat_id
                || topic.channel_username.as_deref().is_some_and(|name| {
                    name.is_empty() || !name.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
                })
                || topic.times.is_empty()
                || topic.times.windows(2).any(|pair| pair[0] == pair[1])
                || topic.ready_target == 0
                || topic.start_ready > topic.ready_target
                || topic.min_seconds > topic.max_seconds
            {
                bail!("Invalid configuration for topic {}", topic.id);
            }
        }
        Ok(())
    }
}

struct Telegram {
    client: Client,
    base: String,
}

enum CallError {
    Rejected(String),
    Uncertain,
}

impl std::fmt::Display for CallError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Rejected(reason) => write!(f, "Telegram rejected the request: {reason}"),
            Self::Uncertain => write!(f, "Telegram request outcome unknown"),
        }
    }
}

impl Telegram {
    async fn call(&self, method: &str, body: Value) -> std::result::Result<Value, CallError> {
        let response = self
            .client
            .post(format!("{}/{method}", self.base))
            .json(&body)
            .send()
            .await
            .map_err(|_| CallError::Uncertain)?;
        let data: Value = response.json().await.map_err(|_| CallError::Uncertain)?;
        if data["ok"] == true {
            return Ok(data["result"].clone());
        }
        if data["ok"] == false
            && data["error_code"]
                .as_i64()
                .is_some_and(|code| (400..500).contains(&code))
        {
            return Err(CallError::Rejected(
                data["description"]
                    .as_str()
                    .unwrap_or("unknown error")
                    .into(),
            ));
        }
        Err(CallError::Uncertain)
    }

    async fn notice(&self, chat: i64, text: String) {
        self.reply(chat, text, None).await;
    }

    async fn reply(&self, chat: i64, text: String, markup: Option<Value>) {
        let mut body = json!({"chat_id":chat, "text":text});
        if let Some(markup) = markup {
            body["reply_markup"] = markup;
        }
        if let Err(error) = self.call("sendMessage", body).await {
            eprintln!("{text}: {error}");
        }
    }
}

fn open_db(path: &str) -> Result<Connection> {
    let db = Connection::open(path)?;
    db.execute_batch(
        "PRAGMA journal_mode = WAL;
         CREATE TABLE IF NOT EXISTS episodes (
             topic TEXT NOT NULL, video TEXT NOT NULL, source TEXT NOT NULL,
             discovered INTEGER NOT NULL, rank INTEGER NOT NULL,
             state TEXT NOT NULL DEFAULT 'queued', attempts INTEGER NOT NULL DEFAULT 0,
             requested INTEGER, audio INTEGER, destination INTEGER,
             PRIMARY KEY (topic, video)
         );
         CREATE TABLE IF NOT EXISTS slots (
             topic TEXT NOT NULL, slot TEXT NOT NULL, video TEXT NOT NULL,
             PRIMARY KEY (topic, slot)
         );
         CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value INTEGER NOT NULL);
         CREATE TABLE IF NOT EXISTS alerts (
             topic TEXT NOT NULL, day TEXT NOT NULL, PRIMARY KEY (topic, day)
         );
         CREATE TABLE IF NOT EXISTS publication_start (
             topic TEXT PRIMARY KEY, day TEXT NOT NULL
         );
         CREATE TABLE IF NOT EXISTS topic_sources (
             topic TEXT NOT NULL, url TEXT NOT NULL,
             PRIMARY KEY (topic, url)
         );
         CREATE TABLE IF NOT EXISTS indexed_sources (
             topic TEXT NOT NULL, url TEXT NOT NULL,
             PRIMARY KEY (topic, url)
         );
         CREATE TABLE IF NOT EXISTS episode_details (
             topic TEXT NOT NULL, video TEXT NOT NULL, title TEXT, published_at INTEGER,
             PRIMARY KEY (topic, video)
         );
         CREATE TABLE IF NOT EXISTS episode_covers (
             topic TEXT NOT NULL, video TEXT NOT NULL, audio_post INTEGER NOT NULL,
             state TEXT NOT NULL DEFAULT 'queued', photo_post INTEGER,
             PRIMARY KEY (topic, video)
         );
         CREATE TABLE IF NOT EXISTS admin_ui_sessions (
             chat_id INTEGER NOT NULL, user_id INTEGER NOT NULL, action TEXT NOT NULL,
             topic TEXT NOT NULL, nonce TEXT NOT NULL, expires_at INTEGER NOT NULL,
             PRIMARY KEY (chat_id, user_id)
         );",
    )?;
    Ok(db)
}

fn youtube_id(value: &str) -> bool {
    value.len() == 11
        && value
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-')
}

fn canonical_source(input: &str) -> Option<String> {
    let mut url = if input.starts_with('@') {
        Url::parse(&format!("https://www.youtube.com/{input}")).ok()?
    } else {
        Url::parse(input).ok()?
    };
    if url.scheme() != "https"
        || !matches!(
            url.host_str(),
            Some("youtube.com" | "www.youtube.com" | "m.youtube.com")
        )
        || !url.username().is_empty()
        || url.password().is_some()
        || url.port().is_some()
    {
        return None;
    }
    let decoded = percent_encoding::percent_decode_str(url.path())
        .decode_utf8()
        .ok()?;
    let parts: Vec<_> = decoded.trim_matches('/').split('/').collect();
    let path = match parts.as_slice() {
        [handle] | [handle, "videos"] if handle.starts_with('@') => {
            let handle = &handle[1..];
            if handle.is_empty()
                || handle.len() > 100
                || !handle
                    .chars()
                    .all(|c| c.is_alphanumeric() || matches!(c, '_' | '-' | '.'))
            {
                return None;
            }
            format!("/@{}", handle.to_lowercase())
        }
        ["channel", id] | ["channel", id, "videos"]
            if id.len() == 24
                && id.starts_with("UC")
                && id
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-')) =>
        {
            format!("/channel/{id}")
        }
        _ => return None,
    };
    url.set_host(Some("www.youtube.com")).ok()?;
    url.set_path(&path);
    url.set_query(None);
    url.set_fragment(None);
    Some(url.into())
}

fn topic_sources(db: &Connection, topic: &Topic) -> Result<Vec<String>> {
    let mut stmt = db.prepare("SELECT url FROM topic_sources WHERE topic=?1 ORDER BY url")?;
    let mut sources = topic.sources.clone();
    for row in stmt.query_map([&topic.id], |r| r.get::<_, String>(0))? {
        let url = row?;
        if !sources
            .iter()
            .any(|source| canonical_source(source).as_deref() == Some(&url))
        {
            sources.push(url);
        }
    }
    Ok(sources)
}

struct AdminReply {
    chat: i64,
    lines: Vec<String>,
    refresh: bool,
    publish_topic: Option<String>,
    markup: Option<Value>,
}

impl AdminReply {
    fn new(chat: i64) -> Self {
        Self {
            chat,
            lines: vec![],
            refresh: false,
            publish_topic: None,
            markup: None,
        }
    }
}

fn admin_chat(cfg: &Config, sender: &Value, chat: &Value) -> Option<(i64, i64)> {
    let user_id = sender["id"].as_i64()?;
    let chat_id = chat["id"].as_i64()?;
    (sender["is_bot"] == false
        && cfg.source_admin_ids.contains(&user_id)
        && (chat_id == cfg.service_chat_id || (chat["type"] == "private" && chat_id == user_id)))
        .then_some((chat_id, user_id))
}

fn admin_command(
    db: &Connection,
    cfg: &Config,
    message: &Value,
    bot_username: &str,
) -> Result<Option<AdminReply>> {
    let Some((chat, _)) = admin_chat(cfg, &message["from"], &message["chat"]) else {
        return Ok(None);
    };
    let Some(text) = message["text"].as_str() else {
        return Ok(None);
    };
    admin_command_text(db, cfg, chat, text, bot_username)
}

fn admin_command_text(
    db: &Connection,
    cfg: &Config,
    chat: i64,
    text: &str,
    bot_username: &str,
) -> Result<Option<AdminReply>> {
    let mut words = text.split_whitespace();
    let Some(head) = words.next() else {
        return Ok(None);
    };
    let (command, target) = head.split_once('@').unwrap_or((head, bot_username));
    if !target.eq_ignore_ascii_case(bot_username)
        || !matches!(
            command,
            "/addsource" | "/sources" | "/status" | "/published" | "/publish"
        )
    {
        return Ok(None);
    }
    let mut reply = AdminReply::new(chat);
    let topic_id = words.next();
    if command == "/publish" {
        let topic = match topic_id {
            Some(id) => cfg.topics.iter().find(|topic| topic.id == id),
            None if cfg.topics.len() == 1 => cfg.topics.first(),
            None => None,
        };
        if let Some(topic) = topic.filter(|_| words.next().is_none()) {
            reply.publish_topic = Some(topic.id.clone());
        } else {
            reply
                .lines
                .push("Команда: /publish <тема>. Напишите /sources, чтобы увидеть темы.".into());
        }
        return Ok(Some(reply));
    }
    if matches!(command, "/status" | "/published") {
        let topics: Vec<_> = cfg
            .topics
            .iter()
            .filter(|topic| topic_id.is_none_or(|id| id == topic.id))
            .collect();
        if topics.is_empty() {
            reply
                .lines
                .push("Неизвестная тема. Напишите /sources, чтобы увидеть темы.".into());
        }
        let now = Utc::now().with_timezone(&cfg.timezone);
        for topic in topics {
            if command == "/status" {
                reply.lines.extend(topic_status(db, topic, now)?);
            } else {
                reply
                    .lines
                    .extend(published_posts(db, topic, cfg.timezone, 8)?);
            }
        }
        return Ok(Some(reply));
    }
    let Some(topic_id) = topic_id else {
        let topics = cfg
            .topics
            .iter()
            .map(|topic| topic.id.as_str())
            .collect::<Vec<_>>()
            .join(", ");
        reply.lines.push(format!(
            "Команды: /addsource тема ссылка, /sources тема, /status, /published, /publish тема. Темы: {topics}"
        ));
        return Ok(Some(reply));
    };
    let Some(topic) = cfg.topics.iter().find(|topic| topic.id == topic_id) else {
        reply.lines.push(format!(
            "Неизвестная тема {topic_id}. Напишите /sources, чтобы увидеть темы."
        ));
        return Ok(Some(reply));
    };
    let sources = topic_sources(db, topic)?;
    if command == "/sources" {
        reply
            .lines
            .push(format!("Источники темы {} ({}):", topic.id, sources.len()));
        reply.lines.extend(sources);
    } else if let Some(url) = words
        .next()
        .filter(|_| words.next().is_none())
        .and_then(canonical_source)
    {
        if sources
            .iter()
            .any(|source| canonical_source(source).as_deref() == Some(&url))
        {
            reply
                .lines
                .push(format!("Источник уже есть в теме {}.", topic.id));
        } else {
            db.execute(
                "INSERT OR IGNORE INTO topic_sources VALUES (?1,?2)",
                params![topic.id, url],
            )?;
            reply.lines.push(format!(
                "Добавил источник в тему {}. Запускаю индексацию архива.\n{url}",
                topic.id
            ));
            reply.refresh = true;
        }
    } else {
        reply.lines.push("Укажите канал в формате @username, https://www.youtube.com/@username или https://www.youtube.com/channel/UC…".into());
    }
    Ok(Some(reply))
}

fn first_full_evening(now: NaiveDateTime, first: NaiveTime) -> Result<NaiveDate> {
    if now.time() <= first {
        return Ok(now.date());
    }
    now.date()
        .succ_opt()
        .context("Cannot compute the next publication day")
}

fn next_slot(
    db: &Connection,
    topic: &Topic,
    now: NaiveDateTime,
    mut day: NaiveDate,
    ready: u32,
) -> Result<NaiveDateTime> {
    day = day.max(now.date());
    if day == now.date() {
        let current = topic.times.iter().rev().find(|time| **time <= now.time());
        for time in &topic.times {
            let slot = day.and_time(*time);
            if slot <= now
                && !(ready > 0
                    && current == Some(time)
                    && now - slot < chrono::Duration::minutes(40))
            {
                continue;
            }
            let occupied: bool = db.query_row(
                "SELECT EXISTS(SELECT 1 FROM slots WHERE topic=?1 AND slot=?2)",
                params![topic.id, slot.to_string()],
                |row| row.get(0),
            )?;
            if !occupied {
                return Ok(slot);
            }
        }
        day = day
            .succ_opt()
            .context("Cannot compute the next publication day")?;
    }
    Ok(day.and_time(topic.times[0]))
}

fn topic_status(db: &Connection, topic: &Topic, now: DateTime<Tz>) -> Result<Vec<String>> {
    let mut stmt =
        db.prepare("SELECT state, count(*) FROM episodes WHERE topic=?1 GROUP BY state")?;
    let counts = stmt
        .query_map([&topic.id], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, u32>(1)?))
        })?
        .collect::<rusqlite::Result<std::collections::HashMap<_, _>>>()?;
    let count = |state: &str| counts.get(state).copied().unwrap_or_default();
    let total: u32 = counts.values().sum();
    let ready = count("ready");
    let processed = db.query_row(
        "SELECT count(*) FROM episodes WHERE topic=?1 AND audio IS NOT NULL",
        [&topic.id],
        |r| r.get::<_, u32>(0),
    )?;
    let sources = topic_sources(db, topic)?;
    let mut indexed = 0;
    for source in &sources {
        indexed += db.query_row(
            "SELECT count(*) FROM indexed_sources WHERE topic=?1 AND url=?2",
            params![topic.id, source],
            |r| r.get::<_, u32>(0),
        )?;
    }
    let mut lines = vec![
        format!("Статус темы {}", topic.id),
        format!(
            "Архивы проиндексированы: {indexed}/{}. Выпусков найдено: {total}.",
            sources.len()
        ),
        format!(
            "Аудио подготовлено всего: {processed}. Готово к публикации: {ready}/{}.",
            topic.ready_target
        ),
        format!(
            "Ждут загрузки: {}. Обрабатываются: {}.",
            count("queued"),
            count("requested")
        ),
        format!(
            "Опубликовано: {}. Ошибок загрузки: {}. Проблем с публикацией: {}.",
            count("published"),
            count("failed"),
            count("forward_failed") + count("uncertain")
        ),
    ];
    let start: Option<String> = db
        .query_row(
            "SELECT day FROM publication_start WHERE topic=?1",
            [&topic.id],
            |r| r.get(0),
        )
        .optional()?;
    if start.is_none() && ready < topic.start_ready {
        lines.push(format!(
            "Первый пост ещё не назначен. До старта нужно {} аудио.",
            topic.start_ready - ready
        ));
    } else {
        let day = match start {
            Some(day) => day.parse::<NaiveDate>()?,
            None if topic.start_ready > 0 => first_full_evening(now.naive_local(), topic.times[0])?,
            None => now.date_naive(),
        };
        let slot = next_slot(db, topic, now.naive_local(), day, ready)?;
        let label = if ready > 0 {
            "Ближайшая публикация"
        } else {
            "Ближайший слот, если появится аудио"
        };
        lines.push(format!(
            "{label}: {} ({})",
            slot.format("%d.%m.%Y %H:%M"),
            now.timezone()
        ));
    }
    if count("published") > 0 {
        lines.extend(published_posts(db, topic, now.timezone(), 1)?);
    }
    Ok(lines)
}

fn post_url(topic: &Topic, post: i64) -> Option<String> {
    if let Some(name) = &topic.channel_username {
        return Some(format!("https://t.me/{name}/{post}"));
    }
    let channel = topic.channel_id.to_string();
    Some(format!(
        "https://t.me/c/{}/{post}",
        channel.strip_prefix("-100")?
    ))
}

fn published_posts(
    db: &Connection,
    topic: &Topic,
    timezone: Tz,
    limit: u32,
) -> Result<Vec<String>> {
    let mut stmt = db.prepare(
        "SELECT e.video, e.destination, d.title, d.published_at, s.slot
         FROM episodes e
         LEFT JOIN episode_details d ON d.topic=e.topic AND d.video=e.video
         LEFT JOIN slots s ON s.topic=e.topic AND s.video=e.video
         WHERE e.topic=?1 AND e.state='published'
         ORDER BY e.destination DESC, d.published_at DESC, s.slot DESC LIMIT ?2",
    )?;
    let mut rows = stmt.query(params![topic.id, limit])?;
    let mut lines = vec![format!("Последние публикации · {}", topic.id)];
    while let Some(row) = rows.next()? {
        let video: String = row.get(0)?;
        let destination: Option<i64> = row.get(1)?;
        let title: Option<String> = row.get(2)?;
        let actual: Option<i64> = row.get(3)?;
        let slot: Option<String> = row.get(4)?;
        let timestamp = actual
            .and_then(|ts| DateTime::from_timestamp(ts, 0))
            .map(|date| {
                date.with_timezone(&timezone)
                    .format("%d.%m.%Y %H:%M")
                    .to_string()
            })
            .or_else(|| {
                let date = NaiveDateTime::parse_from_str(&slot?, "%Y-%m-%d %H:%M:%S%.f").ok()?;
                Some(format!("слот {}", date.format("%d.%m.%Y %H:%M")))
            })
            .unwrap_or_else(|| "время неизвестно".into());
        let title: String = title
            .as_deref()
            .unwrap_or(&video)
            .chars()
            .take(180)
            .collect();
        let link = destination
            .and_then(|post| post_url(topic, post))
            .unwrap_or_else(|| format!("https://www.youtube.com/watch?v={video}"));
        lines.push(format!("• {timestamp} · {title}\n{link}"));
    }
    if lines.len() == 1 {
        lines.push("Публикаций пока нет.".into());
    }
    Ok(lines)
}

#[derive(Deserialize)]
struct Video {
    id: String,
    duration: Option<f64>,
    live_status: Option<String>,
    availability: Option<String>,
}

fn source_scan_command(yt_dlp: &str, source: &str, full: bool) -> tokio::process::Command {
    let uploads = format!("{}/videos", source.trim_end_matches('/'));
    let mut command = tokio::process::Command::new(yt_dlp);
    command
        .kill_on_drop(true)
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .args(["--ignore-config", "--flat-playlist", "--dump-json"]);
    if !full {
        command.args(["--playlist-end", "50"]);
    }
    command.args(["--", &uploads]);
    command
}

async fn index_source(
    db: &mut Connection,
    cfg: &Config,
    topic: &Topic,
    source: &str,
    full: bool,
) -> Result<usize> {
    let mut child = source_scan_command(&cfg.yt_dlp, source, full).spawn()?;
    let stdout = child.stdout.take().context("Missing yt-dlp stdout")?;
    let mut lines = tokio::io::BufReader::new(stdout).lines();
    let now = Utc::now().timestamp();
    let mut rank = 0;
    let mut indexed = 0;
    while let Some(line) = lines.next_line().await? {
        rank += 1;
        let Ok(video) = serde_json::from_str::<Video>(&line) else {
            continue;
        };
        if !youtube_id(&video.id)
            || matches!(
                video.live_status.as_deref(),
                Some("is_live" | "is_upcoming")
            )
            || matches!(
                video.availability.as_deref(),
                Some("subscriber_only" | "premium_only" | "private" | "needs_auth")
            )
            || !video.duration.is_some_and(|seconds| {
                (f64::from(topic.min_seconds)..=f64::from(topic.max_seconds)).contains(&seconds)
            })
        {
            continue;
        }
        indexed += db.execute(
            "INSERT OR IGNORE INTO episodes(topic,video,source,discovered,rank) VALUES (?1,?2,?3,?4,?5)",
            params![topic.id, video.id, source, now, rank],
        )?;
    }
    let status = child.wait().await?;
    if !status.success() {
        bail!("yt-dlp exited with {status}");
    }
    if full {
        db.execute(
            "INSERT OR IGNORE INTO indexed_sources VALUES (?1,?2)",
            params![topic.id, source],
        )?;
    }
    Ok(indexed)
}

async fn discover(db: &mut Connection, cfg: &Config) -> Result<()> {
    let mut sources = Vec::new();
    for topic in &cfg.topics {
        for source in topic_sources(db, topic)? {
            let full = !db.query_row(
                "SELECT EXISTS(SELECT 1 FROM indexed_sources WHERE topic=?1 AND url=?2)",
                params![topic.id, source],
                |r| r.get::<_, bool>(0),
            )?;
            sources.push((topic, source, full));
        }
    }
    // Start new archives before routine refreshes of known sources.
    sources.sort_by_key(|(_, _, full)| !full);
    for (topic, source, full) in sources {
        let timeout = Duration::from_secs(if full { 15 * 60 } else { 90 });
        match tokio::time::timeout(timeout, index_source(db, cfg, topic, &source, full)).await {
            Ok(Ok(added)) if full => {
                println!("{}: indexed {source} ({added} new episodes)", topic.id)
            }
            Ok(Ok(_)) => {}
            Ok(Err(error)) => eprintln!("{}: could not index {source}: {error:#}", topic.id),
            Err(_) => eprintln!("{}: indexing timed out for {source}", topic.id),
        }
    }
    Ok(())
}

async fn prepare(db: &Connection, cfg: &Config, tg: &Telegram) -> Result<()> {
    let now = Utc::now().timestamp();
    db.execute(
        "UPDATE episodes SET state=CASE WHEN attempts>=3 THEN 'failed' ELSE 'queued' END
         WHERE state='requested' AND requested<=?1",
        [now - 45 * 60],
    )?;
    if db.query_row(
        "SELECT EXISTS(SELECT 1 FROM episodes WHERE state='requested')",
        [],
        |r| r.get::<_, bool>(0),
    )? {
        return Ok(());
    }

    for topic in &cfg.topics {
        let ready: u32 = db.query_row(
            "SELECT count(*) FROM episodes WHERE topic=?1 AND state='ready'",
            [&topic.id],
            |r| r.get(0),
        )?;
        if ready >= topic.ready_target {
            continue;
        }
        let video = db.query_row(
            "SELECT video FROM episodes e WHERE topic=?1 AND state='queued'
             ORDER BY COALESCE((SELECT max(requested) FROM episodes
                        WHERE topic=e.topic AND source=e.source),0), discovered DESC, rank, video LIMIT 1",
            [&topic.id], |r| r.get::<_, String>(0),
        ).optional()?;
        let Some(video) = video else { continue };
        db.execute(
            "UPDATE episodes SET state='requested', requested=?3, attempts=attempts+1 WHERE topic=?1 AND video=?2",
            params![topic.id, video, now],
        )?;
        let command = format!("/sleepaudio@{}", cfg.media_bot_username);
        if let Err(error) = tg
            .call(
                "sendMessage",
                json!({
                    "chat_id": cfg.service_chat_id,
                    "text": format!("{command} {}:{video} https://www.youtube.com/watch?v={video}", topic.id),
                    "entities": [{"type":"bot_command","offset":0,"length":command.len()}]
                }),
            )
            .await
        {
            eprintln!("{}: {error}", topic.id);
        }
        break;
    }
    Ok(())
}

fn apply_update(db: &Connection, cfg: &Config, update: &Value) -> Result<()> {
    let Some(update_id) = update["update_id"].as_i64() else {
        return Ok(());
    };
    let tx = db.unchecked_transaction()?;
    let message = &update["message"];
    let command = &message["reply_to_message"];
    if message["chat"]["id"].as_i64() == Some(cfg.service_chat_id)
        && message["from"]["id"].as_i64() == Some(cfg.media_bot_id)
        && command["from"]["id"].as_i64()
            == Some(
                tx.query_row("SELECT value FROM settings WHERE key='bot_id'", [], |r| {
                    r.get::<_, i64>(0)
                })?,
            )
    {
        if let Some((topic, video)) = command["text"]
            .as_str()
            .and_then(|text| text.split_whitespace().nth(1))
            .and_then(|key| key.split_once(':'))
        {
            let audio = message["message_id"]
                .as_i64()
                .filter(|_| message["audio"].is_object());
            if let Some(audio) = audio {
                let updated = tx.execute(
                    "UPDATE episodes SET state='ready',audio=?3 WHERE topic=?1 AND video=?2
                     AND state IN ('queued','requested','failed')",
                    params![topic, video, audio],
                )?;
                if updated > 0 {
                    if let Some(title) = message["audio"]["title"]
                        .as_str()
                        .filter(|title| !title.is_empty())
                    {
                        tx.execute(
                            "INSERT INTO episode_details(topic,video,title) VALUES (?1,?2,?3)
                             ON CONFLICT(topic,video) DO UPDATE SET title=excluded.title",
                            params![topic, video, title],
                        )?;
                    }
                }
            } else if message["text"]
                .as_str()
                .is_some_and(|text| text.starts_with("sleepaudio error"))
            {
                tx.execute(
                    "UPDATE episodes SET state='failed' WHERE topic=?1 AND video=?2 AND state='requested'",
                    params![topic, video],
                )?;
            }
        }
    }
    tx.execute(
        "INSERT INTO settings VALUES ('offset',?1) ON CONFLICT(key) DO UPDATE SET value=max(value,excluded.value)",
        [update_id + 1],
    )?;
    tx.commit()?;
    Ok(())
}

async fn publish(db: &Connection, cfg: &Config, tg: &Telegram) -> Result<()> {
    let now = Utc::now().with_timezone(&cfg.timezone);
    let date = now.date_naive();
    for topic in &cfg.topics {
        if topic.start_ready > 0 {
            let scheduled = db
                .query_row(
                    "SELECT day FROM publication_start WHERE topic=?1",
                    [&topic.id],
                    |row| row.get::<_, String>(0),
                )
                .optional()?;
            let start = match scheduled {
                Some(start) => start.parse::<chrono::NaiveDate>()?,
                None => {
                    let ready: u32 = db.query_row(
                        "SELECT count(*) FROM episodes WHERE topic=?1 AND state='ready'",
                        [&topic.id],
                        |row| row.get(0),
                    )?;
                    if ready < topic.start_ready {
                        continue;
                    }
                    let start = first_full_evening(now.naive_local(), topic.times[0])?;
                    db.execute(
                        "INSERT INTO publication_start VALUES (?1,?2)",
                        params![topic.id, start.to_string()],
                    )?;
                    println!("{}: {ready} episodes ready, starting {start}", topic.id);
                    start
                }
            };
            if date < start {
                continue;
            }
        }
        let Some(time) = topic.times.iter().rev().find(|time| **time <= now.time()) else {
            continue;
        };
        let slot_time = date.and_time(*time);
        if now.naive_local() - slot_time >= chrono::Duration::minutes(40) {
            continue;
        }
        match reserve_episode(db, topic, Some(&slot_time.to_string()))? {
            Reservation::Occupied => {}
            Reservation::Empty => {
                let first = db.execute(
                    "INSERT OR IGNORE INTO alerts VALUES (?1,?2)",
                    params![topic.id, date.to_string()],
                )? > 0;
                if first {
                    tg.notice(
                        cfg.service_chat_id,
                        format!("{}: нет готового аудио на текущий слот", topic.id),
                    )
                    .await;
                }
            }
            Reservation::Episode(video, audio) => {
                if let Err(error) = publish_episode(db, cfg, tg, topic, &video, audio).await? {
                    tg.notice(
                        cfg.service_chat_id,
                        format!("{}: {video}: {error}", topic.id),
                    )
                    .await;
                }
            }
        }
    }
    Ok(())
}

enum Reservation {
    Occupied,
    Empty,
    Episode(String, i64),
}

fn reserve_episode(db: &Connection, topic: &Topic, slot: Option<&str>) -> Result<Reservation> {
    let tx = Transaction::new_unchecked(db, TransactionBehavior::Immediate)?;
    if let Some(slot) = slot {
        let occupied: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM slots WHERE topic=?1 AND slot=?2)",
            params![topic.id, slot],
            |r| r.get(0),
        )?;
        if occupied {
            return Ok(Reservation::Occupied);
        }
    }
    let episode = tx.query_row(
        "SELECT video,audio FROM episodes WHERE topic=?1 AND state='ready' AND audio IS NOT NULL
         ORDER BY requested,video LIMIT 1",
        [&topic.id], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)),
    ).optional()?;
    let Some((video, audio)) = episode else {
        return Ok(Reservation::Empty);
    };
    if let Some(slot) = slot {
        tx.execute(
            "INSERT INTO slots VALUES (?1,?2,?3)",
            params![topic.id, slot, video],
        )?;
    }
    tx.execute(
        "UPDATE episodes SET state='forwarding' WHERE topic=?1 AND video=?2",
        params![topic.id, video],
    )?;
    tx.commit()?;
    Ok(Reservation::Episode(video, audio))
}

fn mark_publication_error(
    db: &Connection,
    topic: &Topic,
    video: &str,
    error: &CallError,
) -> Result<()> {
    let state = match error {
        CallError::Rejected(_) => "forward_failed",
        CallError::Uncertain => "uncertain",
    };
    db.execute(
        "UPDATE episodes SET state=?3 WHERE topic=?1 AND video=?2",
        params![topic.id, video, state],
    )?;
    Ok(())
}

async fn publish_episode(
    db: &Connection,
    cfg: &Config,
    tg: &Telegram,
    topic: &Topic,
    video: &str,
    audio: i64,
) -> Result<std::result::Result<Option<i64>, CallError>> {
    let photo = tg
        .call(
            "sendPhoto",
            json!({
                "chat_id": topic.channel_id,
                "photo": format!("https://i.ytimg.com/vi/{video}/hqdefault.jpg"),
                "disable_notification": true
            }),
        )
        .await
        .and_then(|message| message["message_id"].as_i64().ok_or(CallError::Uncertain));
    let photo_post = match photo {
        Ok(post) => post,
        Err(error) => {
            mark_publication_error(db, topic, video, &error)?;
            let error = match error {
                CallError::Rejected(reason) => CallError::Rejected(format!("обложка: {reason}")),
                CallError::Uncertain => CallError::Uncertain,
            };
            return Ok(Err(error));
        }
    };
    // The existing cover table requires an audio ID. Zero means no audio has been sent yet.
    db.execute(
        "INSERT INTO episode_covers(topic,video,audio_post,state,photo_post) VALUES (?1,?2,0,'sent',?3)
         ON CONFLICT(topic,video) DO UPDATE SET audio_post=0,state='sent',photo_post=excluded.photo_post",
        params![topic.id, video, photo_post],
    )?;
    match tg
        .call(
            "forwardMessage",
            json!({
                "chat_id":topic.channel_id, "from_chat_id":cfg.service_chat_id, "message_id":audio
            }),
        )
        .await
    {
        Ok(message) => {
            let tx = db.unchecked_transaction()?;
            let post = message["message_id"].as_i64();
            tx.execute(
                "UPDATE episodes SET state='published',destination=?3 WHERE topic=?1 AND video=?2",
                params![topic.id, video, post],
            )?;
            tx.execute(
                "INSERT INTO episode_details(topic,video,published_at) VALUES (?1,?2,?3)
                 ON CONFLICT(topic,video) DO UPDATE SET published_at=excluded.published_at",
                params![
                    topic.id,
                    video,
                    message["date"]
                        .as_i64()
                        .unwrap_or_else(|| Utc::now().timestamp())
                ],
            )?;
            if let Some(post) = post {
                tx.execute(
                    "UPDATE episode_covers SET audio_post=?3 WHERE topic=?1 AND video=?2",
                    params![topic.id, video, post],
                )?;
            }
            tx.commit()?;
            println!("{}: published {video}", topic.id);
            Ok(Ok(post))
        }
        Err(error) => {
            mark_publication_error(db, topic, video, &error)?;
            if matches!(error, CallError::Rejected(_)) {
                match tg
                    .call(
                        "deleteMessage",
                        json!({"chat_id":topic.channel_id,"message_id":photo_post}),
                    )
                    .await
                {
                    Ok(_) => {
                        db.execute(
                            "UPDATE episode_covers SET state='removed' WHERE topic=?1 AND video=?2",
                            params![topic.id, video],
                        )?;
                    }
                    Err(cleanup) => {
                        tg.notice(
                            cfg.service_chat_id,
                            format!(
                                "{}: не удалось убрать обложку выпуска {video}: {cleanup}",
                                topic.id
                            ),
                        )
                        .await;
                    }
                }
            }
            Ok(Err(error))
        }
    }
}

async fn publish_manually(
    db: &Connection,
    cfg: &Config,
    tg: &Telegram,
    topic: &Topic,
) -> Result<String> {
    let Reservation::Episode(video, audio) = reserve_episode(db, topic, None)? else {
        return Ok(format!("{}: готовых рассказов пока нет.", topic.id));
    };
    let reply = match publish_episode(db, cfg, tg, topic, &video, audio).await? {
        Ok(post) => {
            let link = post.and_then(|post| post_url(topic, post));
            match link {
                Some(link) => format!("Опубликовано вне расписания · {}\n{link}", topic.id),
                None => format!("Опубликовано вне расписания · {}", topic.id),
            }
        }
        Err(CallError::Uncertain) => format!(
            "{}: Telegram не подтвердил публикацию. Проверьте канал.",
            topic.id
        ),
        Err(error) => format!("{}: публикация отклонена. {error}", topic.id),
    };
    Ok(reply)
}

#[tokio::main]
async fn main() -> Result<()> {
    match dotenvy::from_path(".env") {
        Ok(()) => {}
        Err(error) if error.not_found() => {}
        Err(_) => bail!("Could not load .env. Check the file format and permissions."),
    }
    let path = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "config.json".into());
    let mut cfg: Config = serde_json::from_str(&std::fs::read_to_string(path)?)?;
    cfg.validate()?;
    let token = std::env::var("TG_BOT_TOKEN")
        .or_else(|_| std::env::var("SLEEP_BOT_TOKEN"))
        .context("Set TG_BOT_TOKEN in .env or in the process environment")?;
    let base =
        std::env::var("SLEEP_BOT_API_BASE").unwrap_or_else(|_| "https://api.telegram.org".into());
    let tg = Telegram {
        client: Client::builder().timeout(Duration::from_secs(35)).build()?,
        base: format!("{}/bot{token}", base.trim_end_matches('/')),
    };
    let db = open_db(&cfg.database)?;
    let bot = tg
        .call("getMe", json!({}))
        .await
        .map_err(|e| anyhow::anyhow!("{e}"))?;
    let bot_id = bot["id"].as_i64().context("getMe returned no bot ID")?;
    let bot_username = bot["username"]
        .as_str()
        .context("getMe returned no username")?;
    if let Err(error) = tg.call("setMyCommands", admin_ui::commands()).await {
        eprintln!("Could not register the Telegram menu: {error}");
    }
    db.execute(
        "INSERT OR REPLACE INTO settings VALUES ('bot_id',?1)",
        [bot_id],
    )?;
    if db.execute(
        "UPDATE episodes SET state='uncertain' WHERE state='forwarding'",
        [],
    )? > 0
    {
        tg.notice(
            cfg.service_chat_id,
            "После перезапуска есть пересылки с неизвестным результатом. Проверьте канал.".into(),
        )
        .await;
    }

    let discovery_db = cfg.database.clone();
    let cfg = std::sync::Arc::new(cfg);
    let discovery_cfg = cfg.clone();
    let source_changed = std::sync::Arc::new(tokio::sync::Notify::new());
    let wake_discovery = source_changed.clone();
    tokio::spawn(async move {
        loop {
            let result = async {
                let mut db = open_db(&discovery_db)?;
                discover(&mut db, &discovery_cfg).await
            }
            .await;
            if let Err(error) = result {
                eprintln!("Discovery: {error:#}");
            }
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_secs(1800)) => {}
                _ = wake_discovery.notified() => {}
            }
        }
    });

    loop {
        publish(&db, &cfg, &tg).await?;
        prepare(&db, &cfg, &tg).await?;
        let offset = db
            .query_row("SELECT value FROM settings WHERE key='offset'", [], |r| {
                r.get::<_, i64>(0)
            })
            .optional()?
            .unwrap_or(0);
        match tg
            .call(
                "getUpdates",
                json!({"offset":offset,"timeout":15,"allowed_updates":["message","callback_query"]}),
            )
            .await
        {
            Ok(updates) => {
                for update in updates.as_array().context("getUpdates returned no array")? {
                    let callback = &update["callback_query"];
                    let reply = if let Some(callback_id) = callback["id"].as_str() {
                        let reply = admin_ui::callback(&db, &cfg, callback, bot_username)?;
                        if let Err(error) = tg.call("answerCallbackQuery", json!({"callback_query_id": callback_id})).await {
                            eprintln!("Could not acknowledge menu button: {error}");
                        }
                        reply
                    } else {
                        let message = &update["message"];
                        match admin_ui::message(&db, &cfg, message, bot_id, bot_username)? {
                            Some(reply) => Some(reply),
                            None => admin_command(&db, &cfg, message, bot_username)?,
                        }
                    };
                    apply_update(&db, &cfg, update)?;
                    if let Some(mut reply) = reply {
                        if let Some(topic_id) = &reply.publish_topic {
                            let topic = cfg
                                .topics
                                .iter()
                                .find(|topic| &topic.id == topic_id)
                                .context("Manual publication selected an unknown topic")?;
                            reply
                                .lines
                                .push(publish_manually(&db, &cfg, &tg, topic).await?);
                        }
                        if reply.refresh {
                            source_changed.notify_one();
                        }
                        let mut text = String::new();
                        for line in reply.lines {
                            if !text.is_empty() && text.len() + line.len() + 1 > 3800 {
                                tg.notice(reply.chat, std::mem::take(&mut text)).await;
                            }
                            if !text.is_empty() {
                                text.push('\n');
                            }
                            text.push_str(&line);
                        }
                        tg.reply(reply.chat, text, reply.markup).await;
                    }
                }
            }
            Err(error) => {
                eprintln!("{error}");
                tokio::time::sleep(Duration::from_secs(5)).await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn manual_publication_requires_admin_and_leaves_scheduled_slot_available() -> Result<()> {
        let mut cfg: Config = serde_json::from_str(include_str!("../config.example.json"))?;
        cfg.source_admin_ids = vec![42];
        let topic = &cfg.topics[0];
        let db = open_db(":memory:")?;
        let mut msg = json!({
            "from": {"id": 99, "is_bot": false},
            "chat": {"id": cfg.service_chat_id, "type": "group"},
            "text": "/publish@NaNochAudioBot horror"
        });
        assert!(admin_command(&db, &cfg, &msg, "NaNochAudioBot")?.is_none());
        msg["from"]["id"] = json!(42);
        let reply = admin_command(&db, &cfg, &msg, "NaNochAudioBot")?.unwrap();
        assert_eq!(reply.publish_topic.as_deref(), Some("horror"));
        assert!(matches!(
            reserve_episode(&db, topic, None)?,
            Reservation::Empty
        ));
        db.execute(
            "INSERT INTO episodes(topic,video,source,discovered,rank,state,requested,audio)
             VALUES ('horror','abcdefghijk','test',1,0,'ready',1,10),
                    ('horror','ABCDEFGHIJK','test',1,1,'ready',2,11)",
            [],
        )?;
        assert!(matches!(
            reserve_episode(&db, topic, None)?,
            Reservation::Episode(video, 10) if video == "abcdefghijk"
        ));
        let slots: u32 = db.query_row("SELECT count(*) FROM slots", [], |row| row.get(0))?;
        assert_eq!(slots, 0);
        assert!(matches!(
            reserve_episode(&db, topic, Some("2026-12-06 20:00:00"))?,
            Reservation::Episode(video, 11) if video == "ABCDEFGHIJK"
        ));
        assert!(matches!(
            reserve_episode(&db, topic, Some("2026-12-06 20:00:00"))?,
            Reservation::Occupied
        ));
        Ok(())
    }

    #[test]
    fn status_respects_start_threshold_and_occupied_slots() -> Result<()> {
        let cfg: Config = serde_json::from_str(include_str!("../config.example.json"))?;
        let topic = &cfg.topics[0];
        let db = open_db(":memory:")?;
        let now =
            DateTime::parse_from_rfc3339("2026-12-06T20:10:00+03:00")?.with_timezone(&cfg.timezone);
        assert!(topic_status(&db, topic, now)?
            .join("\n")
            .contains("нужно 28 аудио"));
        db.execute(
            "INSERT INTO publication_start VALUES ('horror','2026-12-06')",
            [],
        )?;
        db.execute(
            "INSERT INTO episodes(topic,video,source,discovered,rank,state,audio,destination)
             VALUES ('horror','abcdefghijk','test',1,0,'published',10,20),
                    ('horror','ABCDEFGHIJK','test',1,1,'ready',11,NULL)",
            [],
        )?;
        db.execute(
            "INSERT INTO slots VALUES ('horror','2026-12-06 20:00:00','abcdefghijk')",
            [],
        )?;
        let status = topic_status(&db, topic, now)?.join("\n");
        assert!(status.contains("Ближайшая публикация: 06.12.2026 20:40"));
        assert!(status.contains("слот 06.12.2026 20:00"));
        assert!(status.contains("https://t.me/c/9876543210/20"));
        Ok(())
    }

    #[test]
    fn archive_scan_is_unlimited_and_refresh_reads_latest_fifty() {
        let source = "https://www.youtube.com/@reader";
        let archive = source_scan_command("yt-dlp", source, true);
        assert!(!archive
            .as_std()
            .get_args()
            .any(|arg| arg == "--playlist-end"));
        let refresh = source_scan_command("yt-dlp", source, false);
        let args: Vec<_> = refresh.as_std().get_args().collect();
        assert!(args
            .windows(2)
            .any(|pair| pair[0] == "--playlist-end" && pair[1] == "50"));
    }

    #[test]
    fn source_commands_are_private_to_admins_and_deduplicate_channel_links() -> Result<()> {
        let mut cfg: Config = serde_json::from_str(include_str!("../config.example.json"))?;
        cfg.source_admin_ids = vec![42];
        let db = open_db(":memory:")?;
        let mut message = json!({
            "chat": {"id": 42, "type": "private"},
            "from": {"id": 99, "is_bot": false},
            "text": "/addsource horror https://m.youtube.com/@NightReader/videos?si=example"
        });
        assert!(admin_command(&db, &cfg, &message, "NaNochAudioBot")?.is_none());
        message["from"]["id"] = json!(42);
        assert!(
            admin_command(&db, &cfg, &message, "NaNochAudioBot")?
                .unwrap()
                .refresh
        );
        message["text"] = json!("/addsource horror @NightReader");
        assert!(
            !admin_command(&db, &cfg, &message, "NaNochAudioBot")?
                .unwrap()
                .refresh
        );
        message["text"] = json!("/addsource horror https://example.com/@other");
        assert!(
            !admin_command(&db, &cfg, &message, "NaNochAudioBot")?
                .unwrap()
                .refresh
        );
        message["text"] = json!("/sources horror");
        let reply = admin_command(&db, &cfg, &message, "NaNochAudioBot")?.unwrap();
        assert_eq!(reply.lines.len(), cfg.topics[0].sources.len() + 2);
        assert_eq!(
            reply.lines.last().unwrap(),
            "https://www.youtube.com/@nightreader"
        );
        Ok(())
    }

    #[test]
    fn only_a_reply_from_the_configured_media_bot_can_ready_an_episode() -> Result<()> {
        let mut cfg: Config = serde_json::from_str(include_str!("../config.example.json"))?;
        cfg.validate()?;
        let db = open_db(":memory:")?;
        db.execute("INSERT INTO settings VALUES ('bot_id',10)", [])?;
        db.execute(
            "INSERT INTO episodes(topic,video,source,discovered,rank,state)
             VALUES ('horror','abcdefghijk','test',1,0,'requested')",
            [],
        )?;

        let mut update = json!({
            "update_id": 1,
            "message": {
                "message_id": 21,
                "chat": {"id": cfg.service_chat_id},
                "from": {"id": 999},
                "audio": {"file_id": "test"},
                "reply_to_message": {
                    "from": {"id": 10},
                    "text": format!("/sleepaudio@{} horror:abcdefghijk https://www.youtube.com/watch?v=abcdefghijk", cfg.media_bot_username)
                }
            }
        });
        let state = || {
            db.query_row("SELECT state,audio FROM episodes", [], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, Option<i64>>(1)?))
            })
        };
        apply_update(&db, &cfg, &update)?;
        assert_eq!(state()?, ("requested".into(), None));

        update["message"]["from"]["id"] = json!(cfg.media_bot_id);
        update["update_id"] = json!(2);
        apply_update(&db, &cfg, &update)?;
        assert_eq!(state()?, ("ready".into(), Some(21)));

        update["message"]["message_id"] = json!(22);
        update["update_id"] = json!(3);
        apply_update(&db, &cfg, &update)?;
        assert_eq!(state()?, ("ready".into(), Some(21)));
        Ok(())
    }
}
