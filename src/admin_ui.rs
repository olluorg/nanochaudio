use crate::{admin_chat, admin_command_text, canonical_source, AdminReply, Config, Topic};
use anyhow::Result;
use chrono::Utc;
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::{json, Value};

const SESSION_SECONDS: i64 = 10 * 60;

pub(super) fn commands() -> Value {
    json!({"commands":[{"command":"menu","description":"Открыть управление каналами"}]})
}

fn button(text: &str, data: impl Into<String>) -> Value {
    json!({"text": text, "callback_data": data.into()})
}

fn keyboard(rows: Vec<Vec<Value>>) -> Value {
    json!({"inline_keyboard": rows})
}

fn topic_name(topic: &Topic) -> &str {
    topic
        .name
        .as_deref()
        .filter(|name| !name.is_empty())
        .unwrap_or(&topic.id)
}

fn menu(cfg: &Config, chat: i64) -> AdminReply {
    let mut reply = AdminReply::new(chat);
    reply.lines.push("Выберите тему".into());
    reply.markup = Some(keyboard(
        cfg.topics
            .iter()
            .map(|topic| vec![button(topic_name(topic), format!("ui:topic:{}", topic.id))])
            .collect(),
    ));
    reply
}

fn topic_menu(topic: &Topic, chat: i64) -> AdminReply {
    let mut reply = AdminReply::new(chat);
    reply.lines.push(topic_name(topic).into());
    reply.markup = Some(keyboard(vec![
        vec![
            button("Статус", format!("ui:status:{}", topic.id)),
            button("История", format!("ui:history:{}", topic.id)),
        ],
        vec![
            button("Источники", format!("ui:sources:{}", topic.id)),
            button("Добавить источник", format!("ui:add:{}", topic.id)),
        ],
        vec![button(
            "Опубликовать сейчас",
            format!("ui:publish:{}", topic.id),
        )],
        vec![button("К темам", "ui:menu")],
    ]));
    reply
}

fn prompt(topic: &Topic) -> String {
    format!(
        "Пришлите ссылку или @username YouTube-канала для темы «{}».",
        topic_name(topic)
    )
}

fn force_reply(reply: &mut AdminReply, topic: &Topic) {
    reply.lines.insert(0, prompt(topic));
    reply.markup =
        Some(json!({"force_reply":true,"input_field_placeholder":"Ссылка на YouTube-канал"}));
}

fn clear_session(db: &Connection, chat: i64, user: i64) -> Result<()> {
    db.execute(
        "DELETE FROM admin_ui_sessions WHERE chat_id=?1 AND user_id=?2",
        params![chat, user],
    )?;
    Ok(())
}

pub(super) fn message(
    db: &Connection,
    cfg: &Config,
    message: &Value,
    bot_id: i64,
    bot_username: &str,
) -> Result<Option<AdminReply>> {
    let Some((chat, user)) = admin_chat(cfg, &message["from"], &message["chat"]) else {
        return Ok(None);
    };
    let Some(text) = message["text"].as_str().map(str::trim) else {
        return Ok(None);
    };
    if let Some(head) = text
        .split_whitespace()
        .next()
        .filter(|head| head.starts_with('/'))
    {
        let (command, target) = head.split_once('@').unwrap_or((head, bot_username));
        if target.eq_ignore_ascii_case(bot_username) && matches!(command, "/start" | "/menu") {
            clear_session(db, chat, user)?;
            return Ok(Some(menu(cfg, chat)));
        }
        return Ok(None);
    }

    let topic_id: Option<String> = db.query_row(
        "SELECT topic FROM admin_ui_sessions WHERE chat_id=?1 AND user_id=?2 AND action='add' AND expires_at>=?3",
        params![chat, user, Utc::now().timestamp()],
        |r| r.get(0),
    ).optional()?;
    let Some(topic) = cfg
        .topics
        .iter()
        .find(|topic| Some(&topic.id) == topic_id.as_ref())
    else {
        return Ok(None);
    };
    let original = &message["reply_to_message"];
    if chat == cfg.service_chat_id
        && (original["from"]["id"].as_i64() != Some(bot_id)
            || !original["text"]
                .as_str()
                .is_some_and(|text| text.starts_with(&prompt(topic))))
    {
        return Ok(None);
    }
    let mut reply = AdminReply::new(chat);
    if text.split_whitespace().count() == 1 && canonical_source(text).is_some() {
        let result = admin_command_text(
            db,
            cfg,
            chat,
            &format!("/addsource {} {text}", topic.id),
            bot_username,
        )?;
        clear_session(db, chat, user)?;
        if let Some(mut reply) = result {
            reply.markup = Some(keyboard(vec![vec![button(
                "К теме",
                format!("ui:topic:{}", topic.id),
            )]]));
            return Ok(Some(reply));
        }
    }
    reply
        .lines
        .push("Подойдут @username или ссылка на YouTube-канал.".into());
    force_reply(&mut reply, topic);
    Ok(Some(reply))
}

pub(super) fn callback(
    db: &Connection,
    cfg: &Config,
    callback: &Value,
    bot_username: &str,
) -> Result<Option<AdminReply>> {
    let Some((chat, user)) = admin_chat(cfg, &callback["from"], &callback["message"]["chat"])
    else {
        return Ok(None);
    };
    let Some(data) = callback["data"]
        .as_str()
        .and_then(|data| data.strip_prefix("ui:"))
    else {
        return Ok(None);
    };
    if data == "menu" {
        clear_session(db, chat, user)?;
        return Ok(Some(menu(cfg, chat)));
    }
    let Some((action, value)) = data.split_once(':') else {
        return Ok(None);
    };
    if matches!(action, "yes" | "no") {
        let topic: Option<String> = db.query_row(
            "DELETE FROM admin_ui_sessions
             WHERE chat_id=?1 AND user_id=?2 AND action='publish' AND nonce=?3 AND expires_at>=?4 RETURNING topic",
            params![chat, user, value, Utc::now().timestamp()],
            |r| r.get(0),
        ).optional()?;
        let mut reply = AdminReply::new(chat);
        match (topic, action) {
            (Some(topic), "yes") if cfg.topics.iter().any(|entry| entry.id == topic) => {
                reply.publish_topic = Some(topic);
            }
            (Some(_), "no") => reply.lines.push("Публикация отменена.".into()),
            _ => reply
                .lines
                .push("Подтверждение уже использовано или истекло.".into()),
        }
        reply.markup = Some(keyboard(vec![vec![button("К темам", "ui:menu")]]));
        return Ok(Some(reply));
    }

    let Some(topic) = cfg.topics.iter().find(|topic| topic.id == value) else {
        return Ok(Some(menu(cfg, chat)));
    };
    let command = match action {
        "topic" => {
            clear_session(db, chat, user)?;
            return Ok(Some(topic_menu(topic, chat)));
        }
        "status" => "/status",
        "history" => "/published",
        "sources" => "/sources",
        "add" | "publish" => {
            let Some(nonce) = callback["id"].as_str().filter(|id| id.len() <= 48) else {
                return Ok(None);
            };
            db.execute(
                "INSERT INTO admin_ui_sessions VALUES (?1,?2,?3,?4,?5,?6)
                 ON CONFLICT(chat_id,user_id) DO UPDATE SET action=excluded.action,topic=excluded.topic,
                     nonce=excluded.nonce,expires_at=excluded.expires_at",
                params![chat, user, action, topic.id, nonce, Utc::now().timestamp() + SESSION_SECONDS],
            )?;
            let mut reply = AdminReply::new(chat);
            if action == "add" {
                force_reply(&mut reply, topic);
            } else {
                reply.lines.push(format!(
                    "Опубликовать один готовый выпуск в теме «{}» вне расписания?",
                    topic_name(topic)
                ));
                reply.markup = Some(keyboard(vec![vec![
                    button("Опубликовать", format!("ui:yes:{nonce}")),
                    button("Отмена", format!("ui:no:{nonce}")),
                ]]));
            }
            return Ok(Some(reply));
        }
        _ => return Ok(None),
    };
    let mut reply = admin_command_text(
        db,
        cfg,
        chat,
        &format!("{command} {}", topic.id),
        bot_username,
    )?;
    if let Some(reply) = &mut reply {
        reply.markup = Some(keyboard(vec![vec![button(
            "К теме",
            format!("ui:topic:{}", topic.id),
        )]]));
    }
    Ok(reply)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::open_db;

    fn setup() -> Result<(Connection, Config)> {
        let mut cfg: Config = serde_json::from_str(include_str!("../config.example.json"))?;
        cfg.source_admin_ids = vec![42, 43];
        Ok((open_db(":memory:")?, cfg))
    }

    #[test]
    fn publishing_from_menu_requires_a_single_confirmation_from_the_same_admin() -> Result<()> {
        let (db, cfg) = setup()?;
        let mut event = json!({
            "id": "nonce", "data": "ui:publish:horror",
            "from": {"id":42,"is_bot":false},
            "message": {"chat":{"id":cfg.service_chat_id,"type":"group"}}
        });
        let confirmation = callback(&db, &cfg, &event, "NaNochAudioBot")?.unwrap();
        assert!(confirmation.publish_topic.is_none());
        assert_eq!(
            confirmation.markup.unwrap()["inline_keyboard"][0][0]["callback_data"],
            "ui:yes:nonce"
        );
        event["data"] = json!("ui:yes:nonce");
        event["from"]["id"] = json!(43);
        assert!(callback(&db, &cfg, &event, "NaNochAudioBot")?
            .unwrap()
            .publish_topic
            .is_none());
        event["from"]["id"] = json!(42);
        assert_eq!(
            callback(&db, &cfg, &event, "NaNochAudioBot")?
                .unwrap()
                .publish_topic
                .as_deref(),
            Some("horror")
        );
        assert!(callback(&db, &cfg, &event, "NaNochAudioBot")?
            .unwrap()
            .publish_topic
            .is_none());
        Ok(())
    }

    #[test]
    fn adding_sources_from_the_group_requires_a_reply_to_the_prompt() -> Result<()> {
        let (db, cfg) = setup()?;
        let event = json!({
            "id":"nonce", "data":"ui:add:horror",
            "from":{"id":42,"is_bot":false},
            "message":{"chat":{"id":cfg.service_chat_id,"type":"group"}}
        });
        let reply = callback(&db, &cfg, &event, "NaNochAudioBot")?.unwrap();
        assert_eq!(reply.markup.unwrap()["force_reply"], true);
        let mut input = json!({
            "from":{"id":42,"is_bot":false},
            "chat":{"id":cfg.service_chat_id,"type":"group"},
            "text":"@NightReader"
        });
        assert!(message(&db, &cfg, &input, 10, "NaNochAudioBot")?.is_none());
        input["reply_to_message"] = json!({"from":{"id":10},"text":reply.lines[0]});
        assert!(
            message(&db, &cfg, &input, 10, "NaNochAudioBot")?
                .unwrap()
                .refresh
        );
        assert!(message(&db, &cfg, &input, 10, "NaNochAudioBot")?.is_none());
        Ok(())
    }
}
