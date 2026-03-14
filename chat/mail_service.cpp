#include "chat/mail_service.h"

#include "common/protocol/payload.h"

namespace mmo::chat {

namespace {

MailType parse_type(const std::string& value) {
    try {
        return static_cast<MailType>(std::stoi(value));
    } catch (...) {
        return MailType::kSystemReward;
    }
}

}  // namespace

MailService::MailService(
    common::storage::EventBus& event_bus,
    common::util::SnowflakeIdGenerator& mail_id_generator,
    common::mysql_client::MySqlClient& mysql)
    : event_bus_(event_bus), mail_id_generator_(mail_id_generator), mysql_(mysql) {
    event_bus_.subscribe(common::storage::Topic::kMailNotify, [this](const common::storage::Event& event) {
        persist_mail(event);
    });
}

std::uint64_t MailService::send_mail(
    std::uint64_t to_uid,
    MailType type,
    std::string title,
    std::string content,
    std::chrono::hours ttl) {
    const std::uint64_t mail_id = mail_id_generator_.next_id();
    event_bus_.publish({
        common::storage::Topic::kMailNotify,
        to_uid,
        "mail.notify",
        {
            {"mail_id", std::to_string(mail_id)},
            {"to_uid", std::to_string(to_uid)},
            {"type", std::to_string(static_cast<int>(type))},
            {"title", std::move(title)},
            {"content", std::move(content)},
            {"ttl_sec", std::to_string(std::chrono::duration_cast<std::chrono::seconds>(ttl).count())},
        },
    });
    return mail_id;
}

void MailService::batch_send(
    const std::vector<std::uint64_t>& recipients,
    MailType type,
    const std::string& title,
    const std::string& content) {
    for (std::uint64_t uid : recipients) {
        (void)send_mail(uid, type, title, content);
    }
}

std::vector<Mail> MailService::list_mail(std::uint64_t uid) const {
    std::vector<Mail> mails;
    const auto query = mysql_.query(
        "SELECT mail_id, to_uid, type, title, content, status, expire_at, created_at FROM t_mail WHERE to_uid=" +
        std::to_string(uid) + " ORDER BY created_at ASC");
    for (const auto& row : query.rows) {
        if (row.size() < 8) {
            continue;
        }
        Mail mail;
        mail.mail_id = static_cast<std::uint64_t>(std::stoull(row[0]));
        mail.to_uid = static_cast<std::uint64_t>(std::stoull(row[1]));
        mail.type = parse_type(row[2]);
        mail.title = row[3];
        mail.content = row[4];
        mail.status = static_cast<MailStatus>(std::stoi(row[5]));
        mail.expire_at = std::chrono::system_clock::time_point{std::chrono::seconds(std::stoll(row[6]))};
        mail.created_at = std::chrono::system_clock::time_point{std::chrono::seconds(std::stoll(row[7]))};
        mails.push_back(std::move(mail));
    }
    return mails;
}

bool MailService::mark_read(std::uint64_t mail_id) {
    return mysql_.execute("UPDATE t_mail SET status=1 WHERE mail_id=" + std::to_string(mail_id));
}

void MailService::persist_mail(const common::storage::Event& event) {
    Mail mail;
    mail.mail_id = common::protocol::get_u64(event.payload, "mail_id").value_or(0);
    mail.to_uid = common::protocol::get_u64(event.payload, "to_uid").value_or(0);
    mail.type = parse_type(common::protocol::get_string(event.payload, "type").value_or("1"));
    mail.title = common::protocol::get_string(event.payload, "title").value_or("");
    mail.content = common::protocol::get_string(event.payload, "content").value_or("");
    const auto ttl_sec = common::protocol::get_int(event.payload, "ttl_sec").value_or(3600);
    mail.created_at = std::chrono::system_clock::now();
    mail.expire_at = mail.created_at + std::chrono::seconds(ttl_sec);

    (void)mysql_.execute(
        "INSERT INTO t_mail(mail_id, to_uid, type, title, content, status, expire_at, created_at) VALUES(" +
        std::to_string(mail.mail_id) + "," + std::to_string(mail.to_uid) + "," +
        std::to_string(static_cast<int>(mail.type)) + ",'" + mysql_.escape(mail.title) + "','" +
        mysql_.escape(mail.content) + "'," + std::to_string(static_cast<int>(mail.status)) + "," +
        std::to_string(std::chrono::duration_cast<std::chrono::seconds>(mail.expire_at.time_since_epoch()).count()) +
        "," +
        std::to_string(std::chrono::duration_cast<std::chrono::seconds>(mail.created_at.time_since_epoch()).count()) +
        ")");
}

std::string to_string(MailStatus status) {
    switch (status) {
        case MailStatus::kUnread:
            return "unread";
        case MailStatus::kRead:
            return "read";
        case MailStatus::kClaimed:
            return "claimed";
    }
    return "unread";
}

}  // namespace mmo::chat
