#!/usr/bin/env python3
"""A corpus of log documents whose text is not ASCII, made up from a seed.

    gen_scripts_corpus.py <out dir> <documents> [--files 16] [--seed 1] [--latin]

Writes <out dir>/scripts-NN.ndjson, a document a line, for
`siglake prep-ndjson`: its time, its service, its region and host, its level
and its message. Every message has letters that are not ASCII: Russian,
German, French, Spanish, Turkish, Vietnamese, Greek, Chinese, Japanese,
Korean, Arabic and Hindi, and English with signs among it (a micro sign that
is a letter, arrows, marks and an emoji that are none). The messages are
what services say of requests, connections, queues and payments, with a
request's id, a duration, a count, a user's name and a node's number put in,
so that a table of them has words in every row, words in a few rows and
words in one, as a table of logs has.

Documents come in runs of one service on one host in one language, and
their times go up through three days from 1 November 2026. The same
arguments give the same files.

--latin writes the same documents with their words in ASCII: each letter or
digit past ASCII becomes an ASCII letter and every other character past
ASCII a comma, so a document has the words it had, of as many characters.
It is what a load of the corpus is set beside, to tell what words that are
not ASCII cost from what that many words cost.
"""
import argparse
import bisect
import json
import multiprocessing
import os
import random
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import any_script  # noqa: E402

# A language's weight among the runs, the names its users have, and what its
# services say: the level and the message, with the places things are put.
LANGUAGES = [
    ("ru", 22, ["Иван", "Мария", "Алексей", "Ольга", "Дмитрий", "Наталья", "Сергей", "Елена"], [
        ("info", "Запрос {id} завершён за {ms} мс пользователем {user}"),
        ("error", "Ошибка подключения к базе данных: попытка {n} из 5, узел{h}"),
        ("info", "Пользователь {user} вошёл в систему с адреса 10.{a}.{b}.{c}"),
        ("warn", "Очередь заказов переполнена: {big} сообщений ожидают обработки"),
        ("error", "Платёж {id} отклонён банком, код {code}"),
        ("info", "Кэш обновлён: {big} ключей за {ms} мс на узел{h}"),
    ]),
    ("de", 8, ["Jürgen", "Björn", "Käthe", "Günther", "Sören", "Zoë"], [
        ("info", "Anfrage {id} für Benutzer {user} in {ms} ms abgeschlossen"),
        ("error", "Verbindung zur Datenbank fehlgeschlagen: Zeitüberschreitung nach {n} Sekunden"),
        ("warn", "Größe der Warteschlange überschritten, {big} Aufträge zurückgestellt"),
    ]),
    ("fr", 8, ["François", "Hélène", "Jérôme", "Noël", "Chloé", "Anaïs"], [
        ("info", "Requête {id} terminée en {ms} ms pour l'utilisateur {user}"),
        ("error", "Échec de la connexion à la base de données après {n} tentatives"),
        ("warn", "Paiement {id} refusé: délai dépassé, code {code}"),
    ]),
    ("es", 6, ["José", "María", "Íñigo", "Begoña", "Raúl", "Sofía"], [
        ("info", "Petición {id} completada en {ms} ms para el usuario {user}"),
        ("error", "Conexión rechazada por el servidor de autenticación, código {code}"),
        ("info", "Sesión iniciada por {user} desde 10.{a}.{b}.{c}"),
    ]),
    ("tr", 4, ["Ayşe", "Çağlar", "Gökhan", "İbrahim", "Özge", "Ümit"], [
        ("info", "İstek {id} tamamlandı, süre {ms} ms, kullanıcı {user}"),
        ("error", "Bağlantı hatası: veritabanı {n} saniyedir yanıt vermiyor"),
        ("warn", "IŞIK servisi yavaş: {ms} ms"),
    ]),
    ("vi", 4, ["Nguyễn", "Trần", "Phạm", "Hoàng", "Đặng", "Vũ"], [
        ("info", "Yêu cầu {id} hoàn thành trong {ms} ms cho người dùng {user}"),
        ("error", "Kết nối cơ sở dữ liệu thất bại sau {n} lần thử"),
    ]),
    ("el", 6, ["Γιώργος", "Μαρία", "Νίκος", "Ελένη", "Δημήτρης", "Κατερίνα"], [
        ("info", "Το αίτημα {id} ολοκληρώθηκε σε {ms} ms για τον χρήστη {user}"),
        ("error", "ΣΦΑΛΜΑ σύνδεσης με τη βάση δεδομένων, προσπάθεια {n}"),
        ("warn", "Η ουρά παραγγελιών είναι γεμάτη: {big} μηνύματα σε αναμονή"),
    ]),
    ("zh", 14, ["王伟", "李娜", "张敏", "刘洋", "陈静", "杨磊"], [
        ("info", "请求 {id} 已完成，耗时 {ms} 毫秒，用户 {user}"),
        ("error", "数据库连接失败：第 {n} 次重试，节点{h}"),
        ("warn", "订单队列已满，{big} 条消息等待处理"),
        ("info", "用户 {user} 从 10.{a}.{b}.{c} 登录成功"),
        ("error", "支付 {id} 被银行拒绝，错误码 {code}"),
    ]),
    ("ja", 8, ["佐藤", "鈴木", "高橋", "田中", "渡辺", "伊藤"], [
        ("info", "リクエスト {id} が完了しました 所要時間 {ms} ミリ秒 ユーザー {user}"),
        ("error", "データベースへの接続に失敗しました: 再試行 {n} 回目"),
        ("warn", "注文キューが満杯です、{big} 件のメッセージが待機中"),
    ]),
    ("ko", 5, ["김민준", "이서연", "박지호", "최수아", "정도윤"], [
        ("info", "요청 {id} 완료: {ms} 밀리초, 사용자 {user}"),
        ("error", "데이터베이스 연결 실패, 재시도 {n} 회"),
    ]),
    ("ar", 5, ["محمد", "فاطمة", "أحمد", "عائشة", "يوسف"], [
        ("info", "اكتمل الطلب {id} خلال {ms} مللي ثانية للمستخدم {user}"),
        ("error", "فشل الاتصال بقاعدة البيانات، المحاولة رقم {arn}"),
    ]),
    ("hi", 5, ["राहुल", "प्रिया", "अमित", "सुनीता", "विकास"], [
        ("info", "अनुरोध {id} {ms} मिलीसेकंड में पूरा हुआ, उपयोगकर्ता {user}"),
        ("error", "डेटाबेस कनेक्शन विफल: प्रयास {n}"),
    ]),
    ("en", 5, ["zoë", "renée", "søren", "łukasz"], [
        ("info", "write ok offset={big} duration={ms}.{code}µs ✓"),
        ("error", "connection dropped ⨯ code {code} after {ms}µs → retry {n}"),
        ("info", "user {user} uploaded résumé_{n}.pdf — {a} MB"),
        ("info", "deploy finished 🚀 build {id} in {ms}s"),
    ]),
]
SERVICES = ["auth", "billing", "checkout", "search", "catalog", "gateway", "notifier", "платежи", "认证服务", "カート", "주문", "envío", "größen", "αναζήτηση", "दुकान", "متجر"]
REGIONS = ["eu-central-1", "ap-northeast-1", "us-west-2", "sa-east-1"]
HOSTS = 200
DAYS = 3
ARABIC_DIGITS = {48 + d: 0x660 + d for d in range(10)}


class Latin(dict):
    """For --latin: every character past ASCII that is of a word becomes an
    ASCII letter and every other one a comma, so a document keeps its words,
    with as many characters each, in ASCII."""

    def __init__(self):
        super().__init__()
        self.firsts, self.lasts = zip(*any_script.ranges())

    def __missing__(self, code):
        if code < 128:
            to = code
        else:
            at = bisect.bisect_right(self.firsts, code) - 1
            to = 97 + code % 26 if at >= 0 and code <= self.lasts[at] else 44
        self[code] = to
        return to


def write_file(job):
    path, first, count, total, seed, latin = job
    latin = Latin() if latin else None
    rng = random.Random(seed * 1_000_003 + first)
    weights = [language[1] for language in LANGUAGES]
    span_ns = DAYS * 86_400 * 1_000_000_000
    out = []
    left = 0
    with open(path, "w", encoding="utf-8") as f:
        for at in range(first, first + count):
            if left == 0:
                left = rng.randint(20, 400)
                _, _, users, says = rng.choices(LANGUAGES, weights)[0]
                service, region, host = rng.choice(SERVICES), rng.choice(REGIONS), rng.randint(1, HOSTS)
            left -= 1
            level, message = says[rng.randrange(len(says))]
            n = rng.randint(1, 9)
            ns = at * span_ns // total
            seconds, fraction = divmod(ns, 1_000_000_000)
            day, seconds = divmod(seconds, 86_400)
            document = {
                "timestamp": "2026-11-%02dT%02d:%02d:%02d.%09dZ" % (1 + day, seconds // 3600, seconds // 60 % 60, seconds % 60, fraction),
                "service": service,
                "region": region,
                "host": {"name": "node-%03d" % host},
                "level": level,
                "message": message.format(
                    id="%08x" % rng.getrandbits(32),
                    ms=int(rng.paretovariate(1.2) * 3) % 60_000,
                    n=n,
                    arn=str(n).translate(ARABIC_DIGITS),
                    big=rng.randint(100, 99_999),
                    code=rng.randint(100, 599),
                    a=rng.randrange(256),
                    b=rng.randrange(256),
                    c=rng.randrange(256),
                    h=host,
                    user=users[rng.randrange(len(users))],
                ),
            }
            if latin is not None:
                document["service"] = document["service"].translate(latin)
                document["message"] = document["message"].translate(latin)
            out.append(json.dumps(document, ensure_ascii=False))
            if len(out) == 10_000:
                f.write("\n".join(out) + "\n")
                out.clear()
        if out:
            f.write("\n".join(out) + "\n")
    return path, count, os.path.getsize(path)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("out")
    p.add_argument("documents", type=int)
    p.add_argument("--files", type=int, default=16)
    p.add_argument("--seed", type=int, default=1)
    p.add_argument("--latin", action="store_true", help="the same documents with their words in ASCII letters")
    a = p.parse_args()
    os.makedirs(a.out, exist_ok=True)
    each = a.documents // a.files
    jobs = []
    for k in range(a.files):
        count = each if k + 1 < a.files else a.documents - each * (a.files - 1)
        jobs.append((os.path.join(a.out, "scripts-%02d.ndjson" % k), k * each, count, a.documents, a.seed, a.latin))
    with multiprocessing.Pool(min(a.files, os.cpu_count() or 1)) as pool:
        done = pool.map(write_file, jobs)
    print(json.dumps({"documents": sum(d[1] for d in done), "files": len(done), "bytes": sum(d[2] for d in done), "seed": a.seed, "days": DAYS, "latin": a.latin}))


if __name__ == "__main__":
    main()
