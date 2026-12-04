"""بيقرأ topic alerts ويبعت رسالة Telegram (مع منع التكرار لنفس القاعدة+المصدر لمدة 5 دقايق).
python detection/telegram_notifier.py          (محتاج TELEGRAM_BOT_TOKEN و TELEGRAM_CHAT_ID في .env)
"""
import json
import os
import sys
import time
from pathlib import Path

import requests
from confluent_kafka import Consumer
from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().parents[1] / ".env")
TOKEN = os.getenv("TELEGRAM_BOT_TOKEN")
CHAT = os.getenv("TELEGRAM_CHAT_ID")
DEDUP_SECONDS = 300
ICON = {"critical": "🚨", "high": "🔴", "medium": "🟠", "low": "🟡"}


def format_alert(a: dict) -> str:
    return (f"{ICON.get(a.get('severity'), '⚠️')} {a.get('rule')} [{a.get('severity')}]\n"
            f"src: {a.get('src_ip')}\nwindow: {a.get('window_start')} → {a.get('window_end')}\n"
            f"{a.get('details')}")


def main():
    if not TOKEN or not CHAT:
        sys.exit("حط TELEGRAM_BOT_TOKEN و TELEGRAM_CHAT_ID في .env")
    c = Consumer({"bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
                  "group.id": "telegram-notifier", "auto.offset.reset": "latest"})
    c.subscribe(["alerts"])
    seen: dict = {}
    print("[notifier] listening on topic alerts ...", flush=True)
    while True:
        msg = c.poll(1.0)
        if msg is None or msg.error():
            continue
        try:
            a = json.loads(msg.value())
        except ValueError:
            continue
        key = (a.get("rule"), a.get("src_ip"))
        if time.time() - seen.get(key, 0) < DEDUP_SECONDS:
            continue
        seen[key] = time.time()
        r = requests.post(f"https://api.telegram.org/bot{TOKEN}/sendMessage",
                          json={"chat_id": CHAT, "text": format_alert(a)}, timeout=10)
        print("[notifier]", r.status_code, key, flush=True)


if __name__ == "__main__":
    main()
