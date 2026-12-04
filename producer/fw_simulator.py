"""محاكي FortiGate: traffic logs + VPN events مع حقن هجمات، إلى Kafka (topic: fw_logs).

--inject-every 60  = كل ~60 ثانية بيحقن هجمة عشوائية.
--attack portscan  = حقن هجمة واحدة محددة ثم يكمل عادي.
"""
import argparse
import os
import random
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from fw_format import random_ip, traffic_log, vpn_log  # noqa: E402

USERS = ["ahmed", "mona", "youssef", "sara", "omar", "laila", "khaled", "nour"]
INTERNAL = [f"192.168.10.{i}" for i in range(10, 60)]
EXTERNAL = ["8.8.8.8", "1.1.1.1", "142.250.180.14", "104.16.132.229", "151.101.1.69"]
COMMON_PORTS = [(443, 6), (80, 6), (53, 17), (22, 6), (123, 17), (3389, 6)]


def now():
    return datetime.now(timezone.utc).replace(tzinfo=None)


def benign(rng):
    if rng.random() < 0.12:
        user = rng.choice(USERS)
        ev = rng.choices(["login_success", "logout", "login_failed"], [0.6, 0.35, 0.05])[0]
        return [vpn_log(now(), user, random_ip(rng, "41.35.20"), ev, "BENIGN")]
    port, proto = rng.choice(COMMON_PORTS)
    action = "deny" if rng.random() < 0.07 else "accept"
    return [traffic_log(now(), rng.choice(INTERNAL), rng.randint(1024, 65000),
                        rng.choice(EXTERNAL), port, proto, action,
                        rng.randint(60, 50000), rng.randint(60, 200000),
                        rng.randint(1, 40), rng.randint(1, 40), rng.randint(0, 120), "BENIGN")]


def attack_portscan(rng):
    src = random_ip(rng, "198.51.100")
    return [traffic_log(now(), src, rng.randint(1024, 65000), "192.168.10.5", p, 6, "deny",
                        60, 0, 1, 0, 0, "PortScan") for p in rng.sample(range(1, 10000), 250)]


def attack_horizontal_portscan(rng):
    src = random_ip(rng, "198.51.100")
    return [traffic_log(now(), src, rng.randint(1024, 65000), f"192.168.10.{host}", 443, 6,
                        "accept", 60, 500, 1, 1, 0, "HorizontalPortScan")
            for host in range(1, 251)]


def attack_bruteforce(rng):
    src = random_ip(rng, "198.51.100")
    return [vpn_log(now(), rng.choice(USERS), src, "login_failed", "BruteForce") for _ in range(40)]


def attack_blocked_spike(rng):
    src = random_ip(rng, "198.51.100")
    return [traffic_log(now(), src, rng.randint(1024, 65000), "192.168.10.8", 443, 6, "deny",
                        60, 0, 1, 0, 0, "BlockedSpike") for _ in range(120)]


ATTACKS = {
    "portscan": attack_portscan,
    "horizontal_portscan": attack_horizontal_portscan,
    "bruteforce": attack_bruteforce,
    "blocked_spike": attack_blocked_spike,
}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rate", type=float, default=20, help="events/sec للـ traffic العادي")
    ap.add_argument("--duration", type=int, default=0, help="ثواني (0 = بلا نهاية)")
    ap.add_argument("--attack", choices=list(ATTACKS), help="حقن هجمة واحدة في البداية")
    ap.add_argument("--inject-every", type=int, default=0, help="ثواني بين الهجمات العشوائية")
    ap.add_argument("--stdout", action="store_true", help="اطبع بدل ما تبعت لـ Kafka")
    ap.add_argument("--topic", default="fw_logs")
    ap.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    ap.add_argument("--seed", type=int, default=None)
    args = ap.parse_args()

    rng = random.Random(args.seed)
    prod = None
    if not args.stdout:
        from confluent_kafka import Producer
        prod = Producer({"bootstrap.servers": args.bootstrap, "linger.ms": 20})

    def emit(lines):
        for ln in lines:
            if prod:
                prod.produce(args.topic, ln.encode())
            else:
                print(ln)
        if prod:
            prod.poll(0)

    start = last_attack = time.monotonic()
    if args.attack:
        emit(ATTACKS[args.attack](rng))
    while args.duration == 0 or time.monotonic() - start < args.duration:
        emit(benign(rng))
        if args.inject_every and time.monotonic() - last_attack > args.inject_every:
            name = rng.choice(list(ATTACKS))
            print(f"[sim] injecting {name}", file=sys.stderr, flush=True)
            emit(ATTACKS[name](rng))
            last_attack = time.monotonic()
        time.sleep(1.0 / args.rate)
    if prod:
        prod.flush()


if __name__ == "__main__":
    main()
