"""بناء سطور syslog بصيغة FortiGate (key=value). بدون أي dependency عشان يتختبر بسهولة."""
import random
import re
from datetime import datetime

DEVNAME = "FGT-LAB-01"


def _fmt(ts: datetime, fields: dict) -> str:
    head = f'date={ts:%Y-%m-%d} time={ts:%H:%M:%S} devname="{DEVNAME}" devid="FGT60E0000000001"'
    body = " ".join(f'{k}="{v}"' if isinstance(v, str) else f"{k}={v}" for k, v in fields.items())
    return f"{head} {body}"


def traffic_log(ts, srcip, srcport, dstip, dstport, proto, action,
                sentbyte=0, rcvdbyte=0, sentpkt=1, rcvdpkt=1, duration=0, sim_label=None) -> str:
    f = {"logid": "0000000013", "type": "traffic", "subtype": "forward", "level": "notice",
         "srcip": srcip, "srcport": srcport, "dstip": dstip, "dstport": dstport,
         "proto": proto, "action": action, "sentbyte": sentbyte, "rcvdbyte": rcvdbyte,
         "sentpkt": sentpkt, "rcvdpkt": rcvdpkt, "duration": duration}
    if sim_label:
        f["sim_label"] = sim_label  # ground truth خاص بالمحاكي فقط (مش FortiGate حقيقي)
    return _fmt(ts, f)


VPN_ACTIONS = {"login_failed": "ssl-login-fail", "login_success": "tunnel-up", "logout": "tunnel-down"}


def vpn_log(ts, user, remip, vpn_event, sim_label=None) -> str:
    f = {"logid": "0101039424", "type": "event", "subtype": "vpn", "level": "information",
         "action": VPN_ACTIONS[vpn_event], "user": user, "remip": remip,
         "logdesc": "SSL VPN event"}
    if sim_label:
        f["sim_label"] = sim_label
    return _fmt(ts, f)


def parse_kv(line: str, key: str):
    """نفس الـ regex اللي Spark بيستخدمه (spark/transforms.py) عشان التيستس تثبت تطابقهم."""
    m = re.search(rf'(?:^| ){key}="?([^"\s]*)', line)
    return m.group(1) if m and m.group(1) != "" else None


def random_ip(rng: random.Random, prefix="203.0.113") -> str:
    return f"{prefix}.{rng.randint(1, 254)}"
