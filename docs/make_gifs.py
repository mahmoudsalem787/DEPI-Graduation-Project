"""Generates the animated GIFs used in README.md (illustrative diagrams, English labels)."""
import math
import os

import matplotlib
from PIL import Image, ImageDraw, ImageFont

FONT_DIR = os.path.join(matplotlib.get_data_path(), "fonts/ttf")
OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "gifs")
W, H = 960, 540
NAVY, BLUE, GREY, RED, GREEN, ORANGE = (31, 56, 100), (46, 117, 182), (110, 110, 110), (200, 40, 40), (40, 150, 70), (235, 140, 20)
C_BLUE, C_GREEN, C_YEL, C_ORG, C_PUR = (221, 235, 247), (226, 240, 217), (255, 242, 204), (252, 228, 214), (234, 220, 244)


def F(size, bold=False, mono=False):
    name = "DejaVuSansMono" if mono else "DejaVuSans"
    return ImageFont.truetype(os.path.join(FONT_DIR, name + ("-Bold" if bold else "") + ".ttf"), size)


def new(bg=(255, 255, 255)):
    img = Image.new("RGB", (W, H), bg)
    return img, ImageDraw.Draw(img)


def rbox(d, x, y, w, h, fill, outline=NAVY, r=12, width=2, dashed=False):
    d.rounded_rectangle((x, y, x + w, y + h), radius=r, fill=fill, outline=outline, width=width)
    if dashed:  # dashed look: white ticks over the border
        for i in range(x + 6, x + w - 6, 18):
            d.line((i, y, i + 7, y), fill=(255, 255, 255), width=width + 1)
            d.line((i, y + h, i + 7, y + h), fill=(255, 255, 255), width=width + 1)


def text_c(d, cx, cy, s, font, fill=NAVY):
    d.text((cx, cy), s, font=font, fill=fill, anchor="mm")


def box(d, x, y, w, h, title, sub="", fill=C_BLUE, dashed=False, glow=False, tf=17, sf=12):
    rbox(d, x, y, w, h, fill, outline=ORANGE if glow else NAVY, width=4 if glow else 2, dashed=dashed)
    text_c(d, x + w / 2, y + h * (0.36 if sub else 0.5), title, F(tf, True), NAVY)
    if sub:
        for i, line in enumerate(sub.split("\n")):
            text_c(d, x + w / 2, y + h * 0.62 + i * (sf + 3), line, F(sf), (60, 60, 60))


def arrow(d, p1, p2, color=(100, 100, 100), width=3):
    d.line((p1, p2), fill=color, width=width)
    a = math.atan2(p2[1] - p1[1], p2[0] - p1[0])
    for s in (0.45, -0.45):
        d.line((p2, (p2[0] - 13 * math.cos(a - s), p2[1] - 13 * math.sin(a - s))), fill=color, width=width)


def along(pts, u):
    """Point at fraction u (0..1) along a polyline."""
    segs = [math.dist(pts[i], pts[i + 1]) for i in range(len(pts) - 1)]
    target, total = max(0.0, min(1.0, u)) * sum(segs), 0.0
    for i, s in enumerate(segs):
        if total + s >= target or i == len(segs) - 1:
            k = 0 if s == 0 else (target - total) / s
            return (pts[i][0] + (pts[i + 1][0] - pts[i][0]) * k, pts[i][1] + (pts[i + 1][1] - pts[i][1]) * k)
        total += s


def dot(d, p, r=7, color=BLUE):
    d.ellipse((p[0] - r, p[1] - r, p[0] + r, p[1] + r), fill=color, outline=(255, 255, 255), width=2)


def title(d, t, sub=""):
    d.text((24, 16), t, font=F(24, True), fill=NAVY)
    if sub:
        d.text((24, 48), sub, font=F(14), fill=GREY)


def ease(t):
    return t * t * (3 - 2 * t)


def save(frames, name, ms=70, hold=0):
    q = [f.quantize(colors=96, method=Image.Quantize.MEDIANCUT, dither=Image.Dither.NONE) for f in frames]
    durs = [ms] * len(q)
    if hold:
        durs[-1] = hold
    q[0].save(os.path.join(OUT, name), save_all=True, append_images=q[1:], duration=durs, loop=0, optimize=True)
    print(name, os.path.getsize(os.path.join(OUT, name)) // 1024, "KB", len(q), "frames")


# ---------------------------------------------------------------- 1. architecture
def architecture():
    X, Y, BW, BH = [20, 260, 500, 740], [90, 255, 410], 190, 85
    pos = {"src": (X[0], Y[0]), "kafka": (X[1], Y[0]), "spark": (X[2], Y[0]), "adls": (X[3], Y[0]),
           "tg": (X[0], Y[1]), "ch": (X[1], Y[1]), "gr": (X[2], Y[1]), "ml": (X[3], Y[1]),
           "dbt": (X[1], Y[2]), "az": (X[2], Y[2]), "dev": (X[3], Y[2])}
    ctr = lambda k: (pos[k][0] + BW / 2, pos[k][1] + BH / 2)  # noqa: E731
    paths = [("src", "kafka", BLUE), ("kafka", "spark", BLUE), ("spark", "adls", BLUE), ("kafka", "ch", BLUE),
             ("ch", "gr", GREEN), ("adls", "ml", GREY), ("kafka", "tg", RED), ("ch", "dbt", GREY)]
    frames = []
    N = 48
    for f in range(N):
        img, d = new()
        title(d, "End-to-end data flow", "Replay + FW simulator -> Kafka -> Spark -> Delta (ADLS) / ClickHouse -> Grafana + Telegram")
        for a, b, c in paths:
            arrow(d, ctr(a), ctr(b), (200, 200, 200), 4)
        box(d, *pos["src"], BW, BH, "1. Sources", "CIC-IDS2017 replay\nFortiGate simulator", C_BLUE)
        box(d, *pos["kafka"], BW, BH, "2. Kafka", "netflow | fw_logs\nsilver_events | alerts | dlq", C_GREEN)
        box(d, *pos["spark"], BW, BH, "3. Spark Streaming", "Bronze / Silver\n+ detection rules", C_YEL)
        box(d, *pos["adls"], BW, BH, "4. ADLS Gen2 + Delta", "Bronze + Silver (Azure)", C_ORG)
        box(d, *pos["tg"], BW, BH, "8. Telegram", "alert notifier", C_YEL)
        box(d, *pos["ch"], BW, BH, "5. ClickHouse", "silver_events + alerts", C_PUR)
        box(d, *pos["gr"], BW, BH, "7. Grafana", "dashboards", C_GREEN)
        box(d, *pos["ml"], BW, BH, "9. AI-IPS model", "XGBoost + IsolationForest", C_ORG)
        box(d, *pos["dbt"], BW, BH, "6. dbt", "Gold models + tests", C_BLUE)
        box(d, *pos["az"], BW, BH, "Azure security", "Service Principal + Key Vault", C_PUR, dashed=True)
        box(d, *pos["dev"], BW, BH, "DevOps", "Docker | Airflow | GitHub Actions", C_BLUE, dashed=True)
        for i, (a, b, c) in enumerate(paths):
            for k in range(2):
                u = ((f / N) * (1.0 if b != "tg" else 0.8) + k * 0.5 + i * 0.13) % 1
                dot(d, along([ctr(a), ctr(b)], u), 7, c)
        frames.append(img)
    save(frames, "architecture.gif", 80)


# ---------------------------------------------------------------- 2. kafka topics
def kafka_topics():
    lanes = [("netflow", "Replay -> Spark", BLUE, 95), ("fw_logs", "Simulator -> Spark", BLUE, 175),
             ("silver_events", "Spark -> ClickHouse + rules", GREEN, 255), ("alerts", "rules -> ClickHouse + Telegram", ORANGE, 335),
             ("dlq", "Spark -> manual review", RED, 415)]
    N, LX, LW = 60, 250, 430
    frames = []
    for f in range(N):
        img, d = new()
        title(d, "Kafka topics", "Each topic is a lane. Producers write on the left, consumers read on the right.")
        box(d, 20, 120, 170, 70, "Replay", "CIC-IDS2017", C_BLUE)
        box(d, 20, 215, 170, 70, "FW simulator", "syslog + VPN", C_BLUE)
        box(d, 20, 330, 170, 70, "Spark", "Silver + rules", C_YEL)
        box(d, 750, 120, 190, 70, "Spark", "Bronze / Silver", C_YEL)
        box(d, 750, 250, 190, 70, "ClickHouse", "Kafka engine tables", C_PUR)
        box(d, 750, 380, 190, 70, "Telegram", "notifier", C_YEL)
        for name, who, col, y in lanes:
            rbox(d, LX, y, LW, 46, (245, 245, 245), outline=col, r=10)
            d.text((LX + 8, y + 3), name, font=F(14, True), fill=col)
            d.text((LX + 8, y + 24), who, font=F(11), fill=GREY)
        arrow(d, (190, 155), (LX, 118)); arrow(d, (190, 250), (LX, 198)); arrow(d, (190, 365), (LX, 278))
        arrow(d, (LX + LW, 118), (750, 150)); arrow(d, (LX + LW, 198), (750, 170))
        arrow(d, (LX + LW, 278), (750, 280)); arrow(d, (LX + LW, 358), (750, 300)); arrow(d, (LX + LW, 358), (750, 415))
        for li, (name, who, col, y) in enumerate(lanes):
            n = {"dlq": 1}.get(name, 4)
            for k in range(n):
                u = ((f / N) * (1 if name != "dlq" else 1) + k / n + li * 0.17) % 1
                x = LX + 70 + u * (LW - 90)
                d.rounded_rectangle((x, y + 20, x + 24, y + 38), radius=3, fill=col)
        frames.append(img)
    save(frames, "kafka_topics.gif", 80)


# ---------------------------------------------------------------- 3. spark medallion
def spark_flow():
    N, SP, L = 72, 9, 40
    frames = []
    for f in range(N):
        img, d = new()
        title(d, "Spark: Bronze -> Silver -> dlq", "Every record is kept raw in Bronze. Valid rows go to Silver; broken rows go to dlq.")
        kafka, spark = (30, 215, 170, 80), (330, 215, 190, 80)
        box(d, *kafka, "Kafka", "netflow + fw_logs", C_GREEN)
        box(d, *spark, "Spark Streaming", "parse + validate", C_YEL)
        box(d, 700, 70, 230, 70, "Delta Bronze", "raw copy (all records)", (228, 190, 150))
        box(d, 700, 175, 230, 70, "Delta Silver", "clean unified schema", (210, 215, 225))
        box(d, 700, 280, 230, 70, "topic silver_events", "-> ClickHouse + rules", C_GREEN)
        box(d, 700, 400, 230, 70, "topic dlq", "invalid records", (250, 215, 215))
        arrow(d, (200, 255), (330, 255)); arrow(d, (520, 235), (700, 105)); arrow(d, (520, 245), (700, 210))
        arrow(d, (520, 265), (700, 315)); arrow(d, (520, 280), (700, 435))
        for k in range(-L // SP - 1, N // SP + 1):
            s = k * SP
            p = (f - s) / L
            if not 0 <= p <= 1:
                continue
            bad = (k % 8) % 4 == 3
            col = RED if bad else BLUE
            if p < 0.3:
                pt = along([(200, 255), (330, 255)], p / 0.3)
            else:
                u = (p - 0.3) / 0.7
                pt = along([(520, 255), (700, 105)], u)
                dot(d, pt, 6, BLUE)
                if bad:
                    pt = along([(520, 275), (700, 435)], u)
                else:
                    dot(d, along([(520, 250), (700, 210)], u), 6, GREEN)
                    pt = along([(520, 262), (700, 315)], u)
                col = RED if bad else GREEN
            dot(d, pt, 6, col)
        frames.append(img)
    save(frames, "spark_flow.gif", 80)


# ---------------------------------------------------------------- 4. replay timestamps
def replay_rebase():
    N = 60
    segs_top = [(60, 150, "Mon"), (190, 290, "Tue"), (330, 430, "Wed"), (470, 560, "Thu"), (600, 700, "Fri")]
    segs_bot = [(60, 160), (170, 270), (280, 380), (390, 480), (490, 600)]
    frames = []
    for f in range(N):
        img, d = new()
        title(d, "Replay: re-basing the timestamps", "event_time = original time + shift. Gaps between days shrink to 1 minute, so everything is recent.")
        d.text((60, 130), "Original CIC-IDS2017 (July 2017)", font=F(15, True), fill=RED)
        d.text((60, 345), "Rebased (starts now - 48h, ends in the recent past)", font=F(15, True), fill=GREEN)
        for (a, b, name) in segs_top:
            d.rounded_rectangle((a, 175, b, 205), radius=6, fill=(250, 215, 215), outline=RED)
            text_c(d, (a + b) / 2, 160, name, F(13, True), RED)
        for (a, b) in segs_bot:
            d.rounded_rectangle((a, 385, b, 415), radius=6, fill=(215, 240, 220), outline=GREEN)
        t = ease(min(1.0, max(0.0, (f / N - 0.1) / 0.6)))
        for si, ((a, b, _), (c, e)) in enumerate(zip(segs_top, segs_bot)):
            for k in range(6):
                x0 = a + 8 + k * (b - a - 16) / 5
                x1 = c + 8 + k * (e - c - 16) / 5
                dot(d, (x0 + (x1 - x0) * t, 190 + (400 - 190) * t), 6, BLUE if t < 1 else GREEN)
        arrow(d, (400, 235), (400, 325), (150, 150, 150), 4)
        text_c(d, 560, 280, "shift = start - first timestamp", F(15), GREY)
        d.text((60, 460), "--speed 0 sends as fast as possible; --speed 100 is 100x faster than real time. event_time never changes with speed.",
               font=F(13), fill=GREY)
        frames.append(img)
    save(frames, "replay_rebase.gif", 80)




# ---- fixed versions (dots stay outside box text) ----
def architecture():  # noqa: F811
    X, Y, BW, BH = [20, 270, 520, 770], [95, 260, 410], 170, 85
    P = {"src": (X[0], Y[0]), "kafka": (X[1], Y[0]), "spark": (X[2], Y[0]), "adls": (X[3], Y[0]),
         "tg": (X[0], Y[1]), "ch": (X[1], Y[1]), "gr": (X[2], Y[1]), "ml": (X[3], Y[1]),
         "dbt": (X[1], Y[2]), "az": (X[2], Y[2]), "dev": (X[3], Y[2])}
    mid = BH / 2
    paths = [
        ([(X[0] + BW, Y[0] + mid), (X[1], Y[0] + mid)], BLUE), ([(X[1] + BW, Y[0] + mid), (X[2], Y[0] + mid)], BLUE),
        ([(X[2] + BW, Y[0] + mid), (X[3], Y[0] + mid)], BLUE), ([(X[1] + 85, Y[0] + BH), (X[1] + 85, Y[1])], BLUE),
        ([(X[1] + BW, Y[1] + mid), (X[2], Y[1] + mid)], GREEN), ([(X[3] + 85, Y[0] + BH), (X[3] + 85, Y[1])], GREY),
        ([(X[1] + 25, Y[0] + BH), (X[0] + BW - 25, Y[1])], RED), ([(X[1] + 85, Y[1] + BH), (X[1] + 85, Y[2])], GREY)]
    N = 48
    frames = []
    for f in range(N):
        img, d = new()
        title(d, "End-to-end data flow", "Replay + FW simulator -> Kafka -> Spark -> Delta (ADLS) / ClickHouse -> Grafana + Telegram")
        for pts, c in paths:
            arrow(d, pts[0], pts[1], (205, 205, 205), 4)
        kw = dict(tf=15, sf=11)
        box(d, *P["src"], BW, BH, "1. Sources", "CIC-IDS2017 replay\nFortiGate simulator", C_BLUE, **kw)
        box(d, *P["kafka"], BW, BH, "2. Kafka", "netflow | fw_logs\nsilver_events | alerts", C_GREEN, **kw)
        box(d, *P["spark"], BW, BH, "3. Spark Streaming", "Bronze / Silver\n+ detection rules", C_YEL, **kw)
        box(d, *P["adls"], BW, BH, "4. ADLS + Delta", "Bronze + Silver\n(Azure)", C_ORG, **kw)
        box(d, *P["tg"], BW, BH, "8. Telegram", "alert notifier", C_YEL, **kw)
        box(d, *P["ch"], BW, BH, "5. ClickHouse", "silver_events + alerts", C_PUR, **kw)
        box(d, *P["gr"], BW, BH, "7. Grafana", "dashboards", C_GREEN, **kw)
        box(d, *P["ml"], BW, BH, "9. AI-IPS model", "XGBoost + IForest", C_ORG, **kw)
        box(d, *P["dbt"], BW, BH, "6. dbt", "Gold models + tests", C_BLUE, **kw)
        box(d, *P["az"], BW, BH, "Azure security", "Service Principal\n+ Key Vault", C_PUR, dashed=True, **kw)
        box(d, *P["dev"], BW, BH, "DevOps", "Docker | Airflow\nGitHub Actions", C_BLUE, dashed=True, **kw)
        for i, (pts, c) in enumerate(paths):
            for k in range(2):
                u = ((f / N) + k * 0.5 + i * 0.13) % 1
                dot(d, along(pts, u), 7, c)
        frames.append(img)
    save(frames, "architecture.gif", 80)


def kafka_topics():  # noqa: F811
    lanes = [("netflow", "Replay -> Spark", BLUE, 100), ("fw_logs", "Simulator -> Spark", BLUE, 180),
             ("silver_events", "Spark -> ClickHouse + rules", GREEN, 260), ("alerts", "rules -> ClickHouse + Telegram", ORANGE, 340),
             ("dlq", "Spark -> manual review", RED, 420)]
    N, LX, LW = 60, 250, 430
    frames = []
    for f in range(N):
        img, d = new()
        title(d, "Kafka topics", "Each topic is a lane. Producers write on the left, consumers read on the right.")
        box(d, 20, 105, 170, 70, "Replay", "CIC-IDS2017", C_BLUE)
        box(d, 20, 200, 170, 70, "FW simulator", "syslog + VPN", C_BLUE)
        box(d, 20, 315, 170, 70, "Spark", "Silver + rules", C_YEL)
        box(d, 750, 105, 190, 70, "Spark", "Bronze / Silver", C_YEL)
        box(d, 750, 255, 190, 70, "ClickHouse", "Kafka engine tables", C_PUR)
        box(d, 750, 400, 190, 70, "Telegram", "notifier", C_YEL)
        for name, who, col, y in lanes:
            d.text((LX, y - 22), name, font=F(14, True), fill=col)
            d.text((LX + 8 + len(name) * 9, y - 20), "  " + who, font=F(12), fill=GREY)
            rbox(d, LX, y, LW, 32, (245, 245, 245), outline=col, r=10)
        arrow(d, (190, 140), (LX, 116)); arrow(d, (190, 235), (LX, 196)); arrow(d, (190, 350), (LX, 276))
        arrow(d, (LX + LW, 116), (750, 140)); arrow(d, (LX + LW, 196), (750, 160))
        arrow(d, (LX + LW, 276), (750, 290)); arrow(d, (LX + LW, 356), (750, 305)); arrow(d, (LX + LW, 356), (750, 430))
        for li, (name, who, col, y) in enumerate(lanes):
            n = 1 if name == "dlq" else 4
            for k in range(n):
                u = ((f / N) + k / n + li * 0.17) % 1
                x = LX + 8 + u * (LW - 40)
                d.rounded_rectangle((x, y + 7, x + 24, y + 25), radius=3, fill=col)
        frames.append(img)
    save(frames, "kafka_topics.gif", 80)


# ---------------------------------------------------------------- 5. detection windows
def detection():
    N = 72
    xs = [90 + i * 105 for i in range(6)]
    vals = [14, 21, 9, 250, 17, 11]
    labels = ["10:00", "10:01", "10:02", "10:03", "10:04", "10:05"]
    base, top = 400, 130  # y of zero and of 300
    ylev = lambda v: base - (base - top) * min(v, 300) / 300  # noqa: E731
    frames = []
    for f in range(N):
        img, d = new()
        title(d, "Port Scan rule", "Per source IP, per 1-minute window: distinct destination ports > 100 -> alert (after the 5-minute watermark).")
        d.line((70, base, 740, base), fill=GREY, width=2)
        d.line((70, top - 10, 70, base), fill=GREY, width=2)
        d.line((70, ylev(100), 740, ylev(100)), fill=RED, width=2)
        d.text((74, ylev(100) - 20), "threshold = 100 ports", font=F(13, True), fill=RED)
        for i, (x, v) in enumerate(zip(xs, vals)):
            appear = 0.04 + i * 0.09
            g = ease(min(1.0, max(0.0, (f / N - appear) / 0.09)))
            cur = v * g
            col = RED if cur > 100 else BLUE
            if cur > 0:
                d.rectangle((x, ylev(cur), x + 70, base), fill=col)
            text_c(d, x + 35, base + 16, labels[i], F(12), GREY)
            if g > 0.99:
                text_c(d, x + 35, ylev(cur) - 12, str(v), F(14, True), col)
        d.text((70, base + 34), "window (1 minute)", font=F(12), fill=GREY)
        d.text((740, 150), "src_ip = 172.16.0.1", font=F(14, True), fill=NAVY, anchor="ra")
        wm = min(1.0, max(0.0, (f / N - 0.62) / 0.16))
        if f / N > 0.5:
            d.text((770, 205), "watermark (5 min)", font=F(13, True), fill=GREY)
            d.rectangle((770, 228, 930, 246), outline=GREY, width=2)
            d.rectangle((772, 230, 772 + 156 * wm, 244), fill=ORANGE)
        if f / N > 0.8:
            slide = ease(min(1.0, (f / N - 0.8) / 0.08))
            ax = 780 + (1 - slide) * 200
            rbox(d, ax, 285, 170, 105, (250, 215, 215), outline=RED, width=3)
            d.text((ax + 10, 295), "ALERT", font=F(18, True), fill=RED)
            d.text((ax + 10, 322), "port_scan | high", font=F(12, True), fill=NAVY)
            d.text((ax + 10, 340), "172.16.0.1", font=F(12), fill=NAVY)
            d.text((ax + 10, 358), "250 distinct ports", font=F(12), fill=NAVY)
        if f / N > 0.9:
            d.text((770, 420), "-> Kafka alerts", font=F(13, True), fill=ORANGE)
            d.text((770, 440), "-> ClickHouse + Telegram", font=F(13, True), fill=ORANGE)
        frames.append(img)
    save(frames, "detection_rules.gif", 80, hold=1200)


# ---------------------------------------------------------------- 6. ML pipeline
def ml_pipeline():
    BW, BH = 190, 70
    B = {"flow": (20, 90), "eng": (260, 90), "sel": (500, 90), "sc": (740, 90),
         "xgb": (740, 220), "iso": (740, 320), "fus": (500, 270), "dec": (260, 270), "typ": (20, 270)}
    ctr = lambda k: (B[k][0] + BW / 2, B[k][1] + BH / 2)  # noqa: E731
    P1 = [ctr("flow"), ctr("eng"), ctr("sel"), ctr("sc")]
    P2a = [ctr("sc"), (835, 230), ctr("xgb"), (700, 255), ctr("fus")]
    P2b = [ctr("sc"), (880, 250), (880, 355), ctr("iso"), (700, 355), ctr("fus")]
    P3 = [ctr("fus"), ctr("dec"), ctr("typ")]
    N = 80
    frames = []
    for f in range(N):
        t = f / N
        img, d = new()
        title(d, "AI-IPS model pipeline", "selector -> scaler -> XGBoost + IsolationForest -> fusion -> threshold -> attack type. Example numbers are illustrative.")
        box(d, *B["flow"], BW, BH, "1. One flow", "78 CICFlowMeter cols", C_BLUE)
        box(d, *B["eng"], BW, BH, "2. + 6 features", "ratios (84 columns)", C_BLUE)
        box(d, *B["sel"], BW, BH, "3. selector.pkl", "SelectKBest -> 35", C_YEL)
        box(d, *B["sc"], BW, BH, "4. scaler.pkl", "StandardScaler", C_YEL)
        box(d, *B["xgb"], BW, BH, "xgb_binary.pkl", "attack probability", C_GREEN)
        box(d, *B["iso"], BW, BH, "iforest.pkl", "anomaly score", C_GREEN)
        box(d, *B["fus"], BW, BH, "5. fusion", "0.5*XGB + 0.5*IForest", C_ORG)
        box(d, *B["dec"], BW, BH, "6. threshold", "score > 0.4932 ?", C_ORG)
        box(d, *B["typ"], BW, BH, "7. xgb_type.pkl", "which attack (14 types)", C_PUR)
        for pts in (P1, P2a, P2b, P3):
            for a, b in zip(pts[:-1], pts[1:]):
                d.line((a, b), fill=(215, 215, 215), width=3)
        if t < 0.3:
            dot(d, along(P1, t / 0.3), 9, BLUE)
        elif t < 0.58:
            u = (t - 0.3) / 0.28
            dot(d, along(P2a, u), 8, GREEN)
            dot(d, along(P2b, u), 8, ORANGE)
        elif t < 0.82:
            dot(d, along(P3, (t - 0.58) / 0.24), 9, RED)
        if t > 0.45:
            d.text((960 - 10, 205), "p = 0.95", font=F(13, True), fill=GREEN, anchor="ra")
            d.text((960 - 10, 400), "s = 0.70", font=F(13, True), fill=ORANGE, anchor="ra")
        if t > 0.62:
            d.text((B["fus"][0] + 5, B["fus"][1] + BH + 8), "score = 0.825", font=F(14, True), fill=NAVY)
        if t > 0.7:
            d.text((B["dec"][0] + 5, B["dec"][1] + BH + 8), "0.825 > 0.4932 -> ATTACK", font=F(13, True), fill=RED)
        if t > 0.8:
            d.text((B["typ"][0] + 5, B["typ"][1] + BH + 8), "type = DDoS", font=F(14, True), fill=RED)
        frames.append(img)
    save(frames, "ml_pipeline.gif", 80, hold=1200)




def ml_pipeline():  # noqa: F811
    BW, BH = 190, 70
    B = {"flow": (20, 90), "eng": (260, 90), "sel": (500, 90), "sc": (740, 90),
         "xgb": (740, 220), "iso": (740, 320), "fus": (500, 270), "dec": (260, 270), "typ": (20, 270)}
    ctr = lambda k: (B[k][0] + BW / 2, B[k][1] + BH / 2)  # noqa: E731
    P1 = [ctr("flow"), ctr("eng"), ctr("sel"), ctr("sc")]
    P2a = [ctr("sc"), (835, 230), ctr("xgb"), (700, 255), ctr("fus")]
    P2b = [ctr("sc"), (880, 250), (880, 355), ctr("iso"), (700, 355), ctr("fus")]
    P3 = [ctr("fus"), ctr("dec"), ctr("typ")]
    boxes = [("flow", "1. One flow", "78 CICFlowMeter cols", C_BLUE), ("eng", "2. + 6 features", "ratios (84 columns)", C_BLUE),
             ("sel", "3. selector.pkl", "SelectKBest -> 35", C_YEL), ("sc", "4. scaler.pkl", "StandardScaler", C_YEL),
             ("xgb", "xgb_binary.pkl", "attack probability", C_GREEN), ("iso", "iforest.pkl", "anomaly score", C_GREEN),
             ("fus", "5. fusion", "0.5*XGB + 0.5*IForest", C_ORG), ("dec", "6. threshold", "score > 0.4932 ?", C_ORG),
             ("typ", "7. xgb_type.pkl", "which attack (14 types)", C_PUR)]
    N = 80
    frames = []
    for f in range(N):
        t = f / N
        img, d = new()
        title(d, "AI-IPS model pipeline", "selector -> scaler -> XGBoost + IsolationForest -> fusion -> threshold -> attack type. Example numbers are illustrative.")
        for pts in (P1, P2a, P2b, P3):
            for a, b in zip(pts[:-1], pts[1:]):
                d.line((a, b), fill=(205, 205, 205), width=4)
        if t < 0.3:
            dot(d, along(P1, t / 0.3), 9, BLUE)
        elif t < 0.58:
            u = (t - 0.3) / 0.28
            dot(d, along(P2a, u), 8, GREEN)
            dot(d, along(P2b, u), 8, ORANGE)
        elif t < 0.82:
            dot(d, along(P3, (t - 0.58) / 0.24), 9, RED)
        for k, ti, su, col in boxes:
            box(d, *B[k], BW, BH, ti, su, col, tf=15, sf=11)
        if t > 0.45:
            d.text((950, 205), "p = 0.95", font=F(13, True), fill=GREEN, anchor="ra")
            d.text((950, 400), "s = 0.70", font=F(13, True), fill=ORANGE, anchor="ra")
        if t > 0.62:
            d.text((B["fus"][0] + 5, B["fus"][1] + BH + 8), "score = 0.825", font=F(14, True), fill=NAVY)
        if t > 0.7:
            d.text((B["dec"][0] + 5, B["dec"][1] + BH + 8), "0.825 > 0.4932 -> ATTACK", font=F(13, True), fill=RED)
        if t > 0.8:
            d.text((B["typ"][0] + 5, B["typ"][1] + BH + 8), "type = DDoS", font=F(14, True), fill=RED)
        frames.append(img)
    save(frames, "ml_pipeline.gif", 80, hold=1200)


# ---------------------------------------------------------------- 7. ClickHouse + dbt
def clickhouse_dbt():
    N = 90
    gold = ["gold_top_talkers", "gold_bandwidth_minute", "gold_blocked_traffic", "gold_vpn_activity", "gold_alert_summary"]
    frames = []
    for f in range(N):
        t = f / N
        img, d = new()
        title(d, "ClickHouse ingestion + dbt Gold layer", "ClickHouse reads Kafka directly (Kafka engine + materialized view). dbt builds Gold tables and tests them.")
        top = [("topic\nsilver_events", 20, C_GREEN), ("kafka_silver_events\n(Kafka engine)", 260, C_PUR),
               ("mv_silver_events\n(materialized view)", 500, C_PUR), ("silver_events\n(MergeTree)", 740, C_PUR)]
        for (_, x, _) in top:
            pass
        mids = [(x + 85, 150) for (_, x, _) in top]
        for a, b in zip(mids[:-1], mids[1:]):
            arrow(d, (a[0] + 85, a[1]), (b[0] - 85, b[1]), (200, 200, 200), 4)
        for i in range(3):
            u = (t * 1.5 + i / 3) % 1
            dot(d, along([(105, 150), (825, 150)], u), 7, BLUE)
        for name, x, col in top:
            a, b = name.split("\n")
            rbox(d, x, 105, 170, 90, col)
            text_c(d, x + 85, 135, a, F(14, True), NAVY)
            text_c(d, x + 85, 160, b, F(11), (60, 60, 60))
        d.text((24, 215), "alerts topic follows the same path into table alerts", font=F(13), fill=GREY)
        rbox(d, 20, 270, 190, 70, C_PUR)
        text_c(d, 115, 295, "silver_events", F(15, True), NAVY)
        text_c(d, 115, 320, "alerts (ClickHouse)", F(12), (60, 60, 60))
        rbox(d, 20, 400, 190, 70, C_BLUE)
        text_c(d, 115, 425, "dbt run", F(15, True), NAVY)
        text_c(d, 115, 450, "dbt test", F(12), (60, 60, 60))
        arrow(d, (115, 340), (115, 400), (150, 150, 150), 4)
        for i, g in enumerate(gold):
            y = 255 + i * 42
            appear = 0.2 + i * 0.12
            vis = t > appear
            rbox(d, 330, y, 330, 34, (240, 240, 240) if not vis else C_YEL, outline=GREY if not vis else NAVY, r=8)
            d.text((345, y + 8), "gold." + g, font=F(14, True, mono=False), fill=GREY if not vis else NAVY)
            if t > appear + 0.08:
                d.text((640, y + 5), "OK", font=F(16, True), fill=GREEN, anchor="ra")
                d.text((690, y + 8), "tests PASS", font=F(13, True), fill=GREEN)
            arrow(d, (210, 305), (330, y + 17), (215, 215, 215), 2)
        frames.append(img)
    save(frames, "clickhouse_dbt.gif", 80, hold=1200)


# ---------------------------------------------------------------- 8. Grafana mock
def grafana():
    BG, PN, TXT = (24, 27, 31), (34, 38, 43), (210, 215, 220)
    N = 60
    frames = []
    for f in range(N):
        t = ease(min(1.0, f / (N * 0.75)))
        img, d = new(BG)
        d.text((24, 14), "Network Observability & Security", font=F(22, True), fill=(235, 240, 245))
        d.text((24, 44), "Illustrative mock of the Grafana dashboard (time range: last 3 days)", font=F(13), fill=(140, 150, 160))
        stats = [("Total events", int(51118 * t), (87, 148, 242)), ("Alerts", int(12 * t), (255, 152, 48)),
                 ("Denied connections", int(75 * t), (242, 73, 92)), ("Failed VPN logins", int(48 * t), (250, 222, 42))]
        for i, (nm, v, col) in enumerate(stats):
            x = 24 + i * 232
            rbox(d, x, 75, 216, 90, PN, outline=(55, 60, 66), r=6, width=1)
            d.text((x + 12, 82), nm, font=F(13), fill=(160, 170, 180))
            d.text((x + 12, 112), f"{v:,}", font=F(32, True), fill=col)
        rbox(d, 24, 180, 450, 170, PN, outline=(55, 60, 66), r=6, width=1)
        d.text((36, 186), "Bandwidth (bytes / interval)", font=F(13), fill=(160, 170, 180))
        pts = [(40 + i * 7, 330 - 60 * (0.5 + 0.5 * math.sin(i / 5.0)) - 25 * math.sin(i / 2.3) - (40 if 24 < i < 34 else 0)) for i in range(60)]
        k = max(2, int(len(pts) * t))
        d.line(pts[:k], fill=(87, 148, 242), width=3)
        rbox(d, 490, 180, 446, 170, PN, outline=(55, 60, 66), r=6, width=1)
        d.text((502, 186), "Alerts by rule", font=F(13), fill=(160, 170, 180))
        for i, (nm, v, col) in enumerate([("port_scan", 6, (242, 73, 92)), ("brute_force", 4, (255, 152, 48)),
                                            ("blocked_spike", 2, (250, 222, 42))]):
            y = 225 + i * 40
            d.text((502, y), nm, font=F(12), fill=TXT)
            d.rectangle((620, y, 620 + 28 * v * t, y + 22), fill=col)
        rbox(d, 24, 365, 912, 150, PN, outline=(55, 60, 66), r=6, width=1)
        d.text((36, 371), "Latest alerts", font=F(13), fill=(160, 170, 180))
        rows = [("port_scan", "high", "172.16.0.1", "250 ports"), ("brute_force", "high", "198.51.100.7", "42 failures"),
                ("blocked_traffic_spike", "medium", "198.51.100.9", "120 denies")]
        for i, r in enumerate(rows):
            if f / N > 0.3 + i * 0.15:
                y = 400 + i * 33
                for j, (c, x) in enumerate(zip(r, [40, 260, 380, 620])):
                    d.text((x, y), c, font=F(14, j == 0), fill=(242, 73, 92) if (j == 1 and c == "high") else TXT)
        frames.append(img)
    save(frames, "grafana_dashboard.gif", 80, hold=1500)




# ---------------------------------------------------------------- 9. Azure setup
def azure_setup():
    steps = [("Resource Group", "rg-netobs-dev"), ("Storage Account (HNS on)", "netobsdl742  | Standard LRS"),
             ("Containers", "bronze, silver, checkpoints"), ("App registration", "sp-netobs-spark"),
             ("Role on Storage", "Storage Blob Data Contributor"), ("Key Vault + secret", "kv-netobs-742 / spark-client-secret"),
             ("Budget alert", "netobs-budget: 10 USD, alert at 80%")]
    N = 96
    frames = []
    for f in range(N):
        t = f / N
        img, d = new()
        title(d, "Azure layer: what gets created", "ADLS Gen2 holds the lake, a Service Principal gives Spark access, Key Vault keeps the secret.")
        for i, (a, b) in enumerate(steps):
            y = 85 + i * 62
            on = t > 0.04 + i * 0.09
            rbox(d, 20, y, 470, 52, C_GREEN if on else (245, 245, 245), outline=GREEN if on else (200, 200, 200), r=10)
            d.text((60, y + 7), a, font=F(16, True), fill=NAVY if on else (170, 170, 170))
            d.text((60, y + 29), b, font=F(12), fill=(60, 60, 60) if on else (190, 190, 190))
            if on:
                d.line((30, y + 27, 38, y + 36), fill=GREEN, width=4)
                d.line((38, y + 36, 50, y + 16), fill=GREEN, width=4)
        done = t > 0.72
        rbox(d, 560, 120, 170, 85, C_YEL)
        text_c(d, 645, 150, "Spark (your Mac)", F(14, True))
        text_c(d, 645, 175, "LAKE_MODE=azure", F(11), (60, 60, 60))
        rbox(d, 780, 120, 160, 190, C_ORG)
        text_c(d, 860, 145, "ADLS Gen2", F(15, True))
        for j, nm in enumerate(["bronze", "silver", "checkpoints"]):
            rbox(d, 795, 170 + j * 42, 130, 32, (255, 255, 255), outline=ORANGE, r=6)
            text_c(d, 860, 186 + j * 42, nm, F(12, True), NAVY)
        rbox(d, 560, 330, 170, 85, C_PUR, dashed=True)
        text_c(d, 645, 358, "Key Vault", F(15, True))
        text_c(d, 645, 383, "spark-client-secret", F(11), (60, 60, 60))
        arrow(d, (645, 330), (645, 205), (160, 160, 160), 3)
        d.text((652, 262), "1) secret", font=F(11), fill=GREY)
        arrow(d, (730, 160), (780, 160), (160, 160, 160), 3)
        d.text((560, 100), "2) OAuth via Service Principal", font=F(11), fill=GREY)
        if done:
            for k in range(3):
                u = ((t - 0.72) * 4 + k / 3) % 1
                dot(d, along([(730, 165), (780, 165)], u), 6, BLUE)
            d.text((560, 440), "abfss://silver@netobsdl742.dfs.core.windows.net/events", font=F(11, mono=True), fill=NAVY)
            d.text((560, 462), "Delta files: _delta_log + parquet", font=F(12, True), fill=GREEN)
        frames.append(img)
    save(frames, "azure_setup.gif", 90, hold=1500)


# ---------------------------------------------------------------- 10. terminal run (real outputs from the team's run)
def terminal_run():
    script = [
        ("cmd", "docker compose up -d"),
        ("out", " ✔ Container kafka         Healthy"), ("out", " ✔ Container kafka-init    Exited"),
        ("out", " ✔ Container clickhouse   Started"), ("out", " ✔ Container grafana      Started"),
        ("cmd", "python spark/run.py"),
        ("out", "[spark] lake mode = local  jobs = ['bronze', 'silver', 'detect']"),
        ("cmd", "python producer/replay_cic.py --only tuesday --limit 50000 --speed 0"),
        ("out", "[replay] Tuesday-WorkingHours.pcap_ISCX.csv"), ("out", "[replay] done. total=49,999"),
        ("cmd", "docker exec clickhouse clickhouse-client ... \"SELECT source_type, count() ...\""),
        ("out", "netflow    49999"), ("out", "fw_logs    1119"),
    ]
    states, shown = [], []
    for kind, text in script:
        if kind == "cmd":
            for n in range(3, len(text) + 3, 3):
                states.append(shown + [("cmd", text[:n])])
            shown = shown + [("cmd", text)]
            states.extend([shown] * 3)
        else:
            shown = shown + [(kind, text)]
            states.extend([shown] * 2)
    states.extend([shown] * 16)
    frames = []
    mono = F(16, mono=True)
    for st in states:
        img, d = new((22, 24, 28))
        d.rectangle((0, 0, W, 34), fill=(48, 50, 56))
        for i, c in enumerate([(255, 95, 86), (255, 189, 46), (39, 201, 63)]):
            d.ellipse((14 + i * 24, 10, 28 + i * 24, 24), fill=c)
        d.text((W / 2, 17), "netobs-project  -  zsh", font=F(13), fill=(190, 190, 190), anchor="mm")
        for i, (kind, text) in enumerate(st):
            y = 50 + i * 24
            if kind == "cmd":
                d.text((16, y), "$ ", font=mono, fill=(120, 200, 120))
                d.text((38, y), text, font=mono, fill=(235, 235, 235))
            else:
                d.text((16, y), text, font=mono, fill=(150, 200, 255) if "✔" not in text else (120, 220, 140))
        frames.append(img)
    save(frames, "terminal_run.gif", 70, hold=2000)


# ---------------------------------------------------------------- 11. team workflow + CI
def team_workflow():
    N = 96
    frames = []
    ci = ["ruff check .", "pytest -q", "docker compose config -q"]
    for f in range(N):
        t = f / N
        img, d = new()
        title(d, "Team workflow: branch -> PR -> CI -> review -> merge", "Nobody pushes to main directly. Every change goes through a Pull Request.")
        d.line((80, 150, 880, 150), fill=NAVY, width=4)
        d.line((80, 400, 560, 400), fill=BLUE, width=4)
        d.text((80, 118), "main", font=F(16, True), fill=NAVY)
        d.text((80, 412), "feature/spark-bronze", font=F(16, True), fill=BLUE)
        for x in (120, 220, 320):
            d.ellipse((x - 9, 141, x + 9, 159), fill=NAVY)
        d.line((180, 150, 180, 400), fill=(190, 200, 220), width=2)
        for i, x in enumerate([260, 360, 460]):
            if t > 0.05 + i * 0.1:
                d.ellipse((x - 9, 391, x + 9, 409), fill=BLUE)
                d.text((x, 428), "commit", font=F(11), fill=GREY, anchor="ma")
        if t > 0.38:
            rbox(d, 650, 300, 230, 70, C_YEL)
            text_c(d, 765, 325, "Pull Request", F(16, True))
            text_c(d, 765, 350, "reviewer: adjacent role", F(11), (60, 60, 60))
            arrow(d, (480, 395), (650, 350), (150, 150, 150), 3)
        if t > 0.45:
            rbox(d, 330, 190, 290, 100, C_GREEN)
            d.text((344, 196), "GitHub Actions (CI)", font=F(13, True), fill=NAVY)
            for i, nm in enumerate(ci):
                ok = t > 0.5 + i * 0.07
                d.text((344, 220 + i * 21), ("[ok] " if ok else "[..] ") + nm, font=F(13, mono=True), fill=GREEN if ok else GREY)
        if t > 0.75:
            d.text((650, 440), "Review: approved", font=F(15, True), fill=GREEN)
        if t > 0.85:
            arrow(d, (765, 300), (765, 160), RED, 4)
            d.ellipse((765 - 9, 141, 765 + 9, 159), fill=GREEN)
            d.text((780, 118), "merge", font=F(14, True), fill=GREEN)
        frames.append(img)
    save(frames, "team_workflow.gif", 90, hold=1500)




def architecture():  # noqa: F811
    """Simplified architecture: no Telegram / Azure security / DevOps; AI-IPS reads the sources directly."""
    X, Y, BW, BH = [20, 270, 520, 770], [100, 275, 440], 170, 85
    P = {"src": (X[0], Y[0]), "kafka": (X[1], Y[0]), "spark": (X[2], Y[0]), "adls": (X[3], Y[0]),
         "ai": (X[0], Y[1]), "ch": (X[1], Y[1]), "gr": (X[2], Y[1]), "dbt": (X[1], Y[2])}
    mid = BH / 2
    paths = [
        ([(X[0] + BW, Y[0] + mid), (X[1], Y[0] + mid)], BLUE),
        ([(X[1] + BW, Y[0] + mid), (X[2], Y[0] + mid)], BLUE),
        ([(X[2] + BW, Y[0] + mid), (X[3], Y[0] + mid)], BLUE),
        ([(X[1] + 85, Y[0] + BH), (X[1] + 85, Y[1])], BLUE),
        ([(X[1] + BW, Y[1] + mid), (X[2], Y[1] + mid)], GREEN),
        ([(X[1] + 85, Y[1] + BH), (X[1] + 85, Y[2])], GREY),
        ([(X[0] + 85, Y[0] + BH), (X[0] + 85, Y[1])], ORANGE),   # sources -> AI-IPS (direct)
    ]
    N = 48
    frames = []
    for f in range(N):
        img, d = new()
        title(d, "End-to-end data flow",
              "Sources -> Kafka -> Spark -> Delta (ADLS) / ClickHouse -> Grafana.  The AI-IPS model reads the sources directly.")
        for pts, c in paths:
            arrow(d, pts[0], pts[1], (205, 205, 205), 4)
        kw = dict(tf=15, sf=11)
        box(d, *P["src"], BW, BH, "1. Sources", "CIC-IDS2017 replay\nFortiGate simulator", C_BLUE, **kw)
        box(d, *P["kafka"], BW, BH, "2. Kafka", "netflow | fw_logs\nsilver_events | alerts", C_GREEN, **kw)
        box(d, *P["spark"], BW, BH, "3. Spark Streaming", "Bronze / Silver\n+ detection rules", C_YEL, **kw)
        box(d, *P["adls"], BW, BH, "4. ADLS + Delta", "Bronze + Silver\n(Azure)", C_ORG, **kw)
        box(d, *P["ch"], BW, BH, "5. ClickHouse", "silver_events + alerts", C_PUR, **kw)
        box(d, *P["dbt"], BW, BH, "6. dbt", "Gold models + tests", C_BLUE, **kw)
        box(d, *P["gr"], BW, BH, "7. Grafana", "dashboards", C_GREEN, **kw)
        box(d, *P["ai"], BW, BH, "8. AI-IPS model", "XGBoost + IForest", C_ORG, glow=True, **kw)
        d.text((X[0] + 100, Y[0] + BH + 35), "raw flows", font=F(12, True), fill=ORANGE)
        for i, (pts, c) in enumerate(paths):
            for k in range(2):
                u = ((f / N) + k * 0.5 + i * 0.13) % 1
                dot(d, along(pts, u), 7, c)
        frames.append(img)
    save(frames, "architecture.gif", 80)


if __name__ == "__main__":
    os.makedirs(OUT, exist_ok=True)
    architecture(); kafka_topics(); spark_flow(); replay_rebase(); detection(); ml_pipeline()
    clickhouse_dbt(); grafana(); azure_setup(); terminal_run(); team_workflow()
