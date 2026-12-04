# 🚀 دليل النشر الكامل — AI-IPS على Ubuntu Server + GNS3

من الصفر لحد ما تشوف الهجمات لايف على الداشبورد.

---

## المعمارية النهائية

```
 [Kali Linux]                     [ويندوز بتاعك]
  nmap / hping3 / hydra              متصفح
      │                                 │
      ▼                                 ▼
 ┌───────────── GNS3 ─────────────────────────┐
 │                                            │
 │  [Switch/Router] ──► [Ubuntu Server] ──► [الضحية]
 │                            │               │
 │                     الموديول + IDS          │
 │                     CICFlowMeter            │
 │                     الداشبورد :5050         │
 └────────────────────────────────────────────┘
```

الترافيك بيمر على سيرفر الـ Ubuntu → CICFlowMeter بيحوّله لـ flows →
الموديل بيقيّم كل flow لحظياً → الداشبورد بتعرض النتيجة.

---

## الخطوة 1 — تجهيز الملفات (على جهازك الحالي)

اللي هتنقله للسيرفر هو فولدر `ids_module/` بس، بشرط يكون `model/`
فيه الملفات دي (بتتولد بعد ما التدريب يخلص):

```
ids_module/
├── engine.py              ← محرك الكشف
├── dashboard.py           ← الداشبورد
├── templates/index.html   ← الواجهة
├── requirements.txt       ← المكتبات
├── model/                 ← ★ الموديلات المدربة (الأهم)
│   ├── xgb_binary.pkl
│   ├── xgb_type.pkl
│   ├── iforest.pkl
│   ├── scaler.pkl
│   ├── selector.pkl
│   └── config.json
└── data/                  ← اختياري (لوضع المحاكاة فقط)
```

> ⚠️ لو `model/` فاضي يبقى التدريب لسه مخلصش — استنى أو شغّل
> `train_deploy_models.py` الأول.

---

## الخطوة 2 — إضافة Ubuntu Server على GNS3

1. من GNS3: **Edit → Preferences → QEMU → QEMU VMs → New**
2. اختار **Ubuntu Server** (ISO من الموقع الرسمي أو appliance جاهز
   من GNS3 Marketplace: "Ubuntu Cloud Guest" أو استخدم VirtualBox/VMware VM).
3. افتح التوبولوجي بتاعتك وارسم الـ Ubuntu Server في **مسار الترافيك**:

```
[Kali] ──► [Switch] ──► [Ubuntu Server] ──► [Switch] ──► [الضحية]
```

يعني الـ Ubuntu يكون زي **gateway** بين المهاجم والضحية — كده كل
حاجة بتعدي بتعدّي عليه.

4. وصّل كمان الـ Ubuntu بالـ **NAT/Cloud node** عشان تقدر تدخل عليه
   SSH من الويندوز وتفتح الداشبورد من متصفح الويندوز.
5. شغّل التوبولوجي (Start) واعمل إعداد Ubuntu العادي.

> 💡 بديل أسهل: لو سيرفرك Ubuntu VM على VMware/VirtualBox مش جوا
> GNS3، اربطه بـ GNS3 عبر **Cloud node** (interface الـ VMnet) —
> نفس النتيجة وأسرع في الإعداد.

---

## الخطوة 3 — نقل الملفات وتثبيت المكتبات

من الويندوز (PowerShell) أو من أي جهاز على الشبكة:

```bash
scp -r ids_module user@<IP-السيرفر>:~/
```

على الـ Ubuntu Server:

```bash
sudo apt update
sudo apt install -y python3-venv python3-pip libgomp1 openjdk-17-jre default-jre

cd ~/ids_module
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
```

> `openjdk-17-jre` مطلوب لـ CICFlowMeter (الخطوة الجاية).

افتح البورت في الـ firewall:

```bash
sudo ufw allow 5050/tcp
```

---

## الخطوة 4 — CICFlowMeter (تحويل الترافيك الحي لـ flows)

الموديل اتدرب على **flow features** — ودي الأداة الرسمية اللي
اتولدت بيها داتا CICIDS2017 نفسها.

1. نزّل CICFlowMeter من GitHub الرسمي (مجموعة CIC, University of New Brunswick):
   `https://github.com/ahlashkaf/CICFlowMeter` — أو استخدم نسخة jar جاهزة.

2. اعرف اسم الـ interface المتوصل بشبكة GNS3:

```bash
ip a          # مثلاً: ens4 أو eth0
```

3. شغّل CICFlowMeter على الـ interface ده وخليه يكتب CSV:

```bash
# من فولدر CICFlowMeter
./cfm -f ens4 -c ~/flows/live.csv
```

- `-f` = interface الشبكة
- `-c` = ملف الـ CSV اللي هيكتب فيه لايف
- سيبه شغال — هو بيكتب كل flow جديد سطر في الملف لحظياً.

---

## الخطوة 5 — تشغيل الداشبورد (وضع الشبكة الحية)

```bash
cd ~/ids_module
.venv/bin/python dashboard.py --source file --file ~/flows/live.csv
```

هتشوف:

```
[Engine] Models loaded ✓ (thr=..., 11 attack types)
[Feeder] Tailing /home/user/flows/live.csv
[Dashboard] http://0.0.0.0:5050
```

---

## الخطوة 6 — افتح الداشبورد من الويندوز

من متصفح الويندوز:

```
http://<IP-السيرفر>:5050
```

هتلاقي: حالة الشبكة + العدادات + الرسوم البيانية + سجل التنبيهات.

---

## الخطوة 7 — الهجمات من Kali 🎯

من جهاز Kali المتوصل بالتوبولوجي، جرب الهجمات دي واحدة واحدة
وشوف الداشبورد:

### هجوم DDoS (hping3)
```bash
hping3 -S --flood -V --rand-source <IP-الضحية>
```
المتوقع: 🚨 **CRITICAL** + تصنيف **DDoS**

### هجوم PortScan (nmap)
```bash
nmap -sS -T4 -p- <IP-الضحية>
```
المتوقع: 🔴 **HIGH** + تصنيف **PortScan**

### هجوم Brute Force (hydra) — لو فيه FTP/SSH على الضحية
```bash
hydra -l admin -P passwords.txt <IP-الضحية> ftp
hydra -l root -P passwords.txt <IP-الضحية> ssh
```
المتوقع: 🟠 **MEDIUM/HIGH** + تصنيف **FTP-Patator / SSH-Patator**

> ⚠️ ابدأ بهجمات قوية (DDoS flood) — دي أسرع حاجة هتظهر على
> الداشبورد. الـ PortScan بطيء ممكن ياخد دقيقة عشان تتجمع
> flows كفاية.

---

## اختبار سريع قبل ربط الشبكة (وضع المحاكاة)

عشان تتأكد إن كل حاجة شغالة من غير توبولوجي:

```bash
cd ~/ids_module
.venv/bin/python dashboard.py --source simulate --rate 200
```

هيعمل نفس التأثير: ترافيك عادي + موجات هجمات DDoS/PortScan/BruteForce
عشوائية — مناسب للعرض والتصوير.

---

## استكشاف الأخطاء

| المشكلة | الحل |
|---|---|
| `Models loaded ✗` في أول التشغيل | فولدر `model/` فاضي — انسخ ملفات الموديل أو استنى التدريب |
| الداشبورد مش بتفتح من الويندوز | اتأكد من `ufw allow 5050` وإن الـ IP صح (`ip a` على السيرفر) |
| CICFlowMeter مبيكتبش حاجة | اتأكد إن الـ interface صح وإن فيه ترافيك بيعدي فعلاً (`tcpdump -i ens4`) |
| كل حاجة NORMAL ومفيش هجمات | اتأكد إن الهجوم فعلاً عدّي على السيرفر (مش متجاوزه) — راجع التوبولوجي |
| دقة أقل من المتوقع على هجمات جديدة | طبيعي — الموديل متدرب على CICIDS2017؛ الهجمات القوية (flood/scan) بتتكتشف أحسن |

---

## ملخص الأوامر (Cheat Sheet)

```bash
# على الويندوز: نقل الملفات
scp -r ids_module user@SERVER_IP:~/

# على السيرفر: التثبيت (مرة واحدة)
sudo apt install -y python3-venv libgomp1 default-jre && cd ~/ids_module && python3 -m venv .venv && .venv/bin/pip install -r requirements.txt && sudo ufw allow 5050

# على السيرفر: CICFlowMeter
./cfm -f ens4 -c ~/flows/live.csv

# على السيرفر: الداشبورد
.venv/bin/python dashboard.py --source file --file ~/flows/live.csv

# من Kali: الهجمات
hping3 -S --flood -V --rand-source VICTIM_IP
nmap -sS -T4 -p- VICTIM_IP

# من الويندوز: المتصفح
http://SERVER_IP:5050
```
