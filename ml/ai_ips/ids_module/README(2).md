# AI-IPS Module — نظام كشف التطفل الذكي

موديول كامل جاهز للتشغيل على شبكة حية.

## محتويات الفولدر

| العنصر | الوظيفة |
|---|---|
| `engine.py` | محرك الكشف: بيحمّل الموديلات وبيقيّم الـ flows لحظة بلحظة |
| `dashboard.py` | الداشبورد اللايف (Flask) |
| `templates/index.html` | واجهة الداشبورد |
| `model/` | الموديلات المدربة (تتولد تلقائياً بعد التدريب) |
| `data/` | ملفات CICIDS2017 (لينك لفولدر الداتا الأصلي) |
| `run_dashboard.command` | تشغيل سريع بدبل كليك |

## خطوة 1: تدريب الموديل

من فولدر المشروع الرئيسي:

```bash
.venv/bin/python aiips_final_xgboost.py
```

بعد ما يخلص هتلاقي في `model/`:
- `xgb_binary.pkl` — موديل كشف الهجوم/العادي
- `xgb_type.pkl` — موديل تحديد نوع الهجوم
- `iforest.pkl` — كشف الشذوذ (Zero-Day)
- `scaler.pkl` + `selector.pkl` + `config.json` — خط المعالجة والإعدادات

## خطوة 2: تشغيل الداشبورد

### وضع المحاكاة (تجربة بدون شبكة حقيقية)
بيبعت ترافيك من ملفات الداتا مع موجة هجمات عشوائية:

```bash
../.venv/bin/python dashboard.py --source simulate --rate 200
```

### وضع الشبكة الحية (ملف CSV حي)
لو بتستخدم CICFlowMeter أو أي أداة بتكتب flows في ملف CSV:

```bash
../.venv/bin/python dashboard.py --source file --file /path/to/live.csv
```

ثم افتح المتصفح على: **http://127.0.0.1:5050**

## الداشبورد بيعرض

- حالة الشبكة لحظة بلحظة: آمنة / تحت هجوم (بوميض أحمر)
- نوع الهجوم المكتشف (DDoS, PortScan, FTP-Patator, Web attacks...)
- مستوى الخطورة: NORMAL → LOW → MEDIUM → HIGH → CRITICAL
- عدد الـ flows المفحوصة والسرعة (flow/sec)
- رسم بياني لحركة الشبكة والهجمات عبر الزمن
- سجل تنبيهات حي بآخر 50 flow
- دقة الكشف مقارنة بالحقيقة (في وضع المحاكاة)

## ربط شبكة حقيقية (GNS3 + Ubuntu + Kali)

### المعمارية المستهدفة

```
 [Kali] ──── هجمات (nmap / hping3 / hydra)
    │
 [GNS3 Switch / Router]
    │
 [Ubuntu Server]  ◄── الموديول هنا (IDS Engine + Dashboard)
    │
 [الجهاز الضحية داخل GNS3]
```

Ubuntu Server بيتحط في طريق الترافيك (inline) أو يستقبل نسخة منه، وأي flow بيعدي
بيتقاس وبيتحلل لحظياً، والنتيجة بتظهر على الداشبورد.

### التركيب على Ubuntu

```bash
# 1) انقل فولدر ids_module كله للسيرفر
scp -r ids_module user@ubuntu-server:~/

# 2) على السيرفر
sudo apt update && sudo apt install -y python3-venv python3-pip libgomp1
cd ~/ids_module
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
```

> ملحوظة: فولدر `model/` لازم يكون فيه الموديلات المدربة — انسخهم بعد ما
> التدريب يخلص (الملفات portable وتشتغل على أي Linux من غير إعادة تدريب).

### توليد الـ Flows الحية: CICFlowMeter

الموديل اتدرب على features على مستوى الـ **flow** مش الـ packet — عشان كده
أقوى نقطة ربط هي أداة **CICFlowMeter** (نفس الأداة اللي اتعملت بيها الداتا
الأصلية CICIDS2017):

1. نزّل CICFlowMeter (Java) على الـ Ubuntu Server.
2. شغله على الـ interface بتاع GNS3 وخليه يكتب CSV حي.
3. شغّل الداشبورد في وضع `file`:

```bash
.venv/bin/python dashboard.py --source file --file /path/to/cicflowmeter-output.csv
```

- الملف بيتقري لايف سطر بسطر، والموديل بيقيّم كل flow لحظة صدوره.
- الأعمدة الناقصة بتتكمل تلقائياً بصفر (متسامح مع فروق بسيطة في الأعمدة).

### فتح الداشبورد على الشبكة

الداشبورد افتراضياً بتشتغل على `0.0.0.0` — يعني أي جهاز على شبكة GNS3
(بما فيهم الويندوز الموصّل عليها) يقدر يفتحها من المتصفح:

```
http://<IP-السيرفر>:5050
```

لو الـ firewall مفعّل:

```bash
sudo ufw allow 5050/tcp
```

### سيناريو الهجوم من Kali

| أداة على Kali | نوع الهجوم | المتوقع على الداشبورد |
|---|---|---|
| `hping3 --flood` / LOIC | DDoS | 🚨 CRITICAL + تصنيف DDoS |
| `nmap -sS` | PortScan | 🔴 HIGH + تصنيف PortScan |
| `hydra` على FTP/SSH | Brute Force | 🟠 MEDIUM/HIGH + FTP-Patator / SSH-Patator |

### وضع المحاكاة (بدون شبكة)

```bash
.venv/bin/python dashboard.py --source simulate --rate 200
```

- لو الموديل مش موجود بعد، الداشبورد يشتغل ويستنى لحد ما التدريب يخلص ثم يحمّله أوتوماتيك.
