<div dir="rtl">

# Network Observability & Security Data Platform

**منصة بيانات لمراقبة الشبكة وكشف التهديدات** | DEPI Data Engineering Track | Team 3

منصة تستقبل سجلات الجدار الناري (Firewall) وتدفقات الشبكة (Network Flows) لحظياً عبر **Kafka**، وتعالجها بـ **Spark Structured Streaming**، وتخزن التاريخ الكامل في **Delta Lake على Azure (ADLS Gen2)**، وتقدم تحليلات سريعة من **ClickHouse** إلى لوحات **Grafana**، وتكشف التهديدات بقواعد واضحة ثم بنموذج تعلم آلي (**XGBoost + Isolation Forest**)، وترسل التنبيهات تلقائياً إلى **Telegram**.

<p align="center"><img src="docs/gifs/architecture.gif" width="820" alt="architecture"></p>

> الرسمة مبسّطة: لا تُظهر Telegram وAzure security وDevOps (وهي موجودة في المشروع وموثّقة في أقسامها أدناه)، وتوصّل نموذج AI-IPS بالمصادر مباشرة.

> **عن الصور المتحركة في هذا الملف:** هي رسوم توضيحية مولّدة بالكود (`docs/make_gifs.py`) لشرح الفكرة، وليست تسجيل شاشة لجهاز حقيقي. الأرقام الحقيقية من تشغيل الفريق مذكورة صراحةً (مثل 49,999 و1,119)، وأي رقم آخر داخل الرسوم (كلوحة Grafana ومثال الموديل) **للتوضيح فقط**.

## الفهرس

1. [المشكلة والأهداف](#1-المشكلة-والأهداف)
2. [المعمارية وتدفق البيانات](#2-المعمارية-وتدفق-البيانات)
3. [الأدوات المستخدمة](#3-الأدوات-المستخدمة)
4. [الداتا: CIC-IDS2017 والمحاكي](#4-الداتا-cic-ids2017-والمحاكي)
5. [الـ Silver Schema](#5-الـ-silver-schema)
6. [Kafka](#6-kafka)
7. [معالجة Spark](#7-معالجة-spark)
8. [قواعد الكشف](#8-قواعد-الكشف)
9. [نموذج التعلم الآلي (AI-IPS)](#9-نموذج-التعلم-الآلي-ai-ips)
10. [ClickHouse وdbt](#10-clickhouse-وdbt)
11. [Grafana وTelegram](#11-grafana-وtelegram)
12. [Azure](#12-azure)
13. [هيكل المشروع](#13-هيكل-المشروع)
14. [تشغيل المشروع](#14-تشغيل-المشروع)
15. [التحقق من أن كل شيء يعمل](#15-التحقق-من-أن-كل-شيء-يعمل)
16. [العمل الجماعي وCI](#16-العمل-الجماعي-وci)
17. [المشاكل الشائعة وحلولها](#17-المشاكل-الشائعة-وحلولها)
18. [الحالة الحالية وحدود المشروع](#18-الحالة-الحالية-وحدود-المشروع)
19. [مرجع الأوامر](#19-مرجع-الأوامر)

## 1. المشكلة والأهداف

فرق الأمن لا تستطيع مراجعة ملايين سجلات الشبكة يدوياً. المنصة تحوّل هذه السجلات إلى أرقام ولوحات وتنبيهات يمكن التصرف بناءً عليها.

**الأهداف القابلة للقياس:** Top Talkers، Bandwidth، Blocked Traffic، VPN Activity، Port Scan Detection، Brute Force Detection (بالقواعد ثم بالـ ML، ومقارنة الاثنين).

**قرار مراجعة الدكتور (Mohamed Abdullah، أكتوبر 2026):** المشروع مقبول، والنواة مفتوحة المصدر (Kafka وSpark وClickHouse وGrafana وAirflow) مع طبقة Azure صغيرة. التوصيات المطبقة: داتا موسومة + محاكي، ADLS Gen2 بدل MinIO، Service Principal وKey Vault، تقليل الأدوات، قواعد أولاً ثم ML ومقارنتهما، وSchema موحد.

## 2. المعمارية وتدفق البيانات

1. **المصادر:** سكريبت Replay لـ CIC-IDS2017 (topic `netflow`) ومحاكي FortiGate (topic `fw_logs`).
2. **Kafka:** يفصل بين من ينتج البيانات ومن يستهلكها.
3. **Spark:** يكتب **Bronze** (خام) و**Silver** (نظيف وموحد) على Delta، ويرسل الصالح إلى `silver_events` والمرفوض إلى `dlq`.
4. **قواعد الكشف (Spark):** تقرأ `silver_events` وتكتب التنبيهات في `alerts`.
5. **ClickHouse:** يقرأ `silver_events` و`alerts` مباشرة من Kafka (Kafka engine).
6. **dbt:** يبني **Gold** داخل ClickHouse ويختبره.
7. **Grafana:** تعرض اللوحات من ClickHouse.
8. **Telegram:** سكريبت يقرأ `alerts` ويرسل للهاتف.
9. **AI-IPS (ML):** نموذج يقرأ المصادر (ملفات CIC-IDS2017) مباشرة، بدون المرور بـ Kafka وSpark، ويصنف الـ Flows ويقارن بالقواعد.

**قرارات تصميم مهمة:** ClickHouse هو الـ Gold والتنبيهات (حسب توصية الدكتور)، وADLS فيه Bronze وSilver فقط. ولا حاجة لـ loader إضافي لأن ClickHouse يستهلك من Kafka بنفسه.

## 3. الأدوات المستخدمة

| الأداة | الدور |
|---|---|
| Apache Kafka (KRaft) | وسيط الرسائل، بدون ZooKeeper |
| Spark Structured Streaming | المعالجة والقواعد النافذية |
| ADLS Gen2 + Delta Lake | البحيرة (Bronze وSilver) على Azure |
| Service Principal + Key Vault | دخول آمن إلى Azure بدون مفاتيح في الكود |
| ClickHouse | قاعدة تحليلية سريعة (Silver وAlerts وGold) |
| dbt (dbt-clickhouse) | طبقة Gold واختبارات الجودة |
| Grafana | اللوحات |
| Airflow (اختياري) | جدولة `dbt run` و`dbt test` |
| Docker Compose | تشغيل الخدمات محلياً بأمر واحد |
| GitHub Actions | CI: فحص الكود والاختبارات |
| XGBoost + Isolation Forest | نموذج الكشف (AI-IPS) |

**محذوف حسب التوصيات:** MinIO (استُبدل بـ ADLS)، Great Expectations (استُبدل باختبارات dbt)، Superset، Alertmanager، SNMP Exporter، OpenLineage.

## 4. الداتا: CIC-IDS2017 والمحاكي

- **CIC-IDS2017 (نسخة TrafficLabelling):** حوالي 2.8 مليون Flow على 5 أيام، 8 ملفات CSV، حجمها حوالي 1.1 GB، وفيها `Source IP` و`Timestamp`. الهجمات: الثلاثاء (FTP/SSH-Patator)، الأربعاء (DoS وHeartbleed)، الخميس (Web Attacks وInfiltration)، الجمعة (Botnet وPortScan وDDoS).
- **المحاكي (Python):** يولد سجلات FortiGate بصيغة syslog (`key=value`) وأحداث VPN، ويحقن هجمات (Port Scan وBrute Force وBlocked spike)، لأن الداتا الجاهزة بلا Firewall ولا VPN.

**مشاكل في الداتا وحلولها:** أسماء أعمدة بمسافات (`strip`)، قيم `Infinity` و`NaN` (تتحول إلى null)، رموز غريبة في Labels الخميس (تتحول إلى `-`)، الساعات 1 إلى 7 تعني PM (يضاف 12 ساعة)، وصفوف مكررة (تُحذف).

### إعادة حساب الزمن

<p align="center"><img src="docs/gifs/replay_rebase.gif" width="820" alt="timestamp rebasing"></p>

الـ Windows والـ Watermark تعتمد على `event_time`، لذلك يعيد الـ Replay حسابه: الملفات تُرتب بالأيام على خط زمني واحد (الفجوة بين الأيام دقيقة)، ويبدأ من **48 ساعة قبل التشغيل**. الفروق الزمنية بين الـ Flows محفوظة، و`--speed` يغير سرعة الإرسال فقط.

## 5. الـ Silver Schema

| العمود | النوع | يقبل null؟ | الوصف |
|---|---|---|---|
| `event_time` | timestamp (UTC) | لا | زمن الحدث |
| `source_type` | string | لا | `netflow` أو `fw_logs` |
| `src_ip` | string | لا | المصدر (في VPN: عنوان المستخدم البعيد) |
| `dst_ip` | string | نعم | الوجهة |
| `dst_port` | int | نعم | منفذ الوجهة |
| `protocol` | string | نعم | TCP / UDP / ICMP |
| `action` | string | نعم | `allow` أو `deny` |
| `bytes` / `packets` | long | نعم | الإجمالي (إرسال + استقبال) |
| `flow_duration` | long | نعم | بالـ microseconds |
| `user` | string | نعم | مستخدم VPN |
| `vpn_event` | string | نعم | `login_success` / `login_failed` / `logout` |
| `label` | string | نعم | BENIGN أو اسم الهجمة (للتقييم والـ ML فقط) |

القواعد: `label` لا تُستخدم أبداً داخل قواعد الكشف. والسجل بلا `event_time` أو `src_ip` يذهب إلى `dlq`. وفي Delta عمود إضافي `event_date` للتقسيم.

## 6. Kafka

<p align="center"><img src="docs/gifs/kafka_topics.gif" width="820" alt="kafka topics"></p>

| Topic | يكتب فيه | يقرأ منه |
|---|---|---|
| `netflow` | Replay | Spark |
| `fw_logs` | المحاكي | Spark |
| `silver_events` | Spark Silver | ClickHouse وقواعد الكشف |
| `alerts` | قواعد الكشف | ClickHouse وTelegram |
| `dlq` | Spark Silver | فحص يدوي |

- المنفذ `9092` للبرامج على جهازك، و`19092` للـ Containers داخل Docker.
- الإنشاء التلقائي للـ Topics مقفول، والـ Container `kafka-init` ينشئها (ثم يتوقف، حالته `Exited (0)` وهذا طبيعي).
- **تحذير:** لا يوجد Volume لـ Kafka، فكل `docker compose down` يمسح رسائله، وبعدها يجب مسح checkpoints الخاصة بـ Spark.

## 7. معالجة Spark

<p align="center"><img src="docs/gifs/spark_flow.gif" width="820" alt="spark bronze silver"></p>

Spark يعمل **محلياً على الماك** (وليس في Docker) لتوفير الرام، ويشغّل 7 عمليات بث في Session واحدة: Bronze وSilver وخمس قواعد كشف.

- **Bronze:** الرسائل الخام كما وصلت، مقسمة حسب `topic` و`ingest_date`.
- **Silver:** تحويل إلى الـ Schema الموحد. الصالح يُكتب في Delta وفي `silver_events`، والمرفوض في `dlq`.
- **المتطلبات:** Java 17 وPython **3.12** (وليس 3.13 أو 3.14، لأن PySpark 3.5.1 لا يدعمهما).
- `LAKE_MODE=local` يكتب في مجلد على جهازك، و`LAKE_MODE=azure` يكتب على `abfss://` (ADLS).
- **طرق دخول Azure:** Service Principal + سر في `.env`، أو Service Principal + **Key Vault** (الأفضل)، أو Storage Key (بديل مؤقت).

```
python spark/run.py                         # Bronze + Silver + Detection
python spark/run.py --jobs silver detect    # بدون Bronze لتوفير الرام
```

## 8. قواعد الكشف

<p align="center"><img src="docs/gifs/detection_rules.gif" width="820" alt="port scan rule"></p>

| القاعدة | التعريف (نافذة Spark) | الخطورة |
|---|---|---|
| Port Scan | نفس `src_ip` يصل إلى أكثر من **100** منفذ مختلف خلال **دقيقة** | High |
| Brute Force | أكثر من **20** محاولة فاشلة خلال **5 دقائق** | High |
| Blocked-traffic spike | أكثر من **50** اتصالاً مرفوضاً خلال **دقيقة** | Medium |
| Data Exfiltration | (لاحقاً) | Critical |

- في `fw_logs`: Brute Force = أحداث `login_failed`. وفي `netflow`: أكثر من 20 اتصالاً إلى المنافذ 21 أو 22 أو 3389.
- Port Scan يستخدم `approx_count_distinct` لأن Spark Streaming لا يدعم `countDistinct` الدقيق على النوافذ.
- **Watermark = 5 دقائق:** التنبيه يظهر بعد أن يتخطى زمن البيانات النافذة بخمس دقائق، فآخر نافذة في ملف الـ Replay قد لا تظهر.
- العتبات كلها في `detection/rules_config.py`.
- **قيد معروف:** قاعدة Blocked-traffic بعتبة ثابتة وليست 3 أضعاف الـ baseline الساعي المذكور في المراجعة.

## 9. نموذج التعلم الآلي (AI-IPS)

<p align="center"><img src="docs/gifs/ml_pipeline.gif" width="820" alt="AI-IPS pipeline"></p>

الموديل (من إعداد الفريق، ملفاته: `selector.pkl` و`scaler.pkl` و`xgb_binary.pkl` و`xgb_type.pkl` و`iforest.pkl` و`config.json`) يعمل بهذا الترتيب، حسب الـ notebook وفحص الملفات:

1. **84 عموداً:** 78 عموداً من CICFlowMeter + 6 أعمدة مشتقة:
   - `bytes_ratio` = `Total Fwd Packets / (Total Backward Packets + 1)`
   - `packet_ratio` = `Total Length of Fwd Packets / (Total Length of Bwd Packets + 1)`
   - `flow_intensity` = `Flow Bytes/s / (Flow Packets/s + 1)`
   - `fwd_bwd_diff` = `Total Fwd Packets - Total Backward Packets`
   - `total_pkts` = `Total Fwd Packets + Total Backward Packets`
   - `pkt_len_ratio` = `Total Length of Fwd Packets / (Total Length of Bwd Packets + Total Fwd Packets + 1)`
   - بعد الحساب: أي `inf` أو `NaN` يتحول إلى `0`.
2. **`selector.pkl`:** `SelectKBest(mutual_info_classif, k=35)` يختار 35 عموداً من الـ 84.
3. **`scaler.pkl`:** `StandardScaler` على الـ 35.
4. **`xgb_binary.pkl`:** احتمال أن الـ Flow هجوم. و**`iforest.pkl`:** درجة شذوذ (`-decision_function` ثم تطبيع min-max).
5. **الدمج:** `0.5 * XGBoost + 0.5 * IsolationForest` (`W_SUP=0.5` و`W_HST=0.5`)، والقرار: الدرجة المدمجة `> THR_MAIN` (حوالي 0.4932) يعني هجوم.
6. **`xgb_type.pkl`:** يحدد النوع من 14 نوعاً (ترتيبها في `attack_types` بـ `config.json`)، وتُطبق فقط على ما صُنّف هجوماً.

**المهم عند ربط الموديل بالداتا:**
- الموديل يحتاج أعمدة CICFlowMeter الكاملة، بينما الـ Producer الحالي يرسل 13 حقلاً فقط إلى Kafka. لذلك يتغذى الموديل إما مباشرة من ملفات CSV (تقييم Offline)، أو يجب توسيع الـ Producer ليرسل الأعمدة المطلوبة.
- ملفات `.pkl` تُنفذ كوداً عند تحميلها، فاستخدم ملفات من فريقك فقط. وهي ليست على GitHub (`.gitignore`)، فشاركوها على Drive.
- `config.json` يحتوي `trained_on = FULL_dataset_all_8_days`: الموديل تدرب على كل الأيام. **تقييمه على نفس الداتا متفائل** ولا يمثل الأداء على هجمات جديدة، فاذكروا ذلك في التقرير.
- في `ml/` أيضاً: `train_xgb.py` (نموذج XGBoost أساسي بتقسيم **زمني** 70/30 للتقييم العادل)، و`evaluate.py` (مقارنة القواعد بنموذج على مستوى المصدر ونافذة 5 دقائق)، و`inspect_models.py` (يفحص ملفات الموديل).

## 10. ClickHouse وdbt

<p align="center"><img src="docs/gifs/clickhouse_dbt.gif" width="820" alt="clickhouse and dbt"></p>

`clickhouse/init.sql` يُنفذ تلقائياً **مرة واحدة** عند أول تشغيل (Volume فارغ)، وينشئ في قاعدة `netobs`: `silver_events` و`alerts`، وجداول Kafka engine (`kafka_silver_events` و`kafka_alerts`)، وMaterialized Views (`mv_silver_events` و`mv_alerts`) التي تنقل البيانات تلقائياً.

**نماذج dbt (قاعدة `gold`):** `gold_top_talkers`، `gold_bandwidth_minute`، `gold_blocked_traffic`، `gold_vpn_activity`، `gold_alert_summary`. والاختبارات: `not_null` و`accepted_values` (`source_type` و`action` و`severity`).

```
python3.12 -m venv .venv-dbt && source .venv-dbt/bin/activate
pip install -r dbt/requirements.txt
make dbt
```

## 11. Grafana وTelegram

<p align="center"><img src="docs/gifs/grafana_dashboard.gif" width="820" alt="grafana dashboard mock"></p>

> الصورة أعلاه **محاكاة توضيحية** للوحة، وليست لقطة حقيقية.

- الدخول: `http://localhost:3000` والمستخدم `admin` وكلمة السر `GRAFANA_PASSWORD`. اللوحة: **Dashboards ← NetObs ← Network Observability & Security**.
- مصدر البيانات (ClickHouse) واللوحة يُجهَّزان تلقائياً (Provisioning).
- اللوحات: Total events وAlerts وDenied connections وFailed VPN logins، وBandwidth، وBlocked traffic، وTop talkers، وVPN failed logins، وAlerts by rule، وLatest alerts.
- **اضبط النطاق الزمني على Last 3 days**، لأن بيانات الـ Replay زمنها قبل 48 ساعة وإلا تظهر "No data".

**Telegram:** أنشئ بوتاً من **@BotFather** (`/newbot`) لتحصل على Token، وأرسل رسالة للبوت، ثم افتح `https://api.telegram.org/bot<TOKEN>/getUpdates` وخذ `chat.id`، وضعهما في `.env` (`TELEGRAM_BOT_TOKEN` و`TELEGRAM_CHAT_ID`)، ثم `python detection/telegram_notifier.py`. يقرأ من **آخر نقطة**، فشغّله **قبل** توليد التنبيهات، ويمنع تكرار نفس (القاعدة، المصدر) خلال 5 دقائق.

## 12. Azure

<p align="center"><img src="docs/gifs/azure_setup.gif" width="820" alt="azure setup"></p>

| الشيء | الاسم |
|---|---|
| Resource Group | `rg-netobs-dev` |
| Storage Account (ADLS Gen2، Hierarchical namespace مفعّل) | `netobsdl742` (اسمك أنت: حروف صغيرة وأرقام فقط) |
| Containers | `bronze` و`silver` و`checkpoints` |
| App registration (Service Principal) | `sp-netobs-spark` |
| الدور على الـ Storage | `Storage Blob Data Contributor` |
| Key Vault | `kv-netobs-742` |
| السر داخله | `spark-client-secret` |
| Budget | `netobs-budget` (10 دولار، تنبيه عند 80%) |

**الخطوات (Portal):** Resource Group ← Storage Account (فعّل **Hierarchical namespace** من تاب Advanced، ولا يمكن تفعيله بعد الإنشاء) ← الـ Containers ← App registration + Client secret (انسخ عمود **Value** فوراً) ← دور `Storage Blob Data Contributor` للـ Service Principal على الـ Storage ← Key Vault (RBAC) مع منح نفسك `Key Vault Secrets Officer` ثم إضافة السر ← Budget.

**`.env` للتشغيل على Azure:**
```
LAKE_MODE=azure
AZURE_STORAGE_ACCOUNT=netobsdl742
AZURE_TENANT_ID=...
AZURE_CLIENT_ID=...
AZURE_CLIENT_SECRET=          # فارغ لو تستخدم Key Vault
KEYVAULT_NAME=kv-netobs-742
KEYVAULT_SECRET_NAME=spark-client-secret
```
مع Key Vault نفّذ `az login` قبل تشغيل Spark. وإن منعتك الجامعة من إنشاء Service Principal، استخدم `AZURE_STORAGE_KEY` كبديل مؤقت.

**الدليل على أن الطبقة تعمل:** ملفات Delta (`_delta_log` وملفات parquet) في `bronze` و`silver`:
```
az storage fs file list -f silver --account-name netobsdl742 --auth-mode login -o table
```
الأخطاء الشائعة: `403 AuthorizationPermissionMismatch` (الدور لم يُمنح أو لم يُفعَّل، انتظر 5 دقائق)، و`invalid client secret` (نسخت Secret ID بدل Value). وبعد التسليم: `az group delete -n rg-netobs-dev --yes --no-wait`.

## 13. هيكل المشروع

```
├── docker-compose.yml          # Kafka + ClickHouse + Grafana
├── docker-compose.airflow.yml  # Airflow (اختياري)
├── .env.example                # قالب المتغيرات (انسخه إلى .env)
├── Makefile                    # اختصارات
├── kafka/create_topics.sh      # إنشاء الـ Topics يدوياً (بديل)
├── clickhouse/init.sql         # جداول ClickHouse
├── producer/                   # replay_cic.py + fw_simulator.py + fw_format.py
├── shared/cic.py               # تنظيف CIC (مشترك)
├── spark/                      # run.py + config.py + jobs.py + transforms.py + detect.py
├── detection/                  # rules_config.py + rules_batch.py + telegram_notifier.py
├── dbt/                        # نماذج Gold + اختبارات + profiles
├── grafana/                    # provisioning + dashboard
├── ml/                         # train_xgb.py + evaluate.py + inspect_models.py (+ artifacts غير مرفوعة)
├── airflow/dags/               # DAG الدفعات
├── azure/setup_azure.sh        # تجهيز Azure بأمر واحد (اختياري)
├── tests/                      # pytest
├── docs/                       # schema + architecture + team roles + gifs + make_gifs.py
├── data/                       # ملفات CSV (ليست على GitHub)
└── .github/workflows/ci.yml    # CI
```

## 14. تشغيل المشروع

<p align="center"><img src="docs/gifs/terminal_run.gif" width="820" alt="terminal run"></p>

> المخرجات في الصورة (`Healthy` و`49,999` و`netflow 49999` و`fw_logs 1119`) **حقيقية** من تشغيل الفريق.

**المتطلبات:** macOS مع Docker Desktop (Memory = 4 GB)، وJava 17، وPython **3.12**، وملفات CSV في `data/`.

```
brew install openjdk@17 python@3.12
/opt/homebrew/bin/python3.12 -m venv .venv
source .venv/bin/activate
pip install -r producer/requirements.txt -r spark/requirements.txt -r detection/requirements.txt pytest ruff pandas numpy
cp .env.example .env
python -m pytest -q          # المتوقع: 10 passed
```
في `.env`: `LAKE_MODE=local` في البداية، و`LOCAL_LAKE_PATH` بمسار بسيط بلا حروف عربية أو مسافات (مثل `/Users/<اسمك>/netobs-lake`)، وكلمتا سر لـ `CLICKHOUSE_PASSWORD` و`GRAFANA_PASSWORD`.

**1) البنية:**
```
docker compose down -v
docker compose up -d
docker compose ps -a                # kafka-init لازم Exited (0)
```
**2) Spark (Terminal 1، يبقى شغالاً):**
```
source .venv/bin/activate
python spark/run.py
```
المتوقع: `[spark] lake mode = local  jobs = ['bronze', 'silver', 'detect']`. تحذيرات `WARN` عادية.

**3) الداتا (Terminal 2):**
```
python producer/replay_cic.py --only tuesday --limit 50000 --speed 0
python producer/fw_simulator.py --rate 20 --duration 60
```
**4) اختبار التنبيهات:**
```
python producer/replay_cic.py --only portscan --speed 0
python producer/fw_simulator.py --rate 20 --duration 400 --attack portscan --inject-every 60
```
**5) Gold وML:**
```
make dbt                                # في بيئة dbt
python ml/train_xgb.py --nrows 300000   # نموذج XGBoost الأساسي
python ml/evaluate.py                   # مقارنة القواعد بالنموذج
```
**6) للتشغيل على Azure:** نفّذ القسم 12 ثم غيّر `LAKE_MODE=azure` وصفّر الحالة (`docker compose down -v` ثم `up -d`) وأعد تشغيل Spark.

**التصفير:** `docker compose down -v` ثم `rm -rf ~/netobs-lake` (أو امسح محتوى الـ Containers على Azure). وبعد أي `down` يجب مسح الـ checkpoints، وإعادة الـ Replay بلا تصفير تكرر البيانات.

## 15. التحقق من أن كل شيء يعمل

| المرحلة | الأمر | المتوقع |
|---|---|---|
| Docker | `docker compose ps -a` | `kafka` Healthy، و`kafka-init` Exited (0) |
| Topics | `docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:19092 --list` | `alerts` و`dlq` و`fw_logs` و`netflow` و`silver_events` |
| ClickHouse | `docker exec clickhouse clickhouse-client -u netobs --password PW -q "SHOW TABLES FROM netobs"` | 6 جداول |
| وصول الداتا | `SELECT source_type, count() FROM netobs.silver_events GROUP BY source_type` | `netflow` يساوي عدد رسائل الـ Replay |
| الـ Lake | `ls ~/netobs-lake/bronze/events ~/netobs-lake/silver/events` | `_delta_log` وأقسام |
| التنبيهات | `SELECT rule, count() FROM netobs.alerts GROUP BY rule` | أكبر من صفر بعد ملفات الهجمات |
| Gold | `SHOW TABLES FROM gold` | 5 جداول |
| الاختبارات | `python -m pytest -q` | `10 passed` |

## 16. العمل الجماعي وCI

<p align="center"><img src="docs/gifs/team_workflow.gif" width="820" alt="team workflow"></p>

- لا Push مباشر على `main`: كل مهمة في branch (`feature/...`) ثم Pull Request يراجعه عضو من دور مجاور.
- **GitHub Actions:** `ruff check .` و`pytest -q` (تيستات Spark تُتخطى لأنها تحتاج pyspark) و`docker compose config -q`.
- الأسرار لا تُرفع أبداً (`.env` متجاهل). شاركوها بشكل خاص أو عبر Key Vault.

| # | الدور | المجلدات |
|---|---|---|
| 1 | Data Source & Ingestion | `producer/`, `kafka/` |
| 2 | Streaming (Spark) | `spark/`, `docs/schema.md` |
| 3 | Cloud & DevOps | `docker-compose*.yml`, `azure/`, `airflow/`, `.github/` |
| 4 | Detection Engineer | `detection/` |
| 5 | Analytics Engineer | `dbt/`, `grafana/`, `clickhouse/` |
| 6 | ML & Documentation | `ml/`, `docs/` |

## 17. المشاكل الشائعة وحلولها

| المشكلة | الحل |
|---|---|
| `zsh: command not found: az` | `brew install azure-cli` |
| `no such service: #` أو `grep: #: No such file` | انسخ الأمر فقط، بدون التعليقات بعد `#` |
| تيستات Spark تفشل بـ `PicklingError` و`RecursionError` | استخدم Python 3.12 (النسخ الأحدث غير مدعومة من PySpark 3.5.1) |
| `ModuleNotFoundError: pandas` من `pytest` | شغّل `python -m pytest`، وتأكد من تفعيل `.venv` مرة واحدة |
| مشاكل مسارات Spark/Delta | `LOCAL_LAKE_PATH` بمسار بسيط بلا عربي ومسافات |
| `silver_events` فاضي | تأكد أن Spark يعمل والـ Replay طبع `done`، وراجع الـ logs |
| ClickHouse بلا جداول | `init.sql` يعمل مرة واحدة: `docker compose down -v && docker compose up -d` |
| Grafana: No data | النطاق الزمني Last 3 days |
| لا تنبيهات | أرسل ملفات بها هجمات وانتظر مرور الـ watermark (5 دقائق) |
| بيانات مكررة | أعدت الـ Replay بدون تصفير |
| Spark يتخبط بعد إعادة تشغيل Kafka | امسح الـ checkpoints (`rm -rf ~/netobs-lake`) |
| Azure `403` | دور `Storage Blob Data Contributor` غير ممنوح أو لم يُفعَّل |
| `libomp.dylib` عند XGBoost على الماك | `brew install libomp` |

## 18. الحالة الحالية وحدود المشروع

- **اختُبر بتيستات:** تنظيف الداتا وصيغة syslog وتحويلات Spark وقواعد الكشف (10 تيستات).
- **ظهر عند تشغيل الفريق:** Docker (الخدمات الثلاث والـ Topics والجداول الستة)، وSpark بدأ بدون أخطاء، ووصلت **49,999** رسالة `netflow` و**1,119** `fw_logs` إلى ClickHouse، وملفات Delta في Bronze وSilver.
- **على الفريق إكمال وتوثيق نتائجه:** لوحات Grafana بالبيانات، وتنبيهات Telegram، وdbt، ومقارنة القواعد بالنموذج (`comparison_*.csv`)، وربط نموذج AI-IPS بالداتا (اذكروا السكريبت المستخدم ونتائجه)، ولقطات Azure.
- **حدود معروفة:** عتبة Blocked-traffic ثابتة (لا baseline)، وقاعدة Exfiltration غير منفذة، وتقييم النموذج على داتا تدرّب عليها متفائل، والـ Gold في ClickHouse فقط.
- **اختياري لاحقاً:** Terraform وEvent Hubs وDatabricks وPrometheus وData Factory، ونموذج بتصنيف نوع الهجمة مع SHAP.

## 19. مرجع الأوامر

```
docker compose up -d           # تشغيل
docker compose ps -a           # الحالة
docker compose down -v         # تصفير كامل
python spark/run.py            # Spark
python producer/replay_cic.py --only tuesday --speed 0
python producer/fw_simulator.py --rate 20 --inject-every 60
python detection/telegram_notifier.py
make dbt                       # Gold + اختباراته
python -m pytest -q            # التيستات
python docs/make_gifs.py       # إعادة توليد الصور المتحركة (يحتاج pillow وmatplotlib)
```

</div>
