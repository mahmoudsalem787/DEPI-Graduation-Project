"""عتبات قواعد الكشف. مصدر واحد بيستخدمه Spark والـ evaluation عشان المقارنة عادلة."""

PORT_SCAN_DISTINCT_TARGETS = 100    # أكتر من 100 destination port أو host مختلف
PORT_SCAN_WINDOW = "1 minute"

BRUTE_FORCE_FAILURES = 20           # أكتر من 20 محاولة فاشلة
BRUTE_FORCE_WINDOW = "5 minutes"
BLOCKED_PER_MINUTE = 50             # denies من نفس المصدر في الدقيقة (عتبة ثابتة)
BLOCKED_WINDOW = "1 minute"

WATERMARK = "5 minutes"
