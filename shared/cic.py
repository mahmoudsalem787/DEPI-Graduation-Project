"""Helpers لتنظيف CIC-IDS2017 (TrafficLabelling). بتستخدمهم الـ Producer والـ ML والتيستس."""
import re
from pathlib import Path

import pandas as pd

DAY_ORDER = {"monday": 0, "tuesday": 1, "wednesday": 2, "thursday": 3, "friday": 4}

# الأعمدة اللي الـ Producer محتاجها (بعد strip للمسافات)
NEEDED = [
    "Flow ID",
    "Source IP",
    "Source Port",
    "Destination IP",
    "Destination Port",
    "Protocol",
    "Timestamp",
    "Flow Duration",
    "Total Fwd Packets",
    "Total Backward Packets",
    "Total Length of Fwd Packets",
    "Total Length of Bwd Packets",
    "Flow Bytes/s",
    "Flow Packets/s",
    "SYN Flag Count",
    "ACK Flag Count",
    "RST Flag Count",
    "Packet Length Mean",
    "Packet Length Std",
    "Fwd Packet Length Mean",
    "Bwd Packet Length Mean",
    "Label",
]


def clean_columns(df: pd.DataFrame) -> pd.DataFrame:
    df.columns = [c.strip() for c in df.columns]
    return df


def clean_label(label) -> str:
    """'Web Attack \x96 Brute Force' -> 'Web Attack - Brute Force'."""
    s = re.sub(r"[^\x00-\x7F]", "-", str(label))
    return re.sub(r"\s+", " ", s).strip()


def fix_timestamps(series: pd.Series) -> pd.Series:
    """التاريخ d/m/Y بدقة دقيقة. الساعات 1-7 معناها PM (الداتا ناقصها AM/PM)."""
    ts = pd.to_datetime(series.astype(str).str.strip(), format="mixed", dayfirst=True,
                        errors="coerce")
    return ts.where(ts.dt.hour >= 8, ts + pd.Timedelta(hours=12)).where(ts.notna())


def read_cic(path, usecols=None, nrows=None) -> pd.DataFrame:
    """بيقرأ ملف CSV وينضف الأعمدة والـ Labels والـ Timestamp ويشيل inf/NaN في الأرقام."""
    wanted = None if usecols is None else {c.strip() for c in usecols}
    df = pd.read_csv(
        path, encoding="latin1", nrows=nrows, low_memory=False,
        usecols=None if wanted is None else (lambda c: c.strip() in wanted),
    )
    df = clean_columns(df)
    df["Label"] = df["Label"].map(clean_label)
    df["Timestamp"] = fix_timestamps(df["Timestamp"])
    df = df.dropna(subset=["Timestamp"])
    num = df.select_dtypes("number").columns
    df[num] = df[num].replace([float("inf"), float("-inf")], float("nan"))
    return df.sort_values("Timestamp", kind="stable").reset_index(drop=True)


def ordered_files(data_dir) -> list[Path]:
    """الملفات بترتيب أيام الأسبوع (الصبح قبل بعد الضهر)."""
    files = sorted(Path(data_dir).glob("*.csv"))

    def key(p: Path):
        name = p.name.lower()
        day = next((v for k, v in DAY_ORDER.items() if name.startswith(k)), 9)
        return day, "afternoon" in name, name

    return sorted(files, key=key)
