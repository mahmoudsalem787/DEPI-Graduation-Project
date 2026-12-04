import pandas as pd

from shared.cic import clean_columns, clean_label, fix_timestamps, ordered_files, read_cic


def test_clean_columns():
    df = clean_columns(pd.DataFrame(columns=[" Source IP", "Label "]))
    assert list(df.columns) == ["Source IP", "Label"]


def test_clean_label_weird_char():
    assert clean_label("Web Attack \x96 Brute Force") == "Web Attack - Brute Force"
    assert clean_label("BENIGN") == "BENIGN"


def test_timestamps_pm_fix_and_dayfirst():
    s = pd.Series(["4/7/2017 8:42", "4/7/2017 1:05", "4/7/2017 12:30", "garbage"])
    out = fix_timestamps(s)
    assert out[0] == pd.Timestamp("2017-07-04 08:42")
    assert out[1] == pd.Timestamp("2017-07-04 13:05")   # 1:05 => PM
    assert out[2] == pd.Timestamp("2017-07-04 12:30")
    assert pd.isna(out[3])


def test_read_cic(tmp_path):
    p = tmp_path / "Tuesday-WorkingHours.pcap_ISCX.csv"
    p.write_bytes(
        b"Flow ID, Source IP, Destination Port, Timestamp, Flow Bytes/s, Label\n"
        b"a,1.1.1.1,22,4/7/2017 9:00,Infinity,FTP-Patator\n"
        b"b,1.1.1.2,80,4/7/2017 8:50,10,Web Attack \x96 XSS\n")
    df = read_cic(p)
    assert list(df["Flow ID"]) == ["b", "a"]  # مرتب بالزمن
    assert df["Flow Bytes/s"].isna().sum() == 1  # Infinity -> NaN
    assert df["Label"][0] == "Web Attack - XSS"


def test_ordered_files(tmp_path):
    for n in ["Friday-WorkingHours-Afternoon-DDos.csv", "Monday-WorkingHours.csv",
              "Friday-WorkingHours-Morning.csv"]:
        (tmp_path / n).write_text("x")
    names = [f.name for f in ordered_files(tmp_path)]
    assert names == ["Monday-WorkingHours.csv", "Friday-WorkingHours-Morning.csv",
                     "Friday-WorkingHours-Afternoon-DDos.csv"]
