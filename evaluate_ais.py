"""Measure a one-minute dead-reckoning forecast and predict its absolute error."""
import hashlib
import json
from pathlib import Path
import sqlite3
import struct
from urllib.request import urlopen
import numpy as np
import pandas as pd
from sklearn.ensemble import RandomForestRegressor
from sklearn.model_selection import GroupShuffleSplit

ROOT = Path(__file__).resolve().parent
REV = "76ef15d4200ccb6c9d9971cdd3c3cfc86df05a76"
URL = f"https://raw.githubusercontent.com/movingpandas/movingpandas-examples/{REV}/data/ais.gpkg"
HASH = "038c98af738e29cdac5d91a1829eb88a4b7cf94fedbf6f6cf8e04982bd65e4e3"


def observations(path):
    if not path.exists():
        data = urlopen(URL, timeout=120).read()
        if hashlib.sha256(data).hexdigest() != HASH:
            raise ValueError("Unexpected download")
        path.write_bytes(data)
    if hashlib.sha256(path.read_bytes()).hexdigest() != HASH:
        raise ValueError("Unexpected AIS source")
    with sqlite3.connect(f"file:{path}?mode=ro", uri=True) as db:
        df = pd.read_sql_query("SELECT Timestamp,MMSI,geom,SOG,COG FROM aisdk_20170705_gothenburg2", db)
    # This pinned GeoPackage has 8-byte headers, then little-endian WKB points.
    df["lon"], df["lat"] = zip(*(struct.unpack_from("<dd", g, 13) for g in df.geom))
    df["t"] = pd.to_datetime(df.Timestamp, format="%d/%m/%Y %H:%M:%S")
    return df


def examples(raw):
    df = raw.dropna().sort_values(["MMSI", "t"]).drop_duplicates(["MMSI", "t"])
    valid = df.SOG.between(0, 60) & df.COG.between(0, 360, inclusive="left")
    df = df.loc[valid].copy()
    prev = df.groupby("MMSI")[["t", "SOG", "COG"]].shift()
    df["gap"] = (df.t-prev.t).dt.total_seconds()
    df["turn"] = ((df.COG-prev.COG+180) % 360-180)/df.gap
    df["accel"] = (df.SOG-prev.SOG)/df.gap
    future = df[["MMSI", "t", "lat", "lon"]].copy()
    future["t"] -= pd.Timedelta(seconds=60)
    rows = df[df.gap.between(1, 30) & (df.SOG >= 2)].merge(
        future, on=["MMSI", "t"], suffixes=("", "_end"), validate="one_to_one")
    distance = rows.SOG * 1852 / 60
    angle = np.radians(rows.COG)
    rows["sin"], rows["cos"] = np.sin(angle), np.cos(angle)
    rows["pred_lat"] = rows.lat + distance * rows.cos / 111195
    rows["pred_lon"] = rows.lon + distance * rows.sin / (111195*np.cos(np.radians(rows.lat)))
    rows["error"] = 111195*np.hypot(rows.lat_end-rows.pred_lat,
                    (rows.lon_end-rows.pred_lon)*np.cos(np.radians(rows.lat)))
    return rows


def main():
    raw = observations(Path("ais.gpkg"))
    rows = examples(raw)
    train, test = next(GroupShuffleSplit(n_splits=1, test_size=.25, random_state=42)
                       .split(rows, groups=rows.MMSI))
    a, b = rows.iloc[train], rows.iloc[test].copy()
    assert set(a.MMSI).isdisjoint(b.MMSI)
    features = ["SOG", "sin", "cos", "turn", "accel", "gap"]
    model = RandomForestRegressor(n_estimators=120, min_samples_leaf=10, random_state=42)
    model.fit(a[features], a.error)
    b["estimated"] = model.predict(b[features])
    b["loss"] = abs(b.error-b.estimated)
    b["baseline"] = abs(b.error-a.error.median())
    report = dict(source=URL, rows=len(raw), vessels=raw.MMSI.nunique(),
                  train_rows=len(a), test_rows=len(b), train_ships=a.MMSI.nunique(),
                  test_ships=b.MMSI.nunique(), features=features,
                  median_position_error_m=b.error.median(), p90_position_error_m=b.error.quantile(.9),
                  baseline_mae_m=b.baseline.mean(), forest_mae_m=b.loss.mean(),
                  equal_vessel_mae_m=b.groupby("MMSI")[["baseline","loss"]].mean().mean().to_dict())
    (ROOT / "metrics.json").write_text(json.dumps(report, indent=2))
    print(report)
    # Uniformly spaced test cases in time order, independent of prediction error.
    ordered = b.sort_values(["t","MMSI"])
    chosen = ordered.iloc[np.linspace(0, len(b)-1, min(len(b), 100), dtype=int)]
    cols = ["t","lat","lon","SOG","COG","lat_end","lon_end","pred_lat","pred_lon","error","estimated"]
    chosen[cols].to_json(ROOT / "static/cases.json", orient="records", date_format="iso", double_precision=8)


if __name__ == "__main__":
    main()
