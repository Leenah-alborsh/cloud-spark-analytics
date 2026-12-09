"""Create small synthetic datasets for local tests (taxi-like parquet, CSV, JSON lines)."""
import json
import os
import sys

import numpy as np
import pandas as pd

OUT = sys.argv[1] if len(sys.argv) > 1 else "tests/data"
rng = np.random.default_rng(7)


def taxi_month(year, month, n, passenger_as_float):
    start = pd.Timestamp(year=year, month=month, day=1)
    pickup = start + pd.to_timedelta(rng.integers(0, 28 * 24 * 3600, n), unit="s")
    distance = np.round(rng.gamma(2.0, 1.6, n), 2)
    duration_min = np.clip(distance * rng.normal(4.0, 1.0, n) + rng.normal(5, 2, n), 0.5, 200)
    dropoff = pickup + pd.to_timedelta(duration_min * 60, unit="s")
    fare = np.round(3.0 + 2.5 * distance + 0.6 * duration_min + rng.normal(0, 2, n), 2)
    payment = rng.choice([1, 2, 3, 4], n, p=[0.72, 0.24, 0.02, 0.02])
    tip = np.where(payment == 1, np.round(fare * rng.uniform(0, 0.3, n), 2), 0.0)
    passengers = rng.choice([1, 1, 1, 2, 3, 4, 5, 6, 0], n).astype(float if passenger_as_float else "int64")
    df = pd.DataFrame({
        "VendorID": rng.choice([1, 2], n).astype("int32"),
        "tpep_pickup_datetime": pickup,
        "tpep_dropoff_datetime": dropoff,
        "passenger_count": passengers,
        "trip_distance": distance,
        "RatecodeID": rng.choice([1, 1, 1, 2, 5], n).astype("int64"),
        "store_and_fwd_flag": rng.choice(["N", "Y"], n, p=[0.99, 0.01]),
        "PULocationID": rng.integers(1, 30, n).astype("int32"),
        "DOLocationID": rng.integers(1, 30, n).astype("int32"),
        "payment_type": payment.astype("int64"),
        "fare_amount": fare,
        "tip_amount": tip,
        "total_amount": np.round(fare + tip + 3.5, 2),
        "Airport_fee": rng.choice([0.0, 1.75], n, p=[0.9, 0.1]),
    })
    # a few dirty rows: missing values, negative fares, duplicates
    df.loc[df.sample(frac=0.02, random_state=1).index, "passenger_count"] = np.nan
    df.loc[df.sample(frac=0.01, random_state=2).index, "fare_amount"] = -5.0
    df = pd.concat([df, df.head(50)], ignore_index=True)
    return df


def main():
    os.makedirs(f"{OUT}/taxi", exist_ok=True)
    # January: microsecond timestamps (like the real TLC files); February: nanoseconds and other int types
    jan = taxi_month(2024, 1, 30000, passenger_as_float=True)
    for c in ("tpep_pickup_datetime", "tpep_dropoff_datetime"):
        jan[c] = jan[c].astype("datetime64[us]")
    jan.to_parquet(f"{OUT}/taxi/yellow_tripdata_2024-01.parquet", index=False, coerce_timestamps="us")
    taxi_month(2024, 2, 30000, passenger_as_float=False).to_parquet(f"{OUT}/taxi/yellow_tripdata_2024-02.parquet", index=False)

    zones = pd.DataFrame({"LocationID": range(1, 30),
                          "Borough": rng.choice(["Manhattan", "Queens", "Brooklyn", "Bronx"], 29),
                          "Zone": [f"Zone {i}" for i in range(1, 30)], "service_zone": "Yellow Zone"})
    zones.to_csv(f"{OUT}/taxi_zone_lookup.csv", index=False)

    n = 5000
    sales = pd.DataFrame({
        "Order Date": pd.date_range("2024-01-01", periods=n, freq="37min").strftime("%Y-%m-%d %H:%M:%S"),
        "Region": rng.choice(["North", "South", "East", "West"], n),
        "Category": rng.choice(["Books", "Toys", "Food", "Tech"], n),
        "Units": rng.integers(1, 20, n),
        "Unit Price": np.round(rng.uniform(2, 80, n), 2),
    })
    sales["Revenue"] = np.round(sales["Units"] * sales["Unit Price"], 2)
    sales.loc[sales.sample(frac=0.03, random_state=3).index, "Region"] = None
    sales.to_csv(f"{OUT}/sales.csv", index=False)

    with open(f"{OUT}/events.json", "w") as fh:
        for i in range(2000):
            fh.write(json.dumps({"user": int(rng.integers(1, 200)), "action": str(rng.choice(["view", "click", "buy"])),
                                 "value": float(np.round(rng.uniform(0, 50), 2))}) + "\n")
    print("sample data written to", OUT)


if __name__ == "__main__":
    main()
