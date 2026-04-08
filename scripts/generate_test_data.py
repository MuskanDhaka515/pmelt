"""
generate_test_data.py

Generates a sample wide-format Parquet file for testing pmelt.
Requires: pip install pandas pyarrow

Usage:
    python generate_test_data.py
    python generate_test_data.py --rows 100000 --out data/wide_large.parquet
"""

import argparse
import pandas as pd
import numpy as np
from pathlib import Path


def generate_wide_data(num_rows: int = 1000, num_features: int = 10) -> pd.DataFrame:
    """Generate a wide-format sensor dataset."""
    np.random.seed(42)

    device_ids = [f"D{i:04d}" for i in range(num_rows)]
    timestamps = pd.date_range("2026-01-01", periods=num_rows, freq="1min")

    data = {
        "device_id": device_ids,
        "timestamp": timestamps.astype(str),
    }

    feature_names = [
        "temp", "humidity", "pressure", "co2", "noise",
        "light", "voltage", "current", "vibration", "pm25",
    ]

    for i in range(num_features):
        fname = feature_names[i] if i < len(feature_names) else f"feature_{i}"
        data[fname] = np.round(np.random.uniform(0, 100, num_rows), 2)

    # Inject some nulls for realism (5% null rate)
    df = pd.DataFrame(data)
    for feat in feature_names[:num_features]:
        null_mask = np.random.random(num_rows) < 0.05
        df.loc[null_mask, feat] = None

    return df


def main():
    parser = argparse.ArgumentParser(description="Generate wide Parquet test data for pmelt")
    parser.add_argument("--rows", type=int, default=1000, help="Number of rows (default: 1000)")
    parser.add_argument("--features", type=int, default=5, help="Number of feature columns (default: 5)")
    parser.add_argument("--out", default="data/wide.parquet", help="Output path")
    args = parser.parse_args()

    Path(args.out).parent.mkdir(parents=True, exist_ok=True)

    print(f"Generating {args.rows} rows × {args.features} features...")
    df = generate_wide_data(num_rows=args.rows, num_features=args.features)

    df.to_parquet(args.out, index=False, engine="pyarrow")
    print(f"Saved to: {args.out}")
    print(f"Schema:\n{df.dtypes}")
    print(f"\nSample:\n{df.head(3)}")
    print(f"\nFile size: {Path(args.out).stat().st_size / 1024:.1f} KB")


if __name__ == "__main__":
    main()
