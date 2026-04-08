"""
csv_to_parquet.py
-----------------
Run this ONCE on your machine to convert the sample CSV files to Parquet.

Requirements:
    pip install pandas pyarrow

Usage:
    python csv_to_parquet.py
"""

import pandas as pd
from pathlib import Path

files = [
    ("wide.csv", "wide.parquet"),
    ("wide_large.csv", "wide_large.parquet"),
]

for csv_file, parquet_file in files:
    if not Path(csv_file).exists():
        print(f"Skipping {csv_file} (not found)")
        continue

    print(f"Converting {csv_file} → {parquet_file} ...")
    df = pd.read_csv(csv_file)

    # Cast numeric columns properly
    float_cols = ["temp", "noise", "voltage", "pm25"]
    int_cols   = ["humidity", "pressure", "co2", "light"]

    for col in float_cols:
        if col in df.columns:
            df[col] = df[col].astype("float64")
    for col in int_cols:
        if col in df.columns:
            df[col] = df[col].astype("Int32")  # nullable int

    df.to_parquet(parquet_file, index=False, engine="pyarrow")

    size_kb = Path(parquet_file).stat().st_size / 1024
    print(f"  Done! {len(df)} rows, {len(df.columns)} columns, {size_kb:.1f} KB")
    print(f"  Schema: {list(df.dtypes.items())}\n")

print("All done! Now run pmelt:")
print("  cargo build --release")
print("  ./target/release/pmelt melt --id device_id --id timestamp wide.parquet long.csv")
print("  ./target/release/pmelt melt --id device_id --id timestamp wide_large.parquet long_large.csv")
