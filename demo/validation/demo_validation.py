#!/usr/bin/env python
"""
Demo script for RenTech Pipeline Validation
Run from the repository root: python demo/validation/demo_validation.py
"""
import subprocess
import sys
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent
ROOT = SCRIPT_DIR.parents[1]
PYTHON = sys.executable


def run(args, description):
    print(f"\n{'='*60}")
    print(f"[DEMO] {description}")
    print(f"$ {' '.join(args)}")
    print(f"{'='*60}")
    result = subprocess.run(args, cwd=ROOT, capture_output=True, text=True)
    if result.stdout:
        print(result.stdout)
    if result.stderr:
        print(result.stderr, file=sys.stderr)
    return result.returncode == 0


def main():
    print("RenTech Pipeline Validation Demo")
    print("="*60)

    # 1. Generate test datasets
    run([PYTHON, str(SCRIPT_DIR / "test_validation_data.py"), "all"], "Generate 3 test partitions")

    # 2. Transform + Validate comprehensive test (should have 2 FK failures)
    run([PYTHON, "-m", "pipeline.run_transform", "--date", "2026-09-20"], "Transform comprehensive test data")
    run([PYTHON, "-m", "pipeline.validate_transform", "--date", "2026-09-20"], "Validate comprehensive test")

    # 3. Transform + Validate failing test (minimal data, FK orphans)
    run([PYTHON, "-m", "pipeline.run_transform", "--date", "2026-09-21"], "Transform failing test data")
    run([PYTHON, "-m", "pipeline.validate_transform", "--date", "2026-09-21"], "Validate failing test")

    # 4. Show validation reports
    print("\n" + "="*60)
    print("VALIDATION REPORTS")
    print("="*60)

    import json
    for date in ["2026-09-20", "2026-09-21"]:
        path = ROOT / "data" / "transformed" / f"dt={date}" / "_validation.json"
        if path.exists():
            with open(path) as f:
                data = json.load(f)
            print(f"\n{date} - Status: {data['status']}")
            fails = [c for c in data['checks'] if c['status'] == 'FAIL']
            passes = [c for c in data['checks'] if c['status'] == 'PASS']
            print(f"   PASS: {len(passes)} | FAIL: {len(fails)}")
            for failure in fails:
                print(f"      FAIL {failure['check_id']}: {failure['description']} ({failure['details']})")

    # 5. Extract validation test
    print("\n" + "="*60)
    print("EXTRACT VALIDATION (V4-V7)")
    print("="*60)
    extract_script = """
import polars as pl
from pathlib import Path
from pipeline.validate_extract import validate_extraction
partition = Path('data/raw/dt=2026-09-22')
frames = {t: pl.read_parquet(partition / f'{t}.parquet') for t in ['profiles', 'inventory_items', 'transactions', 'payments']}
result = validate_extraction(frames, partition)
print('Status:', result.status)
print('Errors:', result.errors)
print('Warnings:', result.warnings)
"""
    run([PYTHON, "-c", extract_script], "Run extract validation on null-ID test data")

    print("\n" + "="*60)
    print("Demo complete!")
    print("="*60)


if __name__ == "__main__":
    main()
