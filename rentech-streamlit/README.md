# RenTech Streamlit Dashboard

Simple reporter over the `mart` and `ctl` schemas in the `rentech-mart` Supabase
project. Reads `TARGET_DATABASE_URL` from the repository root `.env`; the app
only issues SELECT queries.

## Run

```powershell
cd rentech-streamlit
python -m pip install -r requirements.txt
python -m streamlit run app.py
```

Opens at http://localhost:8501. Use `python -m streamlit` if `streamlit` is not
on PATH. The page caches queries for 60 seconds; use **Refresh data** in the
sidebar after a load. The dashboard shows the latest committed mart state,
including WARNING batches; check the sidebar batch status before using figures.

## Views

### Performance tab

- KPI cards: rental revenue, rentals, collected, outstanding
- Revenue trend with 7-day average, peak marker, and today line
- Status mix donut and revenue/category bars
- Top items with rental counts (deleted/test items excluded)
- Collections by category (collected vs outstanding)
- Past-due aging for open rentals (1-7 / 8-14 / 15-30 / 31+ days)
- Sidebar: latest batch and status; **Refresh data** clears the 60s cache

### ETL pipeline tab

- Stage flow: source -> raw -> silver -> mart, with row counts and checks
- Latest batch metrics and batch history (`ctl.load_batch`)
- Per-table load log for the latest run (`ctl.load_table_log`)
- Load (`PL`/`PO`) and transform (`V`) quality checks, including warnings
- Rejection audit (`ctl.load_rejection`)
- Handover manifest, raw extract counts, watermark, and run commands
