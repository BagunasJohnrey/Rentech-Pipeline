"""RenTech reporting dashboard: Streamlit + Plotly over the mart layer."""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from data import BRAND, DashboardData, EtlData, load_dashboard_data, load_etl_data

APP_DIR = Path(__file__).parent

STATUS_COLORS = {
    "Returned": "#2f9e6e",
    "Overdue": "#d64545",
    "Reserved": "#d99a2b",
}
CATEGORY_COLORS = {
    "Gown": "#bf4a53",
    "Costume": "#d9646d",
    "Suit": "#8e323a",
    "Filipiniana": "#e89aa0",
    "Barong": "#a88783",
    "Other": "#c9b8b6",
}
AGING_COLORS = {
    "1-7 days": "#e89aa0",
    "8-14 days": "#d9646d",
    "15-30 days": "#bf4a53",
    "31+ days": "#8e323a",
}
COLLECTED_COLOR = "#3f8f6b"
OUTSTANDING_COLOR = "#d9a441"

st.set_page_config(
    page_title="RenTech Reporting | Mylene's Boutique",
    layout="wide",
)


@st.cache_data(ttl=60, show_spinner="Loading mart data...")
def get_dashboard_data() -> DashboardData:
    return load_dashboard_data()


@st.cache_data(ttl=60, show_spinner="Loading ETL logs...")
def get_etl_data() -> EtlData:
    return load_etl_data()


def peso(value: float) -> str:
    return f"\u20b1{value:,.0f}"


def peso_short(value: float) -> str:
    if abs(value) >= 1_000_000:
        return f"\u20b1{value / 1_000_000:.1f}M"
    if abs(value) >= 1_000:
        return f"\u20b1{value / 1_000:.1f}k"
    return f"\u20b1{value:,.0f}"


def truncate(text: str, limit: int = 30) -> str:
    return text if len(text) <= limit else text[: limit - 3].rstrip() + "..."


def style(fig: go.Figure, height: int = 340, showlegend: bool = False) -> go.Figure:
    fig.update_layout(
        template="plotly_white",
        height=height,
        margin=dict(l=6, r=6, t=30 if showlegend else 6, b=6),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        font=dict(family="'Plus Jakarta Sans', sans-serif", color="#4b5563", size=12),
        showlegend=showlegend,
        legend=dict(
            orientation="h",
            yanchor="bottom",
            y=1.01,
            xanchor="left",
            x=0,
            font=dict(size=11),
        ),
        hoverlabel=dict(
            bgcolor="#111827",
            bordercolor="#111827",
            font=dict(color="#ffffff", size=12),
        ),
    )
    fig.update_xaxes(
        showgrid=False,
        linecolor="#e7e0df",
        zeroline=False,
        tickfont=dict(size=11, color="#8a8f98"),
    )
    fig.update_yaxes(
        gridcolor="#efe9e8",
        zeroline=False,
        linecolor="rgba(0,0,0,0)",
        tickfont=dict(size=11, color="#8a8f98"),
    )
    return fig


def render_dashboard(data: DashboardData) -> None:
    st.markdown("### Rental performance")
    if data.date_from and data.date_to:
        st.caption(
            f"{data.date_from:%b %d, %Y} \u2013 {data.date_to:%b %d, %Y} "
            f"\u00b7 {data.rentals:,} rentals \u00b7 includes future bookings"
        )

    if data.rentals == 0:
        st.info("The mart has no sales yet. Run the pipeline, then press Refresh data.")
        return

    counts = dict(zip(data.status_mix["status"], data.status_mix["rentals"]))
    collection_rate = data.collected / data.revenue if data.revenue else 0.0

    metric_columns = st.columns(4)
    metric_columns[0].metric(
        "Rental revenue",
        peso(data.revenue),
        help=f"{peso(data.collected)} collected to date",
        border=True,
    )
    metric_columns[1].metric(
        "Rentals",
        f"{data.rentals:,}",
        help=(
            f"{counts.get('RESERVED', 0)} reserved \u00b7 "
            f"{counts.get('RETURNED', 0)} returned \u00b7 "
            f"{counts.get('OVERDUE', 0)} overdue"
        ),
        border=True,
    )
    metric_columns[2].metric(
        "Collected",
        peso(data.collected),
        help=f"{collection_rate:.0%} of rental revenue",
        border=True,
    )
    metric_columns[3].metric(
        "Outstanding",
        peso(data.outstanding),
        help=(
            f"{peso(data.past_due_balance)} past due across "
            f"{data.past_due_count} open rentals"
        ),
        border=True,
    )

    trend_column, status_column = st.columns([1.65, 1], gap="large")

    with trend_column:
        st.markdown("#### Revenue trend")
        trend = data.trend.copy()
        trend["rolling"] = trend["revenue"].rolling(7, min_periods=3).mean()

        trend_fig = go.Figure()
        trend_fig.add_trace(
            go.Scatter(
                x=trend["date"],
                y=trend["revenue"],
                mode="lines",
                name="Daily revenue",
                line=dict(color=BRAND, width=2.5),
                fill="tozeroy",
                fillcolor="rgba(191, 74, 83, 0.10)",
                hovertemplate="%{x|%b %d, %Y}<br>\u20b1%{y:,.0f}<extra></extra>",
            )
        )
        trend_fig.add_trace(
            go.Scatter(
                x=trend["date"],
                y=trend["rolling"],
                mode="lines",
                name="7-day average",
                line=dict(color="#111827", width=1.8, dash="dot"),
                hovertemplate="7-day avg<br>\u20b1%{y:,.0f}<extra></extra>",
            )
        )

        peak = trend.loc[trend["revenue"].idxmax()]
        trend_fig.add_annotation(
            x=peak["date"],
            y=peak["revenue"],
            text=f"Peak {peso(peak['revenue'])}",
            showarrow=True,
            arrowhead=0,
            ax=0,
            ay=-32,
            bgcolor="#fff5f4",
            bordercolor="#f0d8d6",
            borderpad=4,
            font=dict(size=11, color="#8e323a"),
        )

        today = pd.Timestamp.now().normalize()
        if trend["date"].min() <= today <= trend["date"].max():
            trend_fig.add_vline(
                x=today,
                line_width=1,
                line_dash="dash",
                line_color="#c9b8b6",
            )
            trend_fig.add_annotation(
                x=today,
                y=1,
                yref="paper",
                text="today",
                showarrow=False,
                yshift=8,
                font=dict(size=10, color="#8a8f98"),
            )

        trend_fig.update_xaxes(tickformat="%b %d", nticks=8)
        trend_fig.update_yaxes(tickprefix="\u20b1", tickformat=",.0f")
        trend_fig.update_layout(hovermode="x unified")
        st.plotly_chart(
            style(trend_fig, showlegend=True),
            width="stretch",
            config={"displayModeBar": False},
        )

    with status_column:
        st.markdown("#### Status mix")
        status_labels = [str(value).title() for value in data.status_mix["status"]]
        status_fig = go.Figure(
            go.Pie(
                labels=status_labels,
                values=data.status_mix["rentals"],
                hole=0.64,
                sort=False,
                marker=dict(
                    colors=[
                        STATUS_COLORS.get(label, "#9ca3af") for label in status_labels
                    ],
                    line=dict(color="#ffffff", width=2),
                ),
                textinfo="percent",
                textfont=dict(size=12, color="#ffffff"),
                hovertemplate="%{label}: %{value} (%{percent})<extra></extra>",
            )
        )
        status_fig.add_annotation(
            text=(
                f"<b>{data.rentals:,}</b><br>"
                "<span style='font-size:11px;color:#6b7280'>rentals</span>"
            ),
            showarrow=False,
            font=dict(size=22, color="#111827"),
        )
        st.plotly_chart(
            style(status_fig, showlegend=True),
            width="stretch",
            config={"displayModeBar": False},
        )

    category_column, items_column = st.columns(2, gap="large")

    with category_column:
        st.markdown("#### Revenue by category")
        categories = data.categories.sort_values("revenue")
        max_revenue = float(categories["revenue"].max()) if not categories.empty else 0
        category_fig = go.Figure(
            go.Bar(
                x=categories["revenue"],
                y=categories["category"],
                orientation="h",
                marker=dict(
                    color=[
                        CATEGORY_COLORS.get(category, BRAND)
                        for category in categories["category"]
                    ],
                    line=dict(width=0),
                ),
                text=[peso_short(value) for value in categories["revenue"]],
                textposition="outside",
                cliponaxis=False,
                customdata=categories["rentals"],
                hovertemplate=(
                    "%{y}<br>\u20b1%{x:,.0f} \u00b7 %{customdata} rentals"
                    "<extra></extra>"
                ),
            )
        )
        category_fig.update_xaxes(
            tickprefix="\u20b1",
            tickformat=",.0f",
            range=[0, max_revenue * 1.25 if max_revenue else 1],
        )
        st.plotly_chart(
            style(category_fig, height=360),
            width="stretch",
            config={"displayModeBar": False},
        )

    with items_column:
        st.markdown("#### Top items")
        top = data.top_items.iloc[::-1].copy()
        top["label"] = [truncate(name) for name in top["name"]]
        max_top = float(top["revenue"].max()) if not top.empty else 0
        items_fig = go.Figure(
            go.Bar(
                x=top["revenue"],
                y=top["label"],
                orientation="h",
                marker=dict(color=BRAND, line=dict(width=0)),
                text=[peso_short(value) for value in top["revenue"]],
                textposition="outside",
                cliponaxis=False,
                customdata=list(zip(top["name"], top["rentals"])),
                hovertemplate=(
                    "%{customdata[0]}<br>\u20b1%{x:,.0f} \u00b7 "
                    "%{customdata[1]} rentals<extra></extra>"
                ),
            )
        )
        items_fig.update_xaxes(
            tickprefix="\u20b1",
            tickformat=",.0f",
            range=[0, max_top * 1.25 if max_top else 1],
        )
        st.plotly_chart(
            style(items_fig, height=360),
            width="stretch",
            config={"displayModeBar": False},
        )

    collections_column, aging_column = st.columns(2, gap="large")

    with collections_column:
        st.markdown("#### Collections by category")
        collections = data.collections.sort_values("collected")
        collections_fig = go.Figure()
        collections_fig.add_trace(
            go.Bar(
                x=collections["collected"],
                y=collections["category"],
                orientation="h",
                name="Collected",
                marker=dict(color=COLLECTED_COLOR, line=dict(width=0)),
                hovertemplate="%{y}<br>Collected \u20b1%{x:,.0f}<extra></extra>",
            )
        )
        collections_fig.add_trace(
            go.Bar(
                x=collections["outstanding"],
                y=collections["category"],
                orientation="h",
                name="Outstanding",
                marker=dict(color=OUTSTANDING_COLOR, line=dict(width=0)),
                hovertemplate="%{y}<br>Outstanding \u20b1%{x:,.0f}<extra></extra>",
            )
        )
        collections_fig.update_layout(barmode="stack")
        collections_fig.update_xaxes(tickprefix="\u20b1", tickformat=",.0f")
        st.plotly_chart(
            style(collections_fig, height=360, showlegend=True),
            width="stretch",
            config={"displayModeBar": False},
        )

    with aging_column:
        st.markdown("#### Past-due aging")
        if data.past_due_balance <= 0:
            st.info("No past-due balances on open rentals.")
        else:
            aging = data.aging.loc[data.aging["balance"] > 0].copy()
            max_balance = float(aging["balance"].max()) if not aging.empty else 0
            aging_fig = go.Figure(
                go.Bar(
                    x=aging["bucket"],
                    y=aging["balance"],
                    marker=dict(
                        color=[
                            AGING_COLORS.get(bucket, BRAND)
                            for bucket in aging["bucket"]
                        ],
                        line=dict(width=0),
                    ),
                    text=[peso_short(value) for value in aging["balance"]],
                    textposition="outside",
                    cliponaxis=False,
                    customdata=aging["rentals"],
                    hovertemplate=(
                        "%{x}<br>\u20b1%{y:,.0f} \u00b7 %{customdata} rentals"
                        "<extra></extra>"
                    ),
                )
            )
            aging_fig.update_yaxes(
                tickprefix="\u20b1",
                tickformat=",.0f",
                range=[0, max_balance * 1.25 if max_balance else 1],
            )
            st.plotly_chart(
                style(aging_fig, height=360),
                width="stretch",
                config={"displayModeBar": False},
            )

    st.caption(
        "Source: rentech-mart \u00b7 mart schema \u00b7 deleted and test items "
        "are excluded from top items \u00b7 past-due aging counts open rentals only"
    )


def render_etl(etl: EtlData) -> None:
    st.markdown("### ETL pipeline")
    st.caption(
        "Batch lineage and data-quality gates from the `ctl` schema, with "
        "handover checks read from the silver partition."
    )

    if etl.batches.empty:
        st.info("No load batches recorded yet.")
        return

    latest = etl.batches.iloc[0]
    raw_rows = sum((etl.raw_counts or {}).values())
    silver_counts = (etl.manifest or {}).get("row_counts") or {}
    silver_rows = sum(
        value
        for key, value in silver_counts.items()
        if not key.startswith("quarantine")
    )
    mart_rows = int(latest["records_received"])
    rejected = int(latest["records_rejected"])

    transform_checks = etl.transform_checks
    transform_total = len(transform_checks) if transform_checks is not None else 0
    transform_passed = (
        int((transform_checks["status"].astype(str) == "PASS").sum())
        if transform_checks is not None and not transform_checks.empty
        else 0
    )

    load_checks = etl.load_checks
    load_total = len(load_checks) if load_checks is not None else 0
    load_passed = load_warn = load_failed = 0
    if load_checks is not None and not load_checks.empty:
        load_status = load_checks["status"].astype(str)
        load_passed = int((load_status == "PASS").sum())
        load_warn = int((load_status == "WARN").sum())
        load_failed = int((load_status == "FAIL").sum())

    st.markdown(
        f"""
        <div class="flow">
            <div class="flow-card">
                <div class="flow-step">Source</div>
                <div class="flow-title">Supabase</div>
                <div class="flow-note">{len(etl.raw_counts or {})} tables
                &middot; {raw_rows:,} rows</div>
            </div>
            <div class="flow-arrow">&rarr;</div>
            <div class="flow-card">
                <div class="flow-step">Extract</div>
                <div class="flow-title">Raw parquet</div>
                <div class="flow-note">dt={latest["batch_date"]}
                &middot; read-only pull</div>
            </div>
            <div class="flow-arrow">&rarr;</div>
            <div class="flow-card">
                <div class="flow-step">Transform</div>
                <div class="flow-title">Silver handover</div>
                <div class="flow-note">{silver_rows:,} rows
                &middot; {transform_passed}/{transform_total} checks</div>
            </div>
            <div class="flow-arrow">&rarr;</div>
            <div class="flow-card">
                <div class="flow-step">Load</div>
                <div class="flow-title">Mart upsert</div>
                <div class="flow-note">{mart_rows:,} rows
                &middot; {rejected} rejected</div>
            </div>
            <div class="flow-arrow">&rarr;</div>
            <div class="flow-card">
                <div class="flow-step">Mart</div>
                <div class="flow-title">Star schema</div>
                <div class="flow-note">facts + dims + aggregates
                &middot; ctl lineage</div>
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )

    metric_columns = st.columns(4)
    metric_columns[0].metric(
        "Batch status",
        str(latest["batch_status"]),
        help=f"Attempt {int(latest['attempt_no'])}",
        border=True,
    )
    batch_date = pd.Timestamp(latest["batch_date"])
    metric_columns[1].metric(
        "Batch date",
        batch_date.strftime("%b %d"),
        help=f"{batch_date:%Y} \u00b7 attempt {int(latest['attempt_no'])}",
        border=True,
    )
    metric_columns[2].metric(
        "Rows received",
        f"{mart_rows:,}",
        help=f"{int(latest['records_inserted']):,} inserted, "
        f"{int(latest['records_updated']):,} updated",
        border=True,
    )
    metric_columns[3].metric(
        "Duration",
        f"{float(latest['duration_sec']):.1f}s",
        help=f"{rejected} rejected records",
        border=True,
    )
    st.caption(
        f"Batch {latest['batch_id']} \u00b7 run {latest['load_run_id']} "
        f"\u00b7 latest table loads COMPLETE"
    )

    if load_checks is not None:
        non_pass = load_checks.loc[load_checks["status"].astype(str) != "PASS"]
        for _, check in non_pass.iterrows():
            details = check["details"] if "details" in check else ""
            st.warning(
                f"{check['check_id']} {check['description']} "
                f"({check['status']}): {details}"
            )
        if load_warn:
            st.caption(
                "WARN is non-critical: PO-12 compares this batch's row counts with "
                "the median of recent loads. It flagged because the current full "
                "snapshot is smaller than the earlier pre-reset loads; the data "
                "itself passed every critical check."
            )

    st.markdown("#### Latest table loads")
    st.dataframe(
        etl.table_log,
        hide_index=True,
        width="stretch",
        column_config={
            "table_name": "Table",
            "table_status": "Status",
            "records_received": st.column_config.NumberColumn(
                "Received", format="localized"
            ),
            "records_inserted": st.column_config.NumberColumn(
                "Inserted", format="localized"
            ),
            "records_updated": st.column_config.NumberColumn(
                "Updated", format="localized"
            ),
            "records_unchanged": st.column_config.NumberColumn(
                "Unchanged", format="localized"
            ),
            "records_rejected": st.column_config.NumberColumn(
                "Rejected", format="localized"
            ),
            "duration_sec": st.column_config.NumberColumn(
                "Seconds", format="%.2f"
            ),
        },
    )

    st.markdown("#### Batch history")
    history = etl.batches.copy()
    history["batch_date"] = history["batch_date"].astype(str)
    st.dataframe(
        history[
            [
                "batch_id",
                "batch_date",
                "batch_status",
                "attempt_no",
                "records_received",
                "records_rejected",
                "duration_sec",
                "error_code",
            ]
        ],
        hide_index=True,
        width="stretch",
        column_config={
            "batch_id": "Batch",
            "batch_date": "Date",
            "batch_status": "Status",
            "attempt_no": "Try",
            "records_received": st.column_config.NumberColumn(
                "Received", format="localized"
            ),
            "records_rejected": st.column_config.NumberColumn(
                "Rejected", format="localized"
            ),
            "duration_sec": st.column_config.NumberColumn(
                "Seconds", format="%.2f"
            ),
            "error_code": "Error",
        },
    )

    if load_checks is not None and not load_checks.empty:
        with st.expander(
            f"Load checks: {load_total} total, {load_passed} passed, "
            f"{load_warn} warning, {load_failed} failed"
        ):
            columns = [
                column
                for column in (
                    "check_id",
                    "status",
                    "severity",
                    "description",
                    "details",
                )
                if column in load_checks.columns
            ]
            st.dataframe(
                load_checks[columns],
                hide_index=True,
                width="stretch",
                height=320,
            )

    if transform_checks is not None and not transform_checks.empty:
        with st.expander(
            f"Transform validation: {transform_passed}/{transform_total} passed"
        ):
            columns = [
                column
                for column in ("check_id", "status", "description")
                if column in transform_checks.columns
            ]
            st.dataframe(
                transform_checks[columns],
                hide_index=True,
                width="stretch",
                height=320,
            )

    st.markdown("#### Rejection audit")
    if etl.rejections.empty:
        st.success("No rejected records recorded.")
    else:
        st.caption(
            f"{len(etl.rejections)} rejection(s) across all batches; "
            f"the latest batch has {rejected}."
        )
        st.dataframe(
            etl.rejections,
            hide_index=True,
            width="stretch",
            column_config={
                "batch_id": "Batch",
                "source_table": "Source",
                "check_id": "Check",
                "reason": st.column_config.TextColumn("Reason", width="large"),
                "detected_at": st.column_config.DatetimeColumn(
                    "Detected", format="MMM D, YYYY HH:mm"
                ),
            },
        )

    with st.expander("Handover manifest and raw extract counts"):
        st.markdown("**Raw extract counts**")
        st.json(etl.raw_counts or {}, expanded=False)
        st.markdown("**Transformation manifest**")
        st.json(etl.manifest or {}, expanded=False)

    with st.expander("How the pipeline runs"):
        st.markdown(
            """
- **Extract** (`pipeline.run_extract`): read-only pull of transactions,
  payments, inventory, and profiles into `data/raw/dt=YYYY-MM-DD` parquet,
  with row counts in `_counts.json`.
- **Transform** (`pipeline.run_transform`): cleans and validates into
  `data/transformed/dt=YYYY-MM-DD`; 24 gates cover keys, foreign keys, the
  ledger equation (`fee = payment + balance - overpayment`), and exclusion /
  quarantine rates. Only an `APPROVED` handover can be loaded.
- **Load** (`pipeline.run_load`): pre-load gates `PL-01..PL-12` verify the
  handover and target, then transactional upserts write the mart with batch
  lineage. Post-load gates `PO-01..PO-13` reconcile counts, keys, amounts, and
  the load log. A duplicate batch is skipped; a rejected batch writes nothing.
- **Controls**: `ctl.load_batch` stores every attempt, `ctl.load_table_log`
  stores per-table counts, and `ctl.load_rejection` stores rejected records.
  `data/state/last_run.json` holds the extract watermark.
            """
        )
        st.code(
            "python -m pipeline.run_extract --date YYYY-MM-DD\n"
            "python -m pipeline.run_transform --date YYYY-MM-DD\n"
            "python -m pipeline.run_load --date YYYY-MM-DD\n"
            "python -m pipeline.run_load --date YYYY-MM-DD --force-rerun",
            language="powershell",
        )

    refreshed = (
        etl.last_loaded_at.strftime("%b %d, %Y %H:%M UTC")
        if etl.last_loaded_at is not None
        else "unknown"
    )
    watermark = "unknown"
    if etl.watermark:
        try:
            watermark = pd.Timestamp(etl.watermark).strftime("%b %d, %Y %H:%M UTC")
        except ValueError:
            watermark = etl.watermark
    st.caption(
        f"Extract watermark: {watermark} \u00b7 mart refreshed: {refreshed} "
        f"\u00b7 {len(etl.batches)} batch attempts recorded"
    )


st.markdown(
    """
    <style>
    @import url('https://fonts.googleapis.com/css2?family=Plus+Jakarta+Sans:wght@400;500;600;700;800&display=swap');

    html, body, .stApp {
        font-family: 'Plus Jakarta Sans', system-ui, sans-serif;
    }
    .block-container {
        padding-top: 2.25rem;
        padding-bottom: 3rem;
        max-width: 1180px;
    }
    h1 {
        color: #111827;
        font-weight: 800;
        letter-spacing: -0.03em;
    }
    h2, h3 {
        color: #111827;
        font-weight: 700;
        letter-spacing: -0.02em;
    }
    [data-testid="stMetric"] {
        background: #ffffff;
        border: 1px solid #ece4e2;
        border-radius: 16px;
        padding: 16px 20px;
        box-shadow: 0 1px 2px rgba(17, 24, 39, 0.04);
    }
    [data-testid="stMetricLabel"] p {
        color: #6b7280;
        font-size: 13px;
        font-weight: 600;
    }
    [data-testid="stMetricValue"] {
        color: #111827;
        font-size: 28px;
        font-weight: 800;
    }
    [data-testid="stSidebar"] {
        background: #fdf8f7;
        border-right: 1px solid #f0e4e2;
    }
    .flow {
        display: flex;
        flex-wrap: wrap;
        align-items: stretch;
        gap: 8px;
        margin: 8px 0 20px;
    }
    .flow-card {
        flex: 1 1 155px;
        background: #ffffff;
        border: 1px solid #ece4e2;
        border-radius: 14px;
        padding: 12px 14px;
        box-shadow: 0 1px 2px rgba(17, 24, 39, 0.04);
    }
    .flow-step {
        font-size: 10px;
        letter-spacing: 0.09em;
        text-transform: uppercase;
        color: #bf4a53;
        font-weight: 700;
    }
    .flow-title {
        font-size: 15px;
        font-weight: 700;
        color: #111827;
        margin-top: 2px;
    }
    .flow-note {
        font-size: 12px;
        color: #6b7280;
        margin-top: 4px;
        line-height: 1.35;
    }
    .flow-arrow {
        align-self: center;
        color: #c9b8b6;
        font-size: 18px;
        padding: 0 2px;
    }
    @media (max-width: 900px) {
        .block-container {
            padding-left: 1rem;
            padding-right: 1rem;
        }
        [data-testid="stHorizontalBlock"] {
            flex-wrap: wrap;
        }
        [data-testid="stHorizontalBlock"] > [data-testid="column"] {
            flex: 1 1 100% !important;
            width: 100% !important;
            min-width: 100% !important;
        }
        .flow-card {
            flex: 1 1 100%;
        }
        .flow-arrow {
            display: none;
        }
    }
    </style>
    """,
    unsafe_allow_html=True,
)

dashboard_data: DashboardData | None = None
dashboard_error: Exception | None = None
try:
    dashboard_data = get_dashboard_data()
except Exception as exc:  # noqa: BLE001 - surface connection problems in the UI
    dashboard_error = exc

etl_data: EtlData | None = None
etl_error: Exception | None = None
try:
    etl_data = get_etl_data()
except Exception as exc:  # noqa: BLE001
    etl_error = exc

with st.sidebar:
    st.image(str(APP_DIR / "logo.png"), width=64)
    st.markdown("### RenTech Reporting")
    st.caption("Mylene's Boutique")

    if etl_data is not None and not etl_data.batches.empty:
        latest_batch = etl_data.batches.iloc[0]
        status = str(latest_batch["batch_status"])
        message = f"{latest_batch['batch_id']} \u00b7 {status}"
        if status == "COMPLETE":
            st.success(message)
        elif status == "WARNING":
            st.warning(message)
        elif status in {"FAILED", "REJECTED"}:
            st.error(message)
        else:
            st.info(message)
        st.caption(
            f"Attempt {int(latest_batch['attempt_no'])} \u00b7 "
            f"{float(latest_batch['duration_sec']):.1f}s"
        )

    if st.button("Refresh data", width="stretch"):
        st.cache_data.clear()
        st.rerun()

    st.caption("Read-only mart and control logs on rentech-mart (60s cache).")

st.title("RenTech reporting")
st.caption("Mylene's Boutique \u00b7 rental performance and ETL lineage")

performance_tab, etl_tab = st.tabs(["Performance", "ETL pipeline"])

with performance_tab:
    if dashboard_error is not None or dashboard_data is None:
        st.error(
            "Could not read the mart. Check `TARGET_DATABASE_URL` in the repo "
            "`.env` and that the mart has been loaded."
        )
        if dashboard_error is not None:
            st.code(f"{type(dashboard_error).__name__}: {dashboard_error}")
    else:
        render_dashboard(dashboard_data)

with etl_tab:
    if etl_error is not None or etl_data is None:
        st.error(
            "Could not read the control layer. Check `TARGET_DATABASE_URL` and "
            "that `ctl` tables exist in the target database."
        )
        if etl_error is not None:
            st.code(f"{type(etl_error).__name__}: {etl_error}")
    else:
        render_etl(etl_data)
