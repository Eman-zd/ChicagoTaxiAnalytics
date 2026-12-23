from datetime import datetime
from zoneinfo import ZoneInfo
from live_reset import generation, reset
from taxi_settings import DATABASE, URI, RUN, SAVED, TARGET, COLLECTIONS, PROGRESS as LIVE_ROOT
import streamlit as st
from pymongo import MongoClient
from pymongo.errors import PyMongoError
import pandas as pd
import plotly.express as px
import json
from pathlib import Path

from forecasting import render_forecasting
from forecast_evaluation import MODELS, load_model_comparison, render_forecast_evaluation
from hll_analysis import render_hll_analysis

# Configure dashboard
st.set_page_config(
    page_title="Chicago Taxi Analytics",
    page_icon="🚕",
    layout="wide",
    initial_sidebar_state="expanded"
)

# Connect to MongoDB
@st.cache_resource
def get_client():

    return MongoClient(
        URI,
        serverSelectionTimeoutMS=5000
    )

client = get_client()
db = client[DATABASE]

# Add completed benchmark runs to the local catalog. The first entry is the default.
catalog = json.loads(Path(__file__).with_name("streaming_runs.json").read_text(encoding="utf-8"))
DEMAND_SOURCES = {
    run["id"]: {
        "label": f"{run['name']} — {run['trips']:,} Trips",
        "collection": "benchmark_demand_metrics",
        "query": {"benchmark_run": run["id"]},
        "trips": run["trips"]
    } for run in catalog
}
if not catalog or len(DEMAND_SOURCES) != len(catalog) or "live" in DEMAND_SOURCES:
    st.error("Check the completed run IDs in streaming_runs.json.")
    st.stop()
DEMAND_SOURCES["live"] = {
    "label": "Live Demo", "collection": COLLECTIONS[0], "query": {}
}

# Load geographic boundaries
@st.cache_data
def load_geojson():

    file_path = (
        Path(__file__).parent
        / "chicago_community_areas.geojson"
    )

    with open(file_path, encoding="utf-8") as file:

        return json.load(file)

geojson = load_geojson()

# Create community area lookup
area_names = {

    int(feature["properties"]["area_num_1"]):
        feature["properties"]["community"].title()

    for feature in geojson["features"]
}

# Format community area labels
def area_label(area):

    return f"{area} - {area_names.get(area, 'Unknown')}"

# Read finalized demand metrics
def read_demand_data(source):

    records = list(
        db[source["collection"]].find(
            source["query"],
            {
                "_id": 0,
                "benchmark_run": 0
            }
        )
    )

    df = pd.DataFrame(records)

    if not df.empty:

        for column in ["window_start", "window_end"]:

            df[column] = pd.to_datetime(
                df[column],
                utc=True
            ).dt.tz_convert("America/Chicago")

        df = df.sort_values("window_start")

    return df

# Cache completed datasets only
@st.cache_data(ttl=30)
def load_demand_data(source_key):

    return read_demand_data(
        DEMAND_SOURCES[source_key]
    )

# Read live data without caching
def read_selected_demand_data():

    if source_key == "live":

        return read_demand_data(
            DEMAND_SOURCES["live"]
        )

    return load_demand_data(source_key)


st.markdown("""
<style>
.block-container {max-width:1220px;padding-top:3rem}
h1,h2,h3 {letter-spacing:-.025em}
[data-testid="stMetric"] {border-top:3px solid #0D9488;padding:0.7rem 0}
[data-testid="stMetricValue"] {font-size:clamp(1.2rem,2vw,1.85rem)}
</style>
""", unsafe_allow_html=True)

def render_live_cleanup():
    with st.expander("Demo Management", expanded=bool(st.session_state.get("live_reset_ok"))):
        if RUN == SAVED:
            st.caption("Saved demo · read-only. Use a fresh session for a new replay.")
            return
        st.caption("Stop Streaming and Producer before resetting the demo. Only this demo's records and checkpoint will be removed.")
        if st.session_state.pop("live_reset_ok", False):
            st.success("Reset verified. No live records or checkpoint remain. Ready for the next demo.")
        try:
            token = generation()
            confirm = st.checkbox("Both jobs have stopped. Delete this demo session.",
                                  key=f"confirm_clean_{token}")
            if st.button("Clean Live Demo", key=f"clean_{token}", disabled=not confirm or token is None):
                reset(db, confirm, token)
                st.session_state.live_reset_ok = True
                st.rerun()
        except (PyMongoError, OSError, ValueError) as exc:
            st.error(f"Reset not verified. Keep demo jobs stopped. {exc}")


# ==========================================
# Live Demo Status and Alerts
# ==========================================

# Fixed input target from the approved live arguments. Spark's start.json
# stores offsets only. numInputRows is per batch, not a cumulative field.
LIVE_TARGET = TARGET


def live_progress(folder, windows, rejected):
    demand, reject = "DemandBenchmark", "RejectBenchmark"
    batches = {demand: {}, reject: {}}
    complete_log = True
    try:
        if not folder.exists():
            return (0, "Ready for Demo") if not (windows or rejected) else (None, "Progress unavailable")
        marker = folder / "_LIVE_STOPPED"
        stopped = marker.is_file() and marker.read_text(encoding="utf-8").strip() == live_run
        with (folder / "progress.jsonl").open("rb") as stream:
            for line in stream:
                if not line.strip():
                    continue
                try:
                    if not line.endswith(b"\n"):
                        raise ValueError("Incomplete append")
                    row = json.loads(line)
                    group = batches[row["name"]]
                    batch, count = row["batchId"], row["numInputRows"]
                    if any(type(x) is not int or x < 0 for x in (batch, count)):
                        raise ValueError("Invalid batch")
                    entry = (count, row.get("sink", {}).get("numOutputRows"), row.get("runId"))
                    if group.setdefault(batch, entry) != entry:
                        complete_log = False
                except (ValueError, KeyError, TypeError, AttributeError):
                    complete_log = False
    except FileNotFoundError:
        return None, "Waiting for progress" if not (windows or rejected) and not marker.exists() else "Progress unavailable"
    except (OSError, UnicodeError):
        return None, "Progress unavailable"

    if not batches[demand]:
        return None, "Progress unavailable" if stopped else "Waiting for progress"
    processed = sum(item[0] for item in batches[demand].values())
    if not stopped:
        if not complete_log:
            return processed, "Partial progress · awaiting complete records"
        return processed, "Awaiting completion confirmation" if processed >= LIVE_TARGET else "Processing · last reported batch"

    # _LIVE_STOPPED is also written on failure. Require both independent
    # input totals, contiguous batches, final commits and matching sink counts.
    for name, expected_output in ((demand, windows), (reject, rejected)):
        group = batches[name]
        if (not complete_log or not group or max(group) != len(group) - 1
                or group[0][0] != 0 or len({v[2] for v in group.values()}) != 1
                or not group[0][2] or sum(v[0] for v in group.values()) != LIVE_TARGET
                or any(type(v[1]) is not int or v[1] < 0 for v in group.values())
                or sum(v[1] for v in group.values()) != expected_output
                or not (folder / name / "commits" / str(max(group))).is_file()):
            return processed, "Demo stopped · completion unverified"
    return processed, "Demo Completed"


def render_live_status(live_df, overview_card=None):
    st.subheader("Live Demo Status")
    rejected = db[COLLECTIONS[1]].count_documents({"benchmark_run": live_run})
    processed, status = live_progress(LIVE_ROOT / live_run, len(live_df), rejected)
    value = f"{processed:,}" if processed is not None else "—"
    if overview_card is not None:
        overview_card.metric("Processed Trips", value)
    cards = st.columns(4)
    cards[0].metric("Processed Trips", value)
    cards[1].metric("Target Trips", f"{LIVE_TARGET:,}")
    cards[2].metric("Finalized Windows", f"{len(live_df):,}")
    cards[3].metric("Rejected Messages", f"{rejected:,}")
    if processed is None:
        st.caption("Processing Progress · unavailable")
    else:
        ratio = processed / LIVE_TARGET
        percent = f"{ratio * 100:.2f}".rstrip("0").rstrip(".")
        st.progress(min(1.0, ratio), text=f"Processing Progress · {percent}%")
    updated = datetime.now(ZoneInfo("America/Chicago"))
    st.markdown(f"**Demo Status · {status}**")
    st.caption(f"Last updated {updated:%H:%M:%S %Z} · Processed trips count Demand input messages before validation and deduplication. Finalized windows can overlap.")

    if live_df.empty:

        st.info("No finalized windows for this session. New results appear after the watermark closes a window.")
        return

    # Latest finalized window
    latest_end = live_df["window_end"].max()

    latest_df = live_df.loc[
        live_df["window_end"] == latest_end
    ].copy()

    st.caption(
        f"Latest finalized window end: "
        f"{latest_end.strftime('%Y-%m-%d %H:%M %Z')}"
    )

    st.caption(
        "Historical event time is preserved during replay. "
        "These trips are not current Chicago traffic."
    )

    # High demand alerts
    st.subheader("High Demand Alerts")

    alerts = latest_df.loc[
        latest_df["trip_count"] >= alert_threshold
    ].sort_values(
        "trip_count",
        ascending=False
    )

    if alerts.empty:

        st.success(
            f"No area reached {alert_threshold:,} trips "
            "in the latest finalized one-hour window."
        )

    else:

        st.warning(
            f"{len(alerts)} area(s) reached at least "
            f"{alert_threshold:,} trips in the latest "
            "finalized one-hour window."
        )

        alerts = alerts.assign(
            community_area=alerts[
                "pickup_community_area"
            ].map(area_label)
        )

        st.dataframe(
            alerts[[
                "community_area",
                "window_start",
                "window_end",
                "trip_count",
                "estimated_distinct_taxis"
            ]],
            hide_index=True
        )

# ==========================================

def render_overview():
    st.title("Chicago Taxi Analytics")
    st.write("Explore hourly taxi demand across Chicago and compare forecasts with observed trips.")
    comparison = load_model_comparison(db)
    best = "Unavailable"
    if len(comparison) == len(MODELS) and set(comparison["model_version"]) == set(MODELS):
        best = comparison.loc[comparison["MAE"].idxmin(), "model_name"]
    a, b, c, d = st.columns(4)
    a.metric("Historical trips · cleaned", "1,696,780")
    if source_key == "live":
        live_df = read_selected_demand_data()
    else:
        b.metric("Streaming input · trips", f"{DEMAND_SOURCES[source_key]['trips']:,}")
    c.metric("Community areas", len(area_names))
    d.metric("Best model · holdout MAE", best)
    st.caption("Historical data covers preparation and evaluation from January to April 2024. Holdout: April 16–30.")
    if source_key == "live":
        render_live_status(live_df, b)


def filter_by_date(demand_df, widget_key):

    if source_key == "live":

        st.caption(
            "Showing all finalized windows for this live run."
        )

        return demand_df.copy()

    min_date = demand_df["window_start"].min().date()

    max_date = demand_df["window_start"].max().date()

    st.caption(
        f"Available window starts (Chicago): {demand_df['window_start'].min():%b %d, %Y %H:%M} – "
        f"{demand_df['window_start'].max():%b %d, %Y %H:%M}. Both selected dates are included."
    )

    selected_dates = st.date_input(
        "Date Range",
        value=(min_date, max_date),
        min_value=min_date,
        max_value=max_date,
        key=f"{widget_key}_{source_key}"
    )

    if len(selected_dates) != 2:

        st.info(
            "Please select a complete date range."
        )

        return None

    start_date, end_date = selected_dates

    period_df = demand_df[
        (demand_df["window_start"].dt.date >= start_date)
        &
        (demand_df["window_start"].dt.date <= end_date)
    ].copy()

    return period_df

# ==========================================

def render_map(period_df, area):
    map_df = period_df.groupby(
        "pickup_community_area",
        as_index=False
    ).agg(

        average_demand=(
            "trip_count", "mean"
        ),

        peak_demand=(
            "trip_count", "max"
        ),

        average_taxis=(
            "estimated_distinct_taxis", "mean"
        ),

        recorded_windows=(
            "trip_count", "size"
        )
    )

    if map_df.empty:

        st.warning(
            "No map data for the selected period."
        )

        return

    map_df["area_id"] = (
        map_df["pickup_community_area"]
        .astype(str)
    )

    map_df["community_name"] = (
        map_df["pickup_community_area"]
        .map(area_names)
    )

    st.subheader("Chicago Taxi Demand Map")
    metric_options = {

        "Average Demand":
            "average_demand",

        "Peak Demand":
            "peak_demand",

        "Average Distinct Taxis":
            "average_taxis"
    }

    selected_metric = st.selectbox(
        "Map Indicator",
        list(metric_options.keys())
    )

    metric_column = metric_options[selected_metric]

    units = "Estimated taxis" if metric_column == "average_taxis" else "Trips"
    row = map_df.loc[map_df["pickup_community_area"] == area].iloc[0]
    st.caption(f"{area_label(area)} · Per recorded one-hour window")
    cards = st.columns(3)
    cards[0].metric("Average Demand", f"{row.average_demand:.2f}")
    cards[1].metric("Peak Demand", f"{int(row.peak_demand):,}")
    cards[2].metric("Mean Estimated Distinct Taxis", f"{row.average_taxis:.2f}")
    # Create demand map
    demand_map = px.choropleth(
        map_df,
        geojson=geojson,
        locations="area_id",
        featureidkey="properties.area_num_1",
        color=metric_column,
        color_continuous_scale=["#B6E6E1", "#14A69A", "#12497C", "#10274B"],
        hover_name="community_name",

        hover_data={
            "area_id": False,
            "pickup_community_area": True,
            "average_demand": ":.2f",
            "peak_demand": True,
            "average_taxis": ":.2f",
            "recorded_windows": True
        },

        custom_data=[
            "pickup_community_area"
        ],

        labels={
            "pickup_community_area":
                "Area ID",

            "average_demand":
                "Average Demand",

            "peak_demand":
                "Peak Demand",

            "average_taxis":
                "Average Distinct Taxis",

            "recorded_windows":
                "Recorded Windows"
        }
    )

    demand_map.update_geos(
        fitbounds="geojson",
        visible=False
    )

    demand_map.update_traces(
        marker_line_width=0.5
    )

    demand_map.update_layout(
        height=670,
        margin=dict(
            l=0,
            r=0,
            t=10,
            b=0
        ),
        coloraxis_colorbar=dict(
            title=f"{units}<br>per window", thickness=14, len=0.68
        )
    )

    # Interactive area selection
    map_event = st.plotly_chart(
        demand_map,
        key=f"map_{source_key}_{area}",
        on_select="rerun",
        selection_mode="points"
    )

    st.caption(
        "Map indicators use recorded windows only. "
        "Uncolored areas have no records "
        "for the selected period."
    )

    points = map_event.selection.points

    if points:

        clicked_area = int(
            points[0]["customdata"][0]
        )


        if clicked_area != area and clicked_area in map_df["pickup_community_area"].values:
            st.session_state.pending_area = clicked_area
            st.rerun()


def render_analytics():
    st.title("Demand Analytics")

    df = read_selected_demand_data()
    if source_key == "live":
        render_live_status(df)
    if df.empty:
        if source_key != "live":
            st.warning(f"No records for {source_key}. Check the MongoDB import.")
        return
    dates, location = st.columns([3, 2])
    with dates:
        period = filter_by_date(df, "analytics")
    if period is None or period.empty:
        return
    areas = sorted(int(i) for i in period.pickup_community_area.unique())
    selected = st.session_state.pop("pending_area", st.session_state.get("analytics_area", 8))
    if selected != st.session_state.get("analytics_area") or selected not in areas:
        st.session_state.analytics_area = selected if selected in areas else areas[0]
    area = location.selectbox("Community Area", areas,
                        format_func=area_label, key="analytics_area")
    rows = period.loc[period.pickup_community_area == area].copy()
    rows["window_start"] = rows.window_start.dt.tz_localize(None)
    monitor, city, peaks = st.tabs(["Demand Monitoring", "Chicago Map", "Peak Hours"])
    with monitor:
        cards = st.columns(4)
        cards[0].metric("Recorded Windows", f"{len(rows):,}")
        cards[1].metric("Average Demand", f"{rows.trip_count.mean():.2f}")
        cards[2].metric("Peak Demand", f"{rows.trip_count.max():,}")
        cards[3].metric("Peak Estimated Distinct Taxis", f"{rows.estimated_distinct_taxis.max():,}")
        st.subheader("Taxi Demand and Estimated Distinct Taxis Over Time")
        st.caption("Each point covers one hour, starting every 15 minutes. Averages exclude missing windows. Overlapping counts cannot be summed as unique trips.")
        chart = rows.rename(columns={"trip_count":"Total Trips", "estimated_distinct_taxis":"Estimated Unique Taxis (HLL++)"})
        fig = px.line(chart, x="window_start", y=["Total Trips", "Estimated Unique Taxis (HLL++)"],
                      labels={"window_start":"Window Start (Chicago Local Time)", "value":"Hourly Count", "variable":""},
                      color_discrete_sequence=["#2563EB", "#0D9488"])
        fig.update_layout(height=420, hovermode="x unified", margin=dict(l=12,r=32,t=55,b=15),
                          legend=dict(orientation="h",y=1.02,yanchor="bottom",x=0))
        fig.update_xaxes(automargin=True, nticks=7, tickformat="%b %d<br>%H:%M")
        st.plotly_chart(fig)
    with city:
        render_map(period, area)
    with peaks:
        hourly = rows.groupby(rows.window_start.dt.hour)["trip_count"].agg(["mean","size"]).reset_index()
        hourly["Hour"] = hourly.window_start.map(lambda h: f"{h:02d}:00")
        peak = hourly.loc[hourly["mean"].idxmax()]
        st.subheader("Average Taxi Demand by Hour")
        st.metric("Peak Hour · Chicago", f"{peak.Hour} · {peak['mean']:.2f} trips per window")
        st.caption("Average of recorded one-hour windows grouped by start hour. A gap means no records, not zero demand.")
        hourly = hourly.set_index("window_start").reindex(range(24))
        hourly["Hour"] = [f"{h:02d}:00" for h in range(24)]
        fig = px.bar(hourly, x="Hour", y="mean", hover_data=["size"],
                     labels={"Hour":"Hour of Day (Chicago Time)", "mean":"Average Trips per Window", "size":"Recorded windows"})
        fig.update_traces(marker_color=["#174783" if h == peak.Hour else "#0D9488" for h in hourly.Hour])
        fig.update_xaxes(type="category",tickmode="array",tickvals=list(hourly.Hour),tickangle=-45,automargin=True)
        fig.update_layout(height=365,margin=dict(l=10,r=16,t=12,b=10))
        st.plotly_chart(fig)


with st.sidebar:
    st.subheader("Chicago Taxi")
    page = st.radio("Navigation", ["Overview", "Demand Analytics", "Demand Forecasting",
                                   "Forecast Evaluation", "HLL++ Analysis"])
    st.divider()
    if st.session_state.get("live_reset_ok"):
        for key in list(st.session_state):
            if key in ("analytics_area", "pending_area") or key.startswith(("map_live_", "confirm_clean_", "clean_")):
                del st.session_state[key]
    live_refresh = False
    source_key = st.session_state.get("saved_source", catalog[0]["id"])
    if page in ("Overview", "Demand Analytics"):
        sources = list(DEMAND_SOURCES)
        source_key = st.selectbox("Streaming Data Source", sources,
                                  index=sources.index(source_key) if source_key in sources else 0,
                                  key="source_picker", format_func=lambda k: DEMAND_SOURCES[k]["label"])
        st.session_state.saved_source = source_key
        if source_key == "live":
            live_run = RUN
            DEMAND_SOURCES["live"]["query"] = {"benchmark_run": live_run}
            live_refresh = st.checkbox("Auto Refresh · 5 seconds", value=True)
            if not live_refresh:
                st.button("Refresh Live Demo", width="stretch")
            alert_threshold = st.number_input("High Demand Alert Threshold · trips", min_value=1, value=100)
            render_live_cleanup()
    if page == "Demand Forecasting":
        st.caption("Local models · America/Chicago")
    else:
        try:
            client.admin.command("ping")
            st.caption("MongoDB connected · America/Chicago")
        except PyMongoError:
            st.error(f"MongoDB unavailable at {URI}.")
            st.stop()


def render_page():
    try:
        if page == "Overview":
            render_overview()
        elif page == "Demand Analytics":
            render_analytics()
        elif page == "Demand Forecasting":
            render_forecasting(area_names)
        elif page == "Forecast Evaluation":
            render_forecast_evaluation(db, area_names)
        else:
            render_hll_analysis()
    except PyMongoError as error:
        st.error(f"MongoDB query failed: {error}")


if live_refresh and page in ("Overview", "Demand Analytics"):
    st.fragment(run_every="5s")(render_page)()
else:
    render_page()
