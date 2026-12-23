from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import streamlit as st

from forecast_evaluation import MODELS
from demand_inference import predict

CHICAGO = ZoneInfo("America/Chicago")


def windows(day, now):
    # Walk elapsed time in UTC so repeated local hours are distinct and gaps are skipped.
    midnight = datetime.combine(day, datetime.min.time(), tzinfo=CHICAGO)
    instant = midnight.astimezone(timezone.utc)
    starts = []
    while instant.astimezone(CHICAGO).date() == day:
        if instant > now:
            starts.append(instant)
        instant += timedelta(minutes=15)
    return starts


def render_forecasting(area_names):
    st.title("Demand Forecasting")
    st.caption("Estimate trips starting in one community area over the next hour from the selected time.")
    model = st.radio("Model", list(MODELS), format_func=MODELS.get, horizontal=True)
    areas = sorted(area_names)
    preferred = st.session_state.get("analytics_area", 8)
    now = datetime.now(timezone.utc)
    today = now.astimezone(CHICAGO).date()
    a, b, c = st.columns([2, 1, 1])
    area = a.selectbox("Community area", areas, index=areas.index(preferred) if preferred in areas else 0,
                       format_func=lambda n: f"{n} · {area_names[n]}", key="forecast_area")
    day = b.date_input("Forecast date", value=today + timedelta(days=1), min_value=today,
                       max_value=datetime.max.date() - timedelta(days=1))
    choices = windows(day, now)
    if not choices:
        st.info("Select a later date to see available start times.")
        return
    default = next((i for i, t in enumerate(choices)
                    if t.astimezone(CHICAGO).strftime("%H:%M") == "14:30"), 0)
    instant = c.selectbox("Start · Chicago", choices, index=default,
                          format_func=lambda t: t.astimezone(CHICAGO).strftime("%H:%M %Z"))
    st.caption("Based on January–March 2024 history. Later changes in demand, weather and events are excluded.")
    if model == "v3":
        st.warning("Linear Regression extrapolates a daily trend from 2024. Estimates far from training can be unreliable.")
    else:
        st.caption("The same weekday and time share a weekly pattern across dates.")
    if not st.button("Show Prediction", type="primary"):
        return
    start = instant.astimezone(CHICAGO)
    end = (instant + timedelta(hours=1)).astimezone(CHICAGO)
    try:
        trips = predict(model, area, start.date(), start.hour * 4 + start.minute // 15)
    except (OSError, ValueError, KeyError, IndexError, TypeError) as error:
        st.error(f"Prediction unavailable. Check the saved model and historical features. {error}")
        return
    with st.container(border=True):
        st.subheader(f"{area_names[area]} · {MODELS[model]}")
        st.metric("Estimated trips in one hour", f"{trips:,.2f}")
        st.caption(f"{start:%b %d, %Y · %H:%M %Z} – {end:%b %d, %Y · %H:%M %Z}")
        st.caption("Future estimate only. Actual demand may differ. Stored holdout results are shown in Forecast Evaluation.")
