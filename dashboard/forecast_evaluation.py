import streamlit as st
import pandas as pd
import plotly.express as px
from pymongo.errors import PyMongoError


EVALUATION_RUN = "apr16_30_2024_r1"

MODELS = {
    "v4": "Random Forest",
    "v2": "Historical Average",
    "v3": "Linear Regression"
}


# Load stored holdout predictions
@st.cache_data(ttl=60)
def load_forecasts(_db, area, model_version):

    records = list(
        _db.forecast_holdout_predictions.find(
            {
                "evaluation_run": EVALUATION_RUN,
                "model_version": model_version,
                "pickup_community_area": area,
                "dataset_split": "holdout"
            },
            {"_id": 0}
        ).sort("window_start", 1)
    )

    df = pd.DataFrame(records)

    if not df.empty:

        for column in ["window_start", "window_end"]:

            df[column] = pd.to_datetime(
                df[column], utc=True
            ).dt.tz_convert("America/Chicago")

    return df


# Load overall evaluation results
@st.cache_data(ttl=60)
def load_model_comparison(_db):

    records = list(
        _db.forecast_holdout_evaluation.find(
            {
                "evaluation_run": EVALUATION_RUN,
                "scope": "overall",
                "model_version": {
                    "$in": list(MODELS.keys())
                }
            },
            {"_id": 0}
        )
    )

    df = pd.DataFrame(records)

    if not df.empty:

        df["model_name"] = df["model_version"].map(MODELS)

        df = df.sort_values("MAE")

    return df



@st.cache_data(ttl=60)
def prediction_count(_db):
    return _db.forecast_holdout_predictions.count_documents({
        "evaluation_run": EVALUATION_RUN, "dataset_split": "holdout",
        "model_version": {"$in": list(MODELS)}
    })


def render_forecast_evaluation(db, area_names):
    st.title("Forecast Evaluation")
    total = prediction_count(db)
    st.caption(f"April 16–30, 2024 · {total:,} stored holdout predictions · Three selected models")
    if total != 331947:
        st.warning("Expected 331,947 predictions (110,649 per model). Check the holdout import.")
    scores = load_model_comparison(db)
    if len(scores) != len(MODELS) or set(scores["model_version"]) != set(MODELS):
        st.warning("Overall metrics are incomplete for the three selected models.")
    else:
        table = scores.rename(columns={"model_name": "Model", "bias": "Mean Bias"})
        st.dataframe(table[["Model", "MAE", "RMSE", "Mean Bias"]].round(4),
                     hide_index=True, width="stretch")
        best = table.loc[table["MAE"].idxmin(), "Model"]
        st.markdown(f"**Best holdout MAE · {best}**")
        st.caption("Lower MAE and RMSE indicate smaller errors. RMSE gives large errors more weight. Negative mean bias indicates underprediction, positive bias indicates overprediction.")
        chart = px.bar(table, x="Model", y=["MAE", "RMSE"], barmode="group",
                       labels={"value":"Error (trips)", "variable":""},
                       color_discrete_sequence=["#2563EB", "#0D9488"], text_auto=".2f")
        chart.update_layout(height=320, legend=dict(orientation="h",y=1.03,yanchor="bottom"), xaxis_title=None, margin=dict(t=45,b=10))
        st.plotly_chart(chart)
    st.subheader("Actual vs Predicted")
    left, right = st.columns(2)
    model = left.selectbox("Model", list(MODELS), format_func=MODELS.get)
    areas = sorted(area_names)
    area = right.selectbox("Community area", areas, index=areas.index(8) if 8 in areas else 0,
                           format_func=lambda n: f"{n} · {area_names[n]}")
    df = load_forecasts(db, area, model)
    if df.empty:
        st.info("No stored predictions for this area and model.")
        return
    errors = df.predicted_demand - df.actual_demand
    cards = st.columns(4)
    cards[0].metric("Evaluated Windows", f"{len(df):,}")
    cards[1].metric("MAE", f"{errors.abs().mean():.2f}")
    cards[2].metric("RMSE", f"{errors.pow(2).mean() ** 0.5:.2f}")
    cards[3].metric("Mean Bias", f"{errors.mean():+.2f}")
    chart_data = df.rename(columns={"actual_demand":"Actual", "predicted_demand":"Predicted"}).copy()
    chart_data["window_start"] = chart_data.window_start.dt.tz_localize(None)
    chart = px.line(chart_data, x="window_start", y=["Actual", "Predicted"],
                    labels={"window_start":"Window start (Chicago)", "value":"Trips", "variable":""},
                    color_discrete_sequence=["#2563EB", "#0D9488"])
    chart.update_layout(height=380,hovermode="x unified", legend=dict(orientation="h",y=1.03,yanchor="bottom"),
                        margin=dict(t=45,b=15,l=8,r=25))
    chart.update_xaxes(automargin=True, nticks=7, tickformat="%b %d<br>%H:%M")
    st.plotly_chart(chart)
    with st.expander("Prediction Errors"):
        chart_data["Absolute error"] = errors.abs()
        error_chart = px.line(chart_data, x="window_start", y="Absolute error",
                              title="Absolute Error by Window",
                              labels={"window_start":"Window start (Chicago)", "Absolute error":"Absolute error (trips)"},
                              color_discrete_sequence=["#0D9488"])
        error_chart.update_layout(height=320, margin=dict(t=50,b=10,l=8,r=25))
        error_chart.update_xaxes(automargin=True, nticks=7, tickformat="%b %d<br>%H:%M")
        st.plotly_chart(error_chart)
