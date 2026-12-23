import streamlit as st
import pandas as pd
import plotly.express as px


# Results from completed accuracy experiments

ACCURACY_RESULTS = {

    "initial": {
        "label": "Initial Dataset - 8,717 trips",
        "trips": 8717,
        "groups": 3899,
        "mean_relative_error": 0.44,
        "max_relative_error": 33.33,
        "exact_matches": 3579,
        "error_up_to_5": 216,
        "error_above_5": 104,
        "scope": "Historical batch accuracy evaluation of all recorded area-window groups."
    },

    "expanded": {
        "label": "Expanded Dataset - 88,640 trips",
        "trips": 88640,
        "groups": 33048,
        "mean_relative_error": 0.4259,
        "max_relative_error": 50.0,
        "exact_matches": 30245,
        "error_up_to_5": 1957,
        "error_above_5": 846,
        "scope": "Streaming HLL++ estimates compared with exact batch counts for finalized windows.",
        "run_id": "bench_88640_rate100_r5"
    }
}


ALGORITHM_COLORS = {
    "Exact Counting": "#2563EB",
    "HyperLogLog++": "#0D9488"
}


def comparison_cards(exact, estimate, peak_exact, peak_estimate, suffix=""):
    def ratio(a, b, reduction=False):
        if pd.isna(a) or pd.isna(b) or b <= 0:
            return "Unavailable"
        return f"{(1 - a / b) * 100:.2f}%" if reduction else f"{a / b:.2f}x"

    cards = st.columns(3)
    cards[0].metric("Speedup" + suffix, ratio(exact, estimate))
    cards[1].metric("Time Reduction" + suffix, ratio(estimate, exact, True))
    cards[2].metric("Peak Task Memory Reduction" + suffix, ratio(peak_estimate, peak_exact, True))


def render_hll_analysis():
    st.title("HLL++ Analysis")
    results = ACCURACY_RESULTS["expanded"]
    st.caption("Archived Spark results · Independent of the selected streaming source")
    with st.expander("Sources and measurement details"):
        st.write(f"Real data · HLLStreamingAccuracyEvaluation.scala · benchmark_demand_metrics and replay JSON · {results['run_id']}")
        st.write("Replay: 88,640 trips from 2,268 distinct taxi IDs. Historical data: 1,696,780 trips from 2,830 IDs. These are dataset totals. Accuracy compares counts within each area-window.")
        st.write("Synthetic data · HLLPerformanceEvaluation.scala · Spark range IDs. The code specifies three warm-ups and five measured runs. Repeating fixed IDs measures timing variation, not independent error samples.")
        st.write("Peak task execution memory is the maximum across tasks and measured runs. Charts retain archived MiB labels (1 MiB = 1,024 KiB). Raw logs were unavailable to independently verify timings, repetitions or unit conversions.")
    accuracy, performance, scaling = st.tabs(["Accuracy", "Performance", "Scalability & RSD"])
    with accuracy:
        st.subheader("Real Chicago Taxi data · 88,640 trips")
        st.caption(results["scope"])
        st.caption("Mean relative error averages percentage differences from exact counts. Exact matches show the share of groups with identical counts.")
        exact_pct = (
            results["exact_matches"] / results["groups"] * 100
        )

        c1, c2, c3, c4 = st.columns(4)

        c1.metric(
            "Mean Relative Error",
            f'{results["mean_relative_error"]:.4f}%'
        )

        c2.metric(
            "Exact Matches",
            f"{exact_pct:.2f}%"
        )

        c3.metric(
            "Evaluated Groups",
            f'{results["groups"]:,}'
        )

        c4.metric(
            "Configured RSD",
            "5%"
        )

        # Error distribution

        accuracy_df = pd.DataFrame({

            "Error Category": [
                "Exact Match",
                "Error > 0% and <= 5%",
                "Error > 5%"
            ],

            "Groups": [
                results["exact_matches"],
                results["error_up_to_5"],
                results["error_above_5"]
            ]
        })

        accuracy_chart = px.pie(
            accuracy_df,
            names="Error Category",
            values="Groups",
            title="Estimation Error Distribution",
            hole=0.45,
            color="Error Category",
            color_discrete_map={
                "Exact Match": "#0D9488",
                "Error > 0% and <= 5%": "#F59E0B",
                "Error > 5%": "#DC2626"
            }
        )

        accuracy_chart.update_traces(
            textinfo="percent"
        )

        accuracy_chart.update_layout(height=340, margin=dict(t=55,b=12,l=10,r=10))
        st.plotly_chart(accuracy_chart)

        st.caption(
            f'Maximum observed relative error: '
            f'{results["max_relative_error"]:.2f}%. '
            "RSD is a statistical precision parameter, "
            "not a guaranteed maximum error."
        )

        # ==========================================
    with performance:
        st.subheader("Real Chicago Taxi data · Batch comparison")
        st.caption("Three measured runs on 88,640 trips across 33,048 finalized area-windows · RSD 5%. Speedup uses average time. The median is less sensitive to slow runs.")

        performance_df = pd.DataFrame({

            "Algorithm": [
                "Exact Counting",
                "HyperLogLog++"
            ],

            "Average Time (ms)": [
                3395.76,
                1875.96
            ],

            "Median Time (ms)": [
                2615.54,
                2033.45
            ],

            "Peak Task Memory (MiB)": [
                73.00,
                18.00
            ]
        })

        comparison_cards(*performance_df["Average Time (ms)"], *performance_df["Peak Task Memory (MiB)"])

        left, right = st.columns(2)

        # Execution time comparison

        with left:

            time_chart = px.bar(
                performance_df,
                x="Algorithm",
                y="Average Time (ms)",
                color="Algorithm",
                text_auto=".2f",
                title="Average Execution Time",
                color_discrete_map=ALGORITHM_COLORS
            )

            time_chart.update_layout(
                showlegend=False, height=335, margin=dict(t=52,b=10,l=8,r=10), xaxis_title=None
            )

            st.plotly_chart(time_chart)

        # Memory comparison

        with right:

            memory_chart = px.bar(
                performance_df,
                x="Algorithm",
                y="Peak Task Memory (MiB)",
                color="Algorithm",
                text_auto=".2f",
                title="Peak Task Execution Memory",
                color_discrete_map=ALGORITHM_COLORS
            )

            memory_chart.update_layout(
                showlegend=False, height=335, margin=dict(t=52,b=10,l=8,r=10), xaxis_title=None
            )

            st.plotly_chart(memory_chart)

        st.dataframe(
            performance_df,
            hide_index=True
        )

        st.caption(
            "Execution time includes collecting the aggregation output. "
            "The memory metric is the maximum measured peak task execution "
            "memory, not total JVM memory, sketch size or streaming state memory."
        )

        # Individual measurements

        with st.expander("View Individual Batch Measurements"):

            st.dataframe(

                pd.DataFrame({

                    "Run": [1, 2, 3],

                    "Exact Time (ms)": [
                        5167.94,
                        2403.79,
                        2615.54
                    ],

                    "HLL++ Time (ms)": [
                        2219.55,
                        2033.45,
                        1374.88
                    ]
                }),

                hide_index=True
            )


    with scaling:
        st.subheader("Synthetic scalability · Distinct IDs")
        st.caption("Global counts of 10,000, 100,000 and 1,000,000 unique generated IDs. Each row represents one distinct value.")

        performance_df = pd.DataFrame({

            "Dataset Size": [
                "10K", "100K", "1M"
            ],

            "Exact Time": [
                863.56, 687.50, 1491.67
            ],

            "HLL++ Time": [
                1186.11, 846.49, 449.66
            ],

            "Exact Memory": [
                0.25, 18.00, 32.00
            ],

            "HLL++ Memory": [
                16.25, 16.25, 16.25
            ]
        })

        indicator = st.radio(
            "Performance Indicator",
            [
                "Execution Time",
                "Peak Task Memory"
            ],
            horizontal=True
        )

        if indicator == "Execution Time":

            columns = [
                "Exact Time",
                "HLL++ Time"
            ]

            unit = "Average Execution Time (ms)"

        else:

            columns = [
                "Exact Memory",
                "HLL++ Memory"
            ]

            unit = "Peak Task Execution Memory (MiB)"

        comparison_df = performance_df.melt(
            id_vars="Dataset Size",
            value_vars=columns,
            var_name="Algorithm",
            value_name="Value"
        )

        comparison_df["Algorithm"] = (
            comparison_df["Algorithm"].map({
                columns[0]: "Exact Counting",
                columns[1]: "HyperLogLog++"
            })
        )

        comparison_chart = px.bar(
            comparison_df,
            x="Dataset Size",
            y="Value",
            color="Algorithm",
            barmode="group",
            text_auto=".2f",
            title=f"{indicator} Comparison",
            labels={"Value": unit},
            category_orders={
                "Dataset Size": ["10K", "100K", "1M"]
            },
            color_discrete_map=ALGORITHM_COLORS
        )

        comparison_chart.update_layout(
            height=355, margin=dict(t=60,b=12,l=10,r=10)
        )

        st.plotly_chart(comparison_chart)

        million = performance_df.loc[performance_df["Dataset Size"] == "1M"].iloc[0]
        comparison_cards(million["Exact Time"], million["HLL++ Time"],
                         million["Exact Memory"], million["HLL++ Memory"], " at 1M")

        st.caption(
            "Exact counting was faster for smaller synthetic datasets. "
            "HLL++ was faster at one million distinct values in this experiment."
        )

        # RSD sensitivity analysis

        st.subheader("RSD Sensitivity Analysis")

        rsd_df = pd.DataFrame({

            "RSD": [
                "10%", "5%", "2%", "1%"
            ],

            "Estimated Count": [
                1001406,
                925738,
                982187,
                996123
            ],

            "Relative Error (%)": [
                0.1406,
                7.4262,
                1.7813,
                0.3877
            ],

            "Average Time (ms)": [
                838.84,
                1285.39,
                1155.63,
                3415.28
            ],

            "Median Time (ms)": [
                412.89,
                726.96,
                1093.52,
                3283.78
            ]
        })

        rsd_metric = st.selectbox(
            "RSD Evaluation Metric",
            [
                "Relative Error (%)",
                "Average Time (ms)",
                "Median Time (ms)"
            ]
        )

        rsd_chart = px.bar(
            rsd_df,
            x="RSD",
            y=rsd_metric,
            text_auto=".2f",
            title=f"Impact of RSD on {rsd_metric}",
            color_discrete_sequence=["#0D9488"],
            category_orders={
                "RSD": ["10%", "5%", "2%", "1%"]
            }
        )

        rsd_chart.update_xaxes(
            type="category",
            categoryorder="array",
            categoryarray=[
                "10%", "5%", "2%", "1%"
            ]
        )

        rsd_chart.update_layout(height=345, margin=dict(t=55,b=10,l=8,r=10))
        st.plotly_chart(rsd_chart)

        st.dataframe(
            rsd_df,
            hide_index=True
        )

        st.caption(
            "Each RSD configuration was evaluated on 1,000,000 "
            "synthetic distinct values. Lower RSD targets higher precision and can cost more memory or time. Observed error need not decrease at every step."
        )

    # ==========================================
    # Algorithm Explanation
    # ==========================================

    with st.expander("Understanding HyperLogLog++"):

        st.write(
            "**Exact Counting:** Calculates the exact "
            "number of distinct values."
        )

        st.write(
            "**HyperLogLog++:** Estimates distinct counts using "
            "a compact probabilistic representation."
        )

        st.write(
            "**Trade-off:** Approximate counting can reduce memory "
            "and execution time at the cost of estimation error."
        )

        st.write(
            "**Streaming Configuration:** "
            "Spark uses approx_count_distinct with RSD = 0.05."
        )
