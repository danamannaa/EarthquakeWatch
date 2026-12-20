import streamlit as st
import pandas as pd
import plotly.express as px
from pymongo import MongoClient

st.set_page_config(
    page_title="EarthquakeWatch",
    page_icon="🌍",
    layout="wide"
)

# Design
st.markdown("""
<style>
.stApp {
    background-color: #101722;
    color: white;
}
[data-testid="stMetric"] {
    background-color: #1c2938;
    padding: 18px;
    border-radius: 12px;
    border: 1px solid #34465c;
}
h1, h2, h3 {
    color: #f1f5f9;
}
</style>
""", unsafe_allow_html=True)

st.title("🌍 EARTHQUAKE WATCH")
st.caption("LIVE SEISMIC MONITORING | GLOBAL ACTIVITY")

# MongoDB
db = MongoClient("mongodb://localhost:27017")["EarthquakeWatch"]

@st.cache_data(ttl=10)
def load_data(name):
    return pd.DataFrame(list(db[name].find({}, {"_id": 0})))

earthquakes = load_data("earthquakes")

if earthquakes.empty:
    st.warning("No earthquake data available.")
    st.stop()

# Filters
st.sidebar.title("⚙️ Filters")
region = st.sidebar.selectbox("Region", ["All", "Local", "Global"])
minimum = st.sidebar.slider("Minimum Magnitude", 0.0, 9.0, 0.0, 0.1)

if st.sidebar.button("🔄 Refresh"):
    st.cache_data.clear()
    st.rerun()

# Prepare data
earthquakes["magnitude"] = pd.to_numeric(
    earthquakes["magnitude"], errors="coerce"
)
earthquakes["latitude"] = pd.to_numeric(
    earthquakes["latitude"], errors="coerce"
)
earthquakes["longitude"] = pd.to_numeric(
    earthquakes["longitude"], errors="coerce"
)

data = earthquakes[earthquakes["magnitude"] >= minimum].copy()

if region != "All":
    data = data[data["region_type"] == region]

alerts = data.copy()
strong_alerts = data[data["magnitude"] >= 5.0]

# Overview
st.markdown("## 📊 Earthquake Overview")
a, b, c, d = st.columns(4)

a.metric("Total Events", len(data))
b.metric(
    "Average Magnitude",
    round(data["magnitude"].mean(), 2) if not data.empty else 0
)
c.metric(
    "Maximum Magnitude",
    data["magnitude"].max() if not data.empty else 0
)
d.metric("Strong Alerts (M5+)", len(strong_alerts))

st.divider()

# Global Map
st.subheader("🗺️ Global Earthquake Map")

map_data = data.dropna(subset=["latitude", "longitude"]).copy()

if not map_data.empty:
    fig = px.scatter_geo(
        map_data,
        lat="latitude",
        lon="longitude",
        color="magnitude",
        size="magnitude",
        hover_name="place",
        hover_data=["magnitude", "region_type"],
        color_continuous_scale=["yellow", "orange", "red"],
        size_max=16,
        projection="natural earth",
        template="plotly_dark"
    )

    fig.update_geos(
        bgcolor="#101722",
        showland=True,
        landcolor="#263548",
        showocean=True,
        oceancolor="#101722"
    )

    fig.update_layout(
        paper_bgcolor="#101722",
        plot_bgcolor="#101722",
        height=500,
        margin=dict(l=0, r=0, t=10, b=0)
    )

    st.plotly_chart(
        fig,
        use_container_width=True,
        config={"responsive": True}
    )
else:
    st.info("No earthquake coordinates available.")

# Palestine & Levant
st.divider()
st.subheader("🇵🇸 Palestine & Levant Monitoring")
st.caption("Earthquake activity around Palestine, the Dead Sea and the Levant")

local = earthquakes[
    (earthquakes["region_type"] == "Local") &
    (earthquakes["magnitude"] >= minimum)
].copy()

if not local.empty:
    local = local.dropna(subset=["latitude", "longitude"])
    st.metric("Local Earthquakes", len(local))

    if not local.empty:
        fig = px.scatter_geo(
            local,
            lat="latitude",
            lon="longitude",
            color="magnitude",
            size="magnitude",
            hover_name="place",
            hover_data=["magnitude", "depth"],
            color_continuous_scale=["yellow", "orange", "red"],
            size_max=18,
            projection="mercator",
            template="plotly_dark"
        )

        fig.update_geos(
            lonaxis_range=[29, 42],
            lataxis_range=[27, 38],
            showcountries=True,
            showland=True,
            landcolor="#263548",
            bgcolor="#101722"
        )

        fig.update_layout(
            paper_bgcolor="#101722",
            plot_bgcolor="#101722",
            height=450,
            margin=dict(l=0, r=0, t=10, b=0)
        )

        st.plotly_chart(
            fig,
            use_container_width=True,
            config={"responsive": True}
        )

        st.dataframe(
            local[["event_id", "magnitude", "place", "depth"]],
            use_container_width=True,
            hide_index=True
        )
    else:
        st.info("No local earthquake coordinates available.")
else:
    st.info("No local earthquakes match the selected magnitude.")

# Charts
st.divider()
left, right = st.columns(2)

with left:
    st.subheader("📈 Magnitude Distribution")

    if not data.empty:
        chart = px.histogram(
            data,
            x="magnitude",
            nbins=15,
            color_discrete_sequence=["#f97316"],
            template="plotly_dark"
        )
        st.plotly_chart(chart, use_container_width=True)

with right:
    st.subheader("🌐 Regional Activity")

    if not data.empty:
        chart = px.pie(
            data,
            names="region_type",
            hole=0.55,
            color_discrete_sequence=["#ef4444", "#f59e0b"],
            template="plotly_dark"
        )
        st.plotly_chart(chart, use_container_width=True)

# Earthquake Events
st.divider()
st.subheader("🌎 Recent Earthquake Events")

columns = [
    "event_id", "magnitude", "place",
    "region_type", "severity", "depth"
]
available = [x for x in columns if x in data.columns]

if not data.empty:
    st.dataframe(
        data[available].sort_values("magnitude", ascending=False),
        use_container_width=True,
        hide_index=True
    )
else:
    st.info("No matching earthquakes.")

# Alerts
st.divider()
st.subheader("🚨 Earthquake Alerts")
st.caption(f"Selected minimum magnitude: {minimum:.1f}")

if not alerts.empty:
    st.warning(f"{len(alerts)} earthquake(s) match your selected threshold.")
    st.dataframe(
        alerts[available].sort_values("magnitude", ascending=False),
        use_container_width=True,
        hide_index=True
    )
else:
    st.success("No earthquakes match the selected threshold.")

st.subheader("🚨 Strong Earthquake Alerts (M5+)")

if not strong_alerts.empty:
    st.error(f"{len(strong_alerts)} strong earthquake(s) detected.")
    st.dataframe(
        strong_alerts[available].sort_values("magnitude", ascending=False),
        use_container_width=True,
        hide_index=True
    )
else:
    st.success("No strong earthquakes matching the selected filters.")

st.caption("EarthquakeWatch | Python • Kafka • Spark • MongoDB")