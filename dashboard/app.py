"""
Phase 5: Interactive Real-Time Decision Support Dashboard
Project: Job Market Trend Analysis for Data Scientists & Data Engineers
Author: Kartik

Streamlit + Plotly Express Application for Job Market Trend Analysis.
Scoped exclusively to Data Scientist and Data Engineer roles.
Features live auto-refresh polling, MongoDB aggregation pipelines, active SQLite WAL fallback,
KPI metric cards with live deltas, job market & skill trend analysis over time,
comparative skill analytics, skill co-occurrence heatmap, regional geospatial breakdown,
and live searchable job feed.
"""

import os
import sys
import json
from collections import Counter
from itertools import combinations
from datetime import datetime
from typing import List, Dict, Any, Tuple, Optional

import streamlit as st
import pandas as pd
import plotly.express as px

# Ensure project root is in sys.path
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config.settings import (
    PROJECT_NAME,
    AUTHOR_NAME,
    MONGO_URI,
    MONGO_DB,
    MONGO_COLLECTION,
    ROLE_DATA_SCIENTIST,
    ROLE_DATA_ENGINEER,
    INDIAN_TECH_HUBS,
    SKILL_DICTIONARY_PATH
)
from storage.mongo_writer import MongoWriter

# Set Streamlit Page Configuration
st.set_page_config(
    page_title=f"{PROJECT_NAME} | {AUTHOR_NAME}",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded"
)

# Custom CSS for polished UI presentation
st.markdown("""
<style>
    .main-title {
        font-size: 2.15rem;
        font-weight: 700;
        color: #1E293B;
        margin-bottom: 0.2rem;
    }
    .sub-title {
        font-size: 1.02rem;
        color: #64748B;
        margin-bottom: 1.2rem;
    }
    .metric-card {
        background-color: #FFFFFF;
        border-radius: 10px;
        padding: 1.1rem 1.3rem;
        border: 1px solid #E2E8F0;
        box-shadow: 0 1px 3px rgba(0,0,0,0.05);
    }
    .metric-label {
        font-size: 0.82rem;
        font-weight: 600;
        color: #64748B;
        text-transform: uppercase;
        letter-spacing: 0.05em;
    }
    .metric-value {
        font-size: 1.85rem;
        font-weight: 700;
        color: #0F172A;
        margin-top: 0.2rem;
    }
    .metric-sub {
        font-size: 0.8rem;
        color: #10B981;
        margin-top: 0.2rem;
    }
    .status-badge-live {
        background-color: #DCFCE7;
        color: #166534;
        padding: 5px 12px;
        border-radius: 14px;
        font-size: 0.82rem;
        font-weight: 600;
        display: inline-block;
    }
    .status-badge-cache {
        background-color: #FEF3C7;
        color: #92400E;
        padding: 5px 12px;
        border-radius: 14px;
        font-size: 0.82rem;
        font-weight: 600;
        display: inline-block;
    }
    .author-badge {
        background-color: #EFF6FF;
        color: #1D4ED8;
        border: 1px solid #BFDBFE;
        padding: 4px 12px;
        border-radius: 14px;
        font-size: 0.82rem;
        font-weight: 600;
        display: inline-block;
        margin-bottom: 0.45rem;
    }
    .refresh-meta {
        font-size: 0.78rem;
        color: #64748B;
        margin-top: 4px;
    }
</style>
""", unsafe_allow_html=True)


def load_skill_categories() -> Dict[str, str]:
    """Load canonical skill to category mapping from skill dictionary."""
    if os.path.exists(SKILL_DICTIONARY_PATH):
        try:
            with open(SKILL_DICTIONARY_PATH, "r", encoding="utf-8") as f:
                data = json.load(f)
                return {item["canonical"]: item.get("category", "Other") for item in data.get("skills", [])}
        except Exception:
            pass
    return {}


SKILL_TO_CATEGORY = load_skill_categories()


def fetch_raw_data() -> Tuple[List[Dict[str, Any]], str, bool]:
    """
    Fetch job analytics records directly from MongoDB (MONGO_URI) if live,
    or from the active SQLite WAL local stream store when MongoDB is offline.
    Returns: (records_list, source_label, is_live_mongo)
    """
    # Attempt 1: Live MongoDB connection check (short timeout so UI stays snappy)
    try:
        from pymongo import MongoClient
        client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=800)
        client.admin.command("ping")
        db = client[MONGO_DB]
        coll = db[MONGO_COLLECTION]
        records = list(coll.find({}, {"_id": 0}).sort("processed_timestamp", -1))
        client.close()
        return records, "🟢 Connected to Live MongoDB", True
    except Exception:
        pass

    # Attempt 2: Active SQLite WAL Stream Store (concurrent-safe with --live-stream)
    writer = MongoWriter.__new__(MongoWriter)
    writer.uri = MONGO_URI
    writer.db_name = MONGO_DB
    writer.collection_name = MONGO_COLLECTION
    writer.client = None
    writer.db = None
    writer.collection = None
    writer.is_connected = False
    writer._init_sqlite_store()
    records = writer.fetch_sqlite_records()

    if records:
        return records, "🟡 Live Local SQLite Stream (Fallback Mode)", False

    # Auto-seed only Data Scientist & Data Engineer records cleanly
    from scripts.seed_sample_data import generate_seed_records
    records = generate_seed_records(count=120, days_back=30)
    writer._fallback_local_write(records)
    return records, "🟡 Live Local SQLite Stream (Seeded)", False


def run_mongo_aggregation_skills(role_filter: str, location_filter: str) -> pd.DataFrame:
    """
    Execute native MongoDB Aggregation Pipeline ($match, $unwind, $group, $sort, $limit)
    when MongoDB is available.
    """
    match_query: Dict[str, Any] = {}
    if role_filter != "All":
        match_query["job_title"] = role_filter
    if location_filter != "All":
        match_query["location"] = location_filter

    try:
        from pymongo import MongoClient
        client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=800)
        client.admin.command("ping")
        db = client[MONGO_DB]
        coll = db[MONGO_COLLECTION]

        pipeline = [
            {"$match": match_query},
            {"$unwind": "$extracted_skills"},
            {
                "$group": {
                    "_id": {
                        "skill": "$extracted_skills",
                        "role": "$job_title"
                    },
                    "count": {"$sum": 1}
                }
            },
            {"$sort": {"count": -1}},
            {"$limit": 100}
        ]
        results = list(coll.aggregate(pipeline))
        client.close()
        if results:
            rows = [
                {
                    "skill": r["_id"]["skill"],
                    "role": r["_id"]["role"],
                    "count": r["count"]
                }
                for r in results
            ]
            return pd.DataFrame(rows)
    except Exception:
        pass

    return pd.DataFrame()


def normalize_hub_label(raw_location: Any) -> str:
    """Normalize noisy multi-city location strings into canonical Indian tech hubs."""
    loc = str(raw_location or "").strip()
    if not loc:
        return "Remote"
    loc_lower = loc.lower()
    for key, hub in [
        ("bangalore", "Bengaluru"),
        ("bengaluru", "Bengaluru"),
        ("hyderabad", "Hyderabad"),
        ("gurugram", "Gurugram"),
        ("gurgaon", "Gurugram"),
        ("mumbai", "Mumbai"),
        ("pune", "Pune"),
        ("remote", "Remote"),
        ("wfh", "Remote"),
        ("noida", "Noida"),
        ("chennai", "Chennai"),
    ]:
        if key in loc_lower:
            return hub
    cleaned = loc.replace("Hybrid -", "").split(",")[0].strip()
    return cleaned if cleaned else "Remote"


# ==========================================
# Sidebar Controls & Live Filter Engine
# ==========================================
st.sidebar.image("https://img.icons8.com/fluency/96/data-configuration.png", width=64)
st.sidebar.markdown(f"**{PROJECT_NAME}**")
st.sidebar.caption(f"Author: **{AUTHOR_NAME}**")
st.sidebar.markdown("---")
st.sidebar.title("Pipeline Controls")

refresh_choice = st.sidebar.selectbox(
    "⏱ Live Auto-Refresh",
    options=["Every 3s", "Every 5s", "Every 10s", "Off"],
    index=0
)

refresh_seconds_map: Dict[str, Optional[int]] = {
    "Every 3s": 3,
    "Every 5s": 5,
    "Every 10s": 10,
    "Off": None
}
run_every_sec = refresh_seconds_map[refresh_choice]

if st.sidebar.button("🔄 Manual Refresh Now", width="stretch"):
    st.rerun()

st.sidebar.markdown("---")
st.sidebar.subheader("🎯 Filter Analytics")

selected_role = st.sidebar.selectbox(
    "Job Role Focus",
    options=["All", ROLE_DATA_SCIENTIST, ROLE_DATA_ENGINEER],
    index=0
)

selected_location = st.sidebar.selectbox(
    "Regional Tech Hub",
    options=["All"] + INDIAN_TECH_HUBS,
    index=0
)

search_kw = st.sidebar.text_input(
    "🔍 Search Live Feed",
    value="",
    placeholder="Company, title, or skill..."
)


def render_live_dashboard():
    """Render all live KPIs, comparative charts, heatmap, geo breakdown, and job feed."""
    all_records, data_source, is_live_mongo = fetch_raw_data()
    df_raw = pd.DataFrame(all_records) if all_records else pd.DataFrame(columns=[
        "job_title", "raw_title", "company", "location", "job_description",
        "scraped_timestamp", "processed_timestamp", "extracted_skills"
    ])

    # Normalize location labels for clean regional aggregation
    if not df_raw.empty and "location" in df_raw.columns:
        df_raw["location"] = df_raw["location"].apply(normalize_hub_label)

    # Keep only active target roles in view for strict project accuracy
    if not df_raw.empty and "job_title" in df_raw.columns:
        df_raw = df_raw[df_raw["job_title"].isin([ROLE_DATA_SCIENTIST, ROLE_DATA_ENGINEER])]

    # Track live increment delta across auto-refreshes
    current_total_all = len(df_raw)
    prev_total = st.session_state.get("prev_total_jobs", current_total_all)
    delta_jobs = current_total_all - prev_total
    st.session_state["prev_total_jobs"] = current_total_all

    # Apply sidebar filters
    df_filtered = df_raw.copy()
    if selected_role != "All" and not df_filtered.empty:
        df_filtered = df_filtered[df_filtered["job_title"] == selected_role]
    if selected_location != "All" and not df_filtered.empty:
        df_filtered = df_filtered[df_filtered["location"].fillna("").str.contains(selected_location, case=False, na=False)]

    # Top Header & Live Connection Badge
    col_header, col_badge = st.columns([2.8, 1.4])
    with col_header:
        st.markdown(f'<span class="author-badge">👤 Created by {AUTHOR_NAME}</span>', unsafe_allow_html=True)
        st.markdown(f'<div class="main-title">{PROJECT_NAME}</div>', unsafe_allow_html=True)
        st.markdown(
            '<div class="sub-title">Real-time Big Data streaming, NLP skill extraction & demand trend analysis — '
            'Scoped exclusively to <b>Data Scientist</b> and <b>Data Engineer</b> roles.</div>',
            unsafe_allow_html=True
        )
    with col_badge:
        badge_class = "status-badge-live" if is_live_mongo else "status-badge-cache"
        last_sync = datetime.now().strftime("%H:%M:%S")
        auto_lbl = f"Auto-polling: {refresh_choice}" if run_every_sec else "Auto-polling: Off"
        st.markdown(
            f'<div style="text-align: right; padding-top: 12px;">'
            f'<span class="{badge_class}">{data_source}</span>'
            f'<div class="refresh-meta">Last synced: {last_sync} • {auto_lbl}</div>'
            f'</div>',
            unsafe_allow_html=True
        )

    # ==========================================
    # 1. Real-Time KPI Metric Cards
    # ==========================================
    total_jobs = len(df_filtered)
    ds_count = len(df_filtered[df_filtered["job_title"] == ROLE_DATA_SCIENTIST]) if not df_filtered.empty else 0
    de_count = len(df_filtered[df_filtered["job_title"] == ROLE_DATA_ENGINEER]) if not df_filtered.empty else 0

    all_skills_flat = [
        s for skills in df_filtered["extracted_skills"].dropna()
        if isinstance(skills, list) for s in skills
    ] if not df_filtered.empty else []
    top_skill, top_skill_count = Counter(all_skills_flat).most_common(1)[0] if all_skills_flat else ("N/A", 0)

    dominant_hub = (
        df_filtered["location"].mode()[0]
        if not df_filtered.empty and not df_filtered["location"].dropna().empty
        else "N/A"
    )

    delta_note = f"+{delta_jobs} new since last poll" if delta_jobs > 0 else f"Stream total: {current_total_all:,} records"

    kpi1, kpi2, kpi3, kpi4 = st.columns(4)

    with kpi1:
        st.markdown(f"""
        <div class="metric-card">
            <div class="metric-label">Total Jobs Ingested</div>
            <div class="metric-value">{total_jobs:,}</div>
            <div class="metric-sub">{delta_note}</div>
        </div>
        """, unsafe_allow_html=True)

    with kpi2:
        st.markdown(f"""
        <div class="metric-card">
            <div class="metric-label">#1 In-Demand Skill</div>
            <div class="metric-value">{top_skill}</div>
            <div class="metric-sub">Appeared in {top_skill_count:,} listings</div>
        </div>
        """, unsafe_allow_html=True)

    with kpi3:
        st.markdown(f"""
        <div class="metric-card">
            <div class="metric-label">Dominant Hiring Hub</div>
            <div class="metric-value">{dominant_hub}</div>
            <div class="metric-sub">Highest listing volume</div>
        </div>
        """, unsafe_allow_html=True)

    with kpi4:
        ds_pct = (ds_count / total_jobs * 100) if total_jobs > 0 else 50.0
        de_pct = (de_count / total_jobs * 100) if total_jobs > 0 else 50.0
        st.markdown(f"""
        <div class="metric-card">
            <div class="metric-label">Role Distribution Split</div>
            <div class="metric-value">{ds_count} DS : {de_count} DE</div>
            <div class="metric-sub">{ds_pct:.0f}% Scientist / {de_pct:.0f}% Engineer</div>
        </div>
        """, unsafe_allow_html=True)

    st.markdown("<br>", unsafe_allow_html=True)

    # ==========================================
    # 1.5 Job Market Trend Over Time
    # ==========================================
    st.subheader("📈 Job Market Trend Analysis Over Time")
    st.caption("Tracks daily hiring volume for Data Scientists & Data Engineers alongside emerging skill demand.")

    if not df_filtered.empty and "scraped_timestamp" in df_filtered.columns:
        df_trend = df_filtered.copy()
        df_trend["posting_date"] = pd.to_datetime(df_trend["scraped_timestamp"], unit="s", errors="coerce").dt.date
        df_trend = df_trend.dropna(subset=["posting_date"])

        if not df_trend.empty:
            col_tr1, col_tr2 = st.columns([1.15, 1.15])

            with col_tr1:
                daily_role = (
                    df_trend.groupby(["posting_date", "job_title"])
                    .size()
                    .reset_index(name="postings")
                    .sort_values("posting_date")
                )
                fig_role_trend = px.line(
                    daily_role,
                    x="posting_date",
                    y="postings",
                    color="job_title",
                    markers=True,
                    title="Daily Job Postings Trend by Role",
                    color_discrete_map={
                        ROLE_DATA_SCIENTIST: "#3B82F6",
                        ROLE_DATA_ENGINEER: "#10B981"
                    },
                    labels={"posting_date": "Date", "postings": "Job Postings", "job_title": "Role"}
                )
                fig_role_trend.update_layout(
                    margin=dict(l=20, r=20, t=40, b=20),
                    legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1)
                )
                st.plotly_chart(fig_role_trend, width="stretch")

            with col_tr2:
                top5_trend_skills = [s for s, _ in Counter(all_skills_flat).most_common(5)]
                skill_date_rows = []
                for _, r in df_trend.iterrows():
                    dt = r["posting_date"]
                    slist = r.get("extracted_skills", [])
                    if isinstance(slist, list):
                        for sk in slist:
                            if sk in top5_trend_skills:
                                skill_date_rows.append({"posting_date": dt, "skill": sk})
                if skill_date_rows:
                    df_skill_trend = (
                        pd.DataFrame(skill_date_rows)
                        .groupby(["posting_date", "skill"])
                        .size()
                        .reset_index(name="mentions")
                        .sort_values("posting_date")
                    )
                    fig_skill_trend = px.line(
                        df_skill_trend,
                        x="posting_date",
                        y="mentions",
                        color="skill",
                        markers=True,
                        title="Top 5 Skill Demand Trend Over Time",
                        labels={"posting_date": "Date", "mentions": "Mentions", "skill": "Skill"}
                    )
                    fig_skill_trend.update_layout(
                        margin=dict(l=20, r=20, t=40, b=20),
                        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1)
                    )
                    st.plotly_chart(fig_skill_trend, width="stretch")
                else:
                    st.info("Insufficient skill timestamp data for trend line.")
        else:
            st.info("No valid timestamps available to plot trends.")
    else:
        st.info("No data available for trend analysis under the current filter.")

    st.markdown("---")

    # ==========================================
    # 2. Comparative Skill Analytics & Skill Gap Highlights
    # ==========================================
    st.subheader("⚡ Comparative Skill Analytics: Data Scientist vs. Data Engineer")

    # Prefer native MongoDB aggregation pipeline when live MongoDB is active
    df_agg_mongo = run_mongo_aggregation_skills("All", selected_location) if is_live_mongo else pd.DataFrame()

    if not df_agg_mongo.empty:
        skill_counts = df_agg_mongo.rename(columns={"count": "frequency"})
    else:
        skill_role_records = []
        for _, row in df_raw.iterrows():
            role = row.get("job_title", "Unknown")
            loc = str(row.get("location", "Unknown"))
            if selected_location != "All" and selected_location.lower() not in loc.lower():
                continue
            skills_list = row.get("extracted_skills", [])
            if isinstance(skills_list, list):
                for skill in skills_list:
                    skill_role_records.append({
                        "skill": skill,
                        "role": role,
                        "category": SKILL_TO_CATEGORY.get(skill, "Other")
                    })
        df_skill_role = pd.DataFrame(skill_role_records)
        if not df_skill_role.empty:
            skill_counts = (
                df_skill_role.groupby(["skill", "role"])
                .size()
                .reset_index(name="frequency")
            )
        else:
            skill_counts = pd.DataFrame()

    if not skill_counts.empty:
        top15_skills = (
            skill_counts.groupby("skill")["frequency"]
            .sum()
            .nlargest(15)
            .index.tolist()
        )
        df_top15 = skill_counts[skill_counts["skill"].isin(top15_skills)]

        col_chart, col_gap = st.columns([2.1, 1.1])

        with col_chart:
            fig_bar = px.bar(
                df_top15,
                x="skill",
                y="frequency",
                color="role",
                barmode="group",
                title="Top 15 Most Demanded Skills by Job Role",
                color_discrete_map={
                    ROLE_DATA_SCIENTIST: "#3B82F6",
                    ROLE_DATA_ENGINEER: "#10B981"
                },
                labels={"frequency": "Job Postings Mentioning Skill", "skill": "Technical Skill", "role": "Role"}
            )
            fig_bar.update_layout(
                margin=dict(l=20, r=20, t=40, b=20),
                legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1),
                xaxis_tickangle=-35
            )
            st.plotly_chart(fig_bar, width="stretch")

        with col_gap:
            st.markdown("#### 🎯 Role Skill Gap Index")
            st.caption("Skills exhibiting strong polarity toward one role:")

            pivot_gap = skill_counts.pivot(index="skill", columns="role", values="frequency").fillna(0)
            if ROLE_DATA_SCIENTIST in pivot_gap.columns and ROLE_DATA_ENGINEER in pivot_gap.columns:
                pivot_gap["Total"] = pivot_gap[ROLE_DATA_SCIENTIST] + pivot_gap[ROLE_DATA_ENGINEER]
                pivot_gap["DS_Share"] = pivot_gap[ROLE_DATA_SCIENTIST] / pivot_gap["Total"]

                ds_dominant = pivot_gap[pivot_gap["DS_Share"] >= 0.70].sort_values(by="Total", ascending=False).head(5)
                de_dominant = pivot_gap[pivot_gap["DS_Share"] <= 0.30].sort_values(by="Total", ascending=False).head(5)

                st.markdown("**🔬 Data Scientist Dominant Skills:**")
                for sk, r in ds_dominant.iterrows():
                    st.markdown(f"- **{sk}**: `{int(r[ROLE_DATA_SCIENTIST])} DS` vs `{int(r[ROLE_DATA_ENGINEER])} DE` ({r['DS_Share']*100:.0f}% DS)")

                st.markdown("<br>**🛠️ Data Engineer Dominant Skills:**", unsafe_allow_html=True)
                for sk, r in de_dominant.iterrows():
                    de_share = (1 - r["DS_Share"]) * 100
                    st.markdown(f"- **{sk}**: `{int(r[ROLE_DATA_ENGINEER])} DE` vs `{int(r[ROLE_DATA_SCIENTIST])} DS` ({de_share:.0f}% DE)")
            else:
                st.info("Insufficient multi-role data for gap calculation.")
    else:
        st.info("No skill data available under the current filter selection.")

    st.markdown("---")

    # ==========================================
    # 3. Co-occurrence Skill Gap Heatmap
    # ==========================================
    st.subheader("🔥 Skill Co-occurrence & Synergy Heatmap")
    st.caption("Off-diagonal cells show how often two skills appear together; diagonal cells show total postings mentioning each skill.")

    filtered_job_skills = [
        s for s in df_filtered["extracted_skills"].dropna().tolist()
        if isinstance(s, list)
    ] if not df_filtered.empty else []

    if all_skills_flat:
        top_heatmap_skills = [s for s, _ in Counter(all_skills_flat).most_common(12)]
        cooc_matrix = pd.DataFrame(0, index=top_heatmap_skills, columns=top_heatmap_skills)

        for skills in filtered_job_skills:
            valid_skills = [s for s in set(skills) if s in top_heatmap_skills]
            for s1, s2 in combinations(valid_skills, 2):
                cooc_matrix.loc[s1, s2] += 1
                cooc_matrix.loc[s2, s1] += 1
            for s in valid_skills:
                cooc_matrix.loc[s, s] += 1

        fig_heat = px.imshow(
            cooc_matrix,
            text_auto=True,
            color_continuous_scale="Blues",
            labels=dict(x="Skill A", y="Skill B", color="Co-occurrences"),
            title=f"Technical Skill Co-occurrence Frequency ({selected_role})"
        )
        fig_heat.update_layout(margin=dict(l=20, r=20, t=40, b=20))
        st.plotly_chart(fig_heat, width="stretch")
    else:
        st.info("No co-occurrence data available.")

    st.markdown("---")

    # ==========================================
    # 4. Geospatial & Regional Breakdown
    # ==========================================
    st.subheader("📍 Regional Hiring Distribution across Indian Tech Hubs")

    if not df_filtered.empty:
        col_geo1, col_geo2 = st.columns([1, 1.2])

        with col_geo1:
            loc_counts = df_filtered["location"].value_counts().reset_index()
            loc_counts.columns = ["location", "job_count"]

            fig_pie = px.pie(
                loc_counts.head(10),
                names="location",
                values="job_count",
                hole=0.45,
                title="Hiring Concentration by Tech Hub (Top 10)",
                color_discrete_sequence=px.colors.qualitative.Prism
            )
            fig_pie.update_traces(textposition="inside", textinfo="percent+label")
            fig_pie.update_layout(margin=dict(l=20, r=20, t=40, b=20))
            st.plotly_chart(fig_pie, width="stretch")

        with col_geo2:
            top_locs = df_filtered["location"].value_counts().head(10).index.tolist()
            loc_role_df = (
                df_filtered[df_filtered["location"].isin(top_locs)]
                .groupby(["location", "job_title"])
                .size()
                .reset_index(name="count")
            )
            fig_loc_bar = px.bar(
                loc_role_df,
                x="location",
                y="count",
                color="job_title",
                barmode="stack",
                title="Regional Hiring Volume Breakdown by Role",
                color_discrete_map={
                    ROLE_DATA_SCIENTIST: "#3B82F6",
                    ROLE_DATA_ENGINEER: "#10B981"
                },
                labels={"count": "Number of Listings", "location": "Tech Hub", "job_title": "Role"}
            )
            fig_loc_bar.update_layout(
                margin=dict(l=20, r=20, t=40, b=20),
                legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1)
            )
            st.plotly_chart(fig_loc_bar, width="stretch")

    st.markdown("---")

    # ==========================================
    # 5. Live Job Feed Table & Search
    # ==========================================
    st.subheader("📋 Ingested Stream Job Records (Newest First)")

    df_display = df_filtered.copy()
    if search_kw and not df_display.empty:
        kw = search_kw.lower()
        df_display = df_display[
            df_display["raw_title"].fillna("").str.lower().str.contains(kw, regex=False) |
            df_display["company"].fillna("").str.lower().str.contains(kw, regex=False) |
            df_display["extracted_skills"].apply(
                lambda sl: any(kw in str(s).lower() for s in sl) if isinstance(sl, list) else False
            )
        ]

    if not df_display.empty:
        table_records = []
        for _, row in df_display.head(25).iterrows():
            ts_val = row.get("processed_timestamp") or row.get("scraped_timestamp")
            scraped_dt = (
                datetime.fromtimestamp(float(ts_val)).strftime("%Y-%m-%d %H:%M:%S")
                if ts_val is not None and pd.notnull(ts_val)
                else "Just now"
            )
            skills_list = row.get("extracted_skills", [])
            skills_str = ", ".join(skills_list) if isinstance(skills_list, list) else ""
            table_records.append({
                "Role": row.get("job_title", ""),
                "Job Title": row.get("raw_title", ""),
                "Company": row.get("company", ""),
                "Location": row.get("location", ""),
                "Extracted Skills": skills_str,
                "Ingested Time": scraped_dt
            })

        st.dataframe(
            pd.DataFrame(table_records),
            width="stretch",
            hide_index=True
        )
        st.caption(f"Displaying {min(25, len(df_display))} of {len(df_display)} matching jobs.")
    else:
        st.warning("No listings match the current search criteria.")


@st.fragment(run_every=3)
def render_fragment_3s():
    render_live_dashboard()


@st.fragment(run_every=5)
def render_fragment_5s():
    render_live_dashboard()


@st.fragment(run_every=10)
def render_fragment_10s():
    render_live_dashboard()


# Execute live auto-refreshing fragment (or single pass when Off)
if run_every_sec == 3:
    render_fragment_3s()
elif run_every_sec == 5:
    render_fragment_5s()
elif run_every_sec == 10:
    render_fragment_10s()
else:
    render_live_dashboard()

# Footer
st.markdown("---")
st.markdown(
    f"<div style='text-align: center; color: #94A3B8; font-size: 0.85rem;'>"
    f"<b>{PROJECT_NAME}</b> • Built by <b>{AUTHOR_NAME}</b> • Apache Kafka • Apache Spark • MongoDB / SQLite Stream • Streamlit"
    f"</div>",
    unsafe_allow_html=True
)
