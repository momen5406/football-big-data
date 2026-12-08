import os
from urllib.parse import quote_plus
from datetime import datetime

import pandas as pd
import streamlit as st
from streamlit_autorefresh import st_autorefresh
from sqlalchemy import create_engine, inspect, text


# =========================
# PAGE CONFIG
# =========================

st.set_page_config(
    page_title="Football Analytics",
    page_icon="⚽",
    layout="wide",
    initial_sidebar_state="expanded",
)
st_autorefresh(interval=3000, key="dashboard_refresh")

# =========================
# CUSTOM DESIGN
# =========================

st.markdown("""
<style>
    @import url('https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800&display=swap');

    html, body, [class*="css"] {
        font-family: 'Inter', sans-serif;
    }

    .stApp {
        background: #f4f7fb;
        color: #172033;
    }

    [data-testid="stHeader"] {
        background: transparent;
    }

    [data-testid="stSidebar"] {
        background: #ffffff;
        border-right: 1px solid #e5eaf2;
    }

    [data-testid="stMetric"] {
        background: #ffffff;
        padding: 22px;
        border: 1px solid #e5eaf2;
        border-radius: 14px;
        box-shadow: 0 2px 8px rgba(20, 40, 80, 0.04);
    }

    [data-testid="stMetricLabel"] {
        color: #718096;
        font-weight: 600;
    }

    [data-testid="stMetricValue"] {
        color: #172033;
        font-weight: 800;
    }

    h1 {
        color: #172033;
        font-weight: 800;
    }

    h2, h3 {
        color: #26344d;
        font-weight: 700;
    }

    .subtitle {
        color: #718096;
        font-size: 15px;
        margin-top: -12px;
        margin-bottom: 25px;
    }

    .section-label {
        color: #718096;
        font-size: 12px;
        font-weight: 700;
        letter-spacing: 1px;
        text-transform: uppercase;
    }

    .status-card {
        background: #ffffff;
        border: 1px solid #e5eaf2;
        border-radius: 14px;
        padding: 18px;
        margin-bottom: 15px;
    }

    .stButton button {
        border-radius: 9px;
        font-weight: 600;
    }

    div[data-testid="stDataFrame"] {
        border: 1px solid #e5eaf2;
        border-radius: 12px;
        overflow: hidden;
    }

    hr {
        border-color: #e5eaf2;
    }
</style>
""", unsafe_allow_html=True)


# =========================
# DATABASE
# =========================

def get_db_url():
    try:
        cfg = st.secrets.get("database", {})
    except Exception:
        cfg = {}

    host = cfg.get("host", os.getenv("DB_HOST", "localhost"))
    port = cfg.get("port", os.getenv("DB_PORT", "3306"))
    name = cfg.get("name", os.getenv("DB_NAME", "football"))
    user = cfg.get("user", os.getenv("DB_USER", "root"))
    password = cfg.get("password", os.getenv("DB_PASSWORD", "root"))

    return (
        f"mysql+mysqlconnector://{quote_plus(str(user))}:"
        f"{quote_plus(str(password))}@{host}:{port}/{name}"
    )


@st.cache_resource
def get_engine():
    return create_engine(
        get_db_url(),
        pool_pre_ping=True,
        pool_recycle=3600,
    )


def get_tables(engine):
    return inspect(engine).get_table_names()


def read_table(engine, table_name, limit=500):
    safe_name = table_name.replace("`", "``")

    query = text(
        f"SELECT * FROM `{safe_name}` LIMIT :row_limit"
    )

    return pd.read_sql(
        query,
        engine,
        params={"row_limit": int(limit)}
    )


def count_rows(engine, table_name):
    safe_name = table_name.replace("`", "``")

    query = text(
        f"SELECT COUNT(*) AS total FROM `{safe_name}`"
    )

    result = pd.read_sql(query, engine)
    return int(result.iloc[0]["total"])


@st.cache_data(ttl=15)
def load_table(table_name, limit=500):
    return read_table(get_engine(), table_name, limit)


@st.cache_data(ttl=15)
def load_counts(table_names):
    engine = get_engine()

    return {
        name: count_rows(engine, name)
        for name in table_names
    }


# =========================
# DATABASE CONNECTION
# =========================

try:
    engine = get_engine()
    tables = get_tables(engine)

except Exception as exc:
    st.error("Unable to connect to MySQL.")
    st.info(
        "تأكد إن Docker containers شغالة وإن إعدادات قاعدة البيانات صحيحة."
    )

    with st.expander("Connection details"):
        st.code(str(exc))

    st.stop()


# =========================
# SIDEBAR
# =========================

with st.sidebar:

    st.markdown("## ⚽ Football Analytics")
    st.caption("Big Data Streaming Project")

    st.divider()

    page = st.radio(
        "NAVIGATION",
        [
            "Overview",
            "Goals Analysis",
            "Players Analysis",
            "Teams Analysis",
            "Data Explorer",
        ],
    )

    st.divider()

    st.markdown("### Database")

    st.success("MySQL Connected")

    st.caption(f"Database: football")
    st.caption(f"Tables: {len(tables)}")

    if st.button("↻ Refresh Data", use_container_width=True):
        st.cache_data.clear()
        st.rerun()

    st.divider()

    st.caption(
        f"Last loaded: {datetime.now().strftime('%H:%M:%S')}"
    )

    st.caption("Data refresh cache: 15 seconds")


# =========================
# HELPER FUNCTIONS
# =========================

def show_table(table_name, limit=500):
    if table_name not in tables:
        st.info(f"Table `{table_name}` is not available.")
        return pd.DataFrame()

    try:
        df = load_table(table_name, limit)

        if df.empty:
            st.info("No records available yet.")
        else:
            st.dataframe(
                df,
                use_container_width=True,
                hide_index=True,
            )

        return df

    except Exception as exc:
        st.error(f"Could not load {table_name}: {exc}")
        return pd.DataFrame()


def get_df(table_name):
    if table_name not in tables:
        return pd.DataFrame()

    try:
        return load_table(table_name, 2000)
    except Exception:
        return pd.DataFrame()


def total_from_table(table_name, column):
    df = get_df(table_name)

    if column not in df.columns:
        return 0

    return int(
        pd.to_numeric(df[column], errors="coerce")
        .fillna(0)
        .sum()
    )


# =========================
# HEADER
# =========================

st.title("⚽ Football Analytics")
st.markdown(
    '<p class="subtitle">'
    'Live football data • Streaming analytics • Match insights'
    '</p>',
    unsafe_allow_html=True,
)


# =========================
# OVERVIEW
# =========================

if page == "Overview":

    st.subheader("Dashboard Overview")

    if not tables:
        st.warning("No database tables found.")
        st.stop()

    counts = load_counts(tuple(tables))

    total_records = sum(counts.values())
    active_tables = sum(value > 0 for value in counts.values())

    total_goals = total_from_table(
        "goals_by_half",
        "goals"
    )

    total_players = len(get_df("top_scorers"))

    total_teams = len(get_df("team_cards"))

    # KPI CARDS

    c1, c2, c3, c4 = st.columns(4)

    c1.metric(
        "Total Goals",
        f"{total_goals:,}"
    )

    c2.metric(
        "Players Scored",
        f"{total_players:,}"
    )

    c3.metric(
        "Teams",
        f"{total_teams:,}"
    )

    c4.metric(
        "Database Records",
        f"{total_records:,}"
    )

    st.write("")

    # DATABASE STATUS

    left, right = st.columns([1.3, 1])

    with left:

        st.markdown("### Database Tables")

        summary = pd.DataFrame([
            {
                "Table": name.replace("_", " ").title(),
                "Records": counts[name],
                "Status": "Active" if counts[name] > 0 else "Empty",
            }
            for name in tables
        ]).sort_values("Records", ascending=False)

        st.dataframe(
            summary,
            use_container_width=True,
            hide_index=True,
        )

    with right:

        st.markdown("### Goals Distribution")

        goals = get_df("goals_by_half")

        if not goals.empty and {"half", "goals"}.issubset(goals.columns):

            goals["goals"] = pd.to_numeric(
                goals["goals"],
                errors="coerce"
            ).fillna(0)

            st.bar_chart(
                goals.set_index("half")[["goals"]]
            )

        else:
            st.info("Goals data is not available.")

    st.divider()

    # TOP SCORERS PREVIEW

    st.markdown("### 🏆 Top Scorers")

    scorers = get_df("top_scorers")

    if not scorers.empty:

        scorers = scorers.sort_values(
            "goals",
            ascending=False
        ).head(5)

        st.dataframe(
            scorers,
            use_container_width=True,
            hide_index=True,
        )

    else:
        st.info("No scorers data available yet.")


# =========================
# GOALS ANALYSIS
# =========================

elif page == "Goals Analysis":

    st.subheader("⚽ Goals Analysis")

    half_df = get_df("goals_by_half")
    interval_df = get_df("goals_by_interval")
    home_away_df = get_df("home_away_stats")

    # GOALS BY HALF

    st.markdown("### Goals by Half")

    if not half_df.empty:

        half_df = half_df.sort_values("half_order")
        half_df["goals"] = pd.to_numeric(
            half_df["goals"],
            errors="coerce"
        ).fillna(0)

        st.bar_chart(
            half_df.set_index("half")[["goals"]]
        )

        st.dataframe(
            half_df,
            use_container_width=True,
            hide_index=True,
        )

    else:
        st.info("No goals by half data.")

    st.divider()

    # GOALS BY INTERVAL

    st.markdown("### Goals by Time Interval")

    if not interval_df.empty:

        interval_df = interval_df.sort_values("interval_order")

        interval_df["goals"] = pd.to_numeric(
            interval_df["goals"],
            errors="coerce"
        ).fillna(0)

        st.bar_chart(
            interval_df.set_index("time_interval")[["goals"]]
        )

        st.dataframe(
            interval_df,
            use_container_width=True,
            hide_index=True,
        )

    else:
        st.info("No interval data.")

    st.divider()

    # HOME VS AWAY

    st.markdown("### Home vs Away")

    if not home_away_df.empty:

        numeric_columns = [
            col for col in [
                "goals",
                "yellow_cards",
                "red_cards",
            ]
            if col in home_away_df.columns
        ]

        if numeric_columns:

            st.bar_chart(
                home_away_df.set_index("team_side")[numeric_columns]
            )

        st.dataframe(
            home_away_df,
            use_container_width=True,
            hide_index=True,
        )

    else:
        st.info("No home/away data available.")


# =========================
# PLAYERS ANALYSIS
# =========================

elif page == "Players Analysis":

    st.subheader("🏆 Players Analysis")

    scorers = get_df("top_scorers")

    if not scorers.empty:

        scorers["goals"] = pd.to_numeric(
            scorers["goals"],
            errors="coerce"
        ).fillna(0)

        scorers = scorers.sort_values(
            "goals",
            ascending=False
        )

        total_players = len(scorers)
        goals_total = int(scorers["goals"].sum())

        c1, c2 = st.columns(2)

        c1.metric("Players", total_players)
        c2.metric("Goals", goals_total)

        st.markdown("### Top Scorers")

        st.bar_chart(
            scorers.head(10).set_index("player_name")[["goals"]]
        )

        st.markdown("### Full Players Table")

        st.dataframe(
            scorers,
            use_container_width=True,
            hide_index=True,
        )

    else:
        st.info("No players data available yet.")

    st.divider()

    st.markdown("### Assists")

    assists = get_df("top_assists")

    if not assists.empty:

        if "assists" in assists.columns:

            assists["assists"] = pd.to_numeric(
                assists["assists"],
                errors="coerce"
            ).fillna(0)

            if "assist_player_name" in assists.columns:

                st.bar_chart(
                    assists.sort_values(
                        "assists",
                        ascending=False
                    ).head(10).set_index(
                        "assist_player_name"
                    )[["assists"]]
                )

        st.dataframe(
            assists,
            use_container_width=True,
            hide_index=True,
        )

    else:
        st.info("No assists data available yet.")


# =========================
# TEAMS ANALYSIS
# =========================

elif page == "Teams Analysis":

    st.subheader("🛡️ Teams Analysis")

    teams = get_df("team_cards")

    home_away = get_df("home_away_stats")

    if not teams.empty:

        for col in ["yellow_cards", "red_cards"]:
            if col in teams.columns:
                teams[col] = pd.to_numeric(
                    teams[col],
                    errors="coerce"
                ).fillna(0)

        yellow = int(teams["yellow_cards"].sum())
        red = int(teams["red_cards"].sum())

        c1, c2, c3 = st.columns(3)

        c1.metric("Teams", len(teams))
        c2.metric("Yellow Cards", yellow)
        c3.metric("Red Cards", red)

        st.markdown("### Team Cards")

        st.bar_chart(
            teams.set_index("team_name")[
                ["yellow_cards", "red_cards"]
            ]
        )

        st.dataframe(
            teams.sort_values(
                "yellow_cards",
                ascending=False
            ),
            use_container_width=True,
            hide_index=True,
        )

    else:
        st.info("No team data available.")

    st.divider()

    st.markdown("### Home / Away Comparison")

    if not home_away.empty:

        st.dataframe(
            home_away,
            use_container_width=True,
            hide_index=True,
        )

    else:
        st.info("No home/away statistics available.")


# =========================
# DATA EXPLORER
# =========================

elif page == "Data Explorer":

    st.subheader("🗄️ Database Explorer")

    if not tables:

        st.info("No tables found.")

    else:

        selected = st.selectbox(
            "Select a database table",
            tables,
        )

        limit = st.select_slider(
            "Maximum rows",
            options=[50, 100, 250, 500, 1000, 2000],
            value=500,
        )

        try:

            df = read_table(
                engine,
                selected,
                limit,
            )

            st.caption(
                f"{len(df):,} records loaded from {selected}"
            )

            st.dataframe(
                df,
                use_container_width=True,
                hide_index=True,
            )

            st.download_button(
                "⬇ Download CSV",
                data=df.to_csv(
                    index=False
                ).encode("utf-8-sig"),
                file_name=f"{selected}.csv",
                mime="text/csv",
            )

        except Exception as exc:

            st.error(str(exc))


# =========================
# FOOTER
# =========================

st.divider()

st.markdown(
    """
    <div style="text-align:center;color:#94a3b8;padding:10px;">
        Football Analytics Dashboard | Big Data Project
    </div>
    """,
    unsafe_allow_html=True,
)