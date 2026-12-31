"""Charts and the fraud map for the console tab (plotly, read-only, from one decisions frame)."""
import pandas as pd
import plotly.graph_objects as go

COLORS = {"approve": "#2BA38F", "step_up": "#F2A93B", "decline": "#E0533A"}
ORDER = ["approve", "step_up", "decline"]
NAMES = {"approve": "Approve", "step_up": "Step-up", "decline": "Decline"}

# Centroids for the countries the generator uses (same table as fraud_rules.py) and their ISO-3 codes
CENTROIDS = {"NL": (52.13, 5.29), "DE": (51.17, 10.45), "BE": (50.50, 4.48), "GB": (54.27, -2.45),
             "UK": (54.27, -2.45), "US": (39.83, -98.58)}
ISO3 = {"NL": "NLD", "DE": "DEU", "BE": "BEL", "GB": "GBR", "UK": "GBR", "US": "USA"}

LAYOUT = dict(template="plotly_dark", paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)",
              margin=dict(l=10, r=10, t=36, b=10), font=dict(family="Inter, Arial, sans-serif", size=13),
              legend=dict(orientation="h", yanchor="bottom", y=1.02, x=0))


def volume_chart(df: pd.DataFrame) -> go.Figure:
    """Swipes per minute of event time, stacked by decision."""
    d = df.dropna(subset=["event_ts"]).copy()
    d["minute"] = pd.to_datetime(d["event_ts"], utc=True, errors="coerce").dt.floor("min")
    counts = d.groupby(["minute", "decision"]).size().unstack(fill_value=0)
    fig = go.Figure()
    for dec in ORDER:
        if dec in counts:
            fig.add_bar(x=counts.index, y=counts[dec], name=NAMES[dec], marker_color=COLORS[dec])
    fig.update_layout(barmode="stack", height=320, yaxis_title="swipes / min", **LAYOUT)
    fig.update_xaxes(tickformat="%H:%M")
    return fig


def score_histogram(df: pd.DataFrame) -> go.Figure:
    """How many swipes landed at each score, coloured by the decision it produced."""
    fig = go.Figure()
    for dec in ORDER:
        part = df[df["decision"] == dec]
        if not part.empty:
            fig.add_histogram(x=part["score"], name=NAMES[dec], marker_color=COLORS[dec],
                              xbins=dict(start=0, end=105, size=5))
    fig.add_vline(x=40, line_dash="dot", line_color="#8A94A3", annotation_text="step-up ≥ 40",
                  annotation_position="top right", annotation_y=0.95, annotation_yref="paper")
    fig.add_vline(x=70, line_dash="dot", line_color="#8A94A3", annotation_text="decline ≥ 70",
                  annotation_position="top right", annotation_y=0.95, annotation_yref="paper")
    fig.update_layout(barmode="stack", height=320, yaxis_title="swipes", **LAYOUT)
    return fig


def fraud_map(df: pd.DataFrame) -> go.Figure:
    """Countries shaded by flagged swipes; arcs from the card's home country to where it was used."""
    flagged = df[df["decision"] != "approve"]
    by_country = flagged.groupby("merchant_country").size()
    fig = go.Figure()
    if not by_country.empty:
        fig.add_choropleth(locations=[ISO3.get(c, c) for c in by_country.index], z=by_country.values,
                           colorscale=[[0, "#3A2A2A"], [1, "#E0533A"]], showscale=False,
                           marker_line_color="#20252E", hovertemplate="%{location}: %{z} flagged<extra></extra>")
    corridors = (df[df["home_country"] != df["merchant_country"]]
                 .groupby(["home_country", "merchant_country", "decision"]).size().reset_index(name="n"))
    for r in corridors.itertuples():
        a, b = CENTROIDS.get(r.home_country), CENTROIDS.get(r.merchant_country)
        if not a or not b:
            continue
        fig.add_scattergeo(lat=[a[0], b[0]], lon=[a[1], b[1]], mode="lines", hoverinfo="text",
                           text=f"{r.home_country} → {r.merchant_country}: {r.n} {NAMES[r.decision].lower()}",
                           line=dict(width=1 + min(r.n, 40) / 8, color=COLORS[r.decision]),
                           opacity=0.9 if r.decision != "approve" else 0.35, showlegend=False)
    for code, (lat, lon) in CENTROIDS.items():
        if code == "UK":
            continue
        fig.add_scattergeo(lat=[lat], lon=[lon], mode="markers+text", text=[code], textposition="top center",
                           marker=dict(size=7, color="#D7DCE3"), textfont=dict(color="#D7DCE3"),
                           hoverinfo="skip", showlegend=False)
    fig.update_geos(projection_type="natural earth", lataxis_range=[20, 68], lonaxis_range=[-125, 30],
                    showcountries=True, countrycolor="#2E3542", showland=True, landcolor="#1A1F27",
                    showocean=True, oceancolor="#0E1117", showframe=False, bgcolor="rgba(0,0,0,0)")
    fig.update_layout(height=430, **{k: v for k, v in LAYOUT.items() if k != "legend"})
    return fig


def corridors_table(df: pd.DataFrame) -> pd.DataFrame:
    """Home country → merchant country, ranked by flagged swipes."""
    g = df.assign(flagged=df["decision"] != "approve",
                  flagged_amount=df["amount"].where(df["decision"] != "approve", 0.0))
    t = (g.groupby(["home_country", "merchant_country"])
          .agg(swipes=("txn_id", "count"), flagged=("flagged", "sum"), flagged_amount=("flagged_amount", "sum"))
          .reset_index())
    t["corridor"] = t["home_country"].fillna("?") + " → " + t["merchant_country"].fillna("?")
    t = t[t["flagged"] > 0].sort_values(["flagged", "flagged_amount"], ascending=False)
    return t[["corridor", "flagged", "swipes", "flagged_amount"]].head(8)
