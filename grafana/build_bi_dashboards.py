"""Builds the 3 Phase 1 BI dashboards (Grafana JSON) on the Postgres "bi" schema.

Run:  python grafana/build_bi_dashboards.py   -> grafana/dashboards/bi/*.json

1. Channel Revenue & Gross Margin          (Retail vs Hospital vs E-commerce)
2. Hospital Forecast vs Actual & Unfulfilled Demand
3. Fast vs Slow Movers & Cold-Chain Medicines (by therapeutic class)

Every dashboard has filters (Grafana variables) and the time picker filters the
months shown. Colours follow the entity, never the rank: Retail is always blue,
Hospital orange, E-commerce green; forecast blue, actual consumption orange.
"""
import json
from pathlib import Path

DS = {"type": "grafana-postgresql-datasource", "uid": "pharma_pg"}
OUT = Path(__file__).parent / "dashboards" / "bi"

BLUE, ORANGE, GREEN, YELLOW, RED = "#2a78d6", "#eb6834", "#1baf7a", "#eda100", "#d62a5c"
CHANNEL_COLORS = {"Retail": BLUE, "Hospital": ORANGE, "E-commerce": GREEN}

# reusable SQL filters (Grafana fills $variables and $__timeFilter in)
S_FILTER = "$__timeFilter(month_date) AND channel_group IN ($channel) AND therapeutic_class IN ($tclass)"
D_FILTER = "$__timeFilter(month_date) AND hospital_name IN ($hospital) AND therapeutic_class IN ($tclass)"
M_FILTER = ("$__timeFilter(month_date) AND channel_group IN ($channel) AND therapeutic_class IN ($tclass) "
            "AND cold_chain_flag IN ($cold_chain)")

DATA_AS_OF = ("SELECT to_char(sales_to, 'Mon YYYY') || '  (refresh ' || coalesce(refresh_id::text, '-') || ')' "
              "AS data_as_of FROM bi.refresh_status ORDER BY published_at DESC LIMIT 1")


def var_query(name, label, sql, multi=True):
    return {"name": name, "label": label, "type": "query", "datasource": DS, "query": sql, "definition": sql,
            "refresh": 2, "multi": multi, "includeAll": True, "current": {"selected": True, "text": ["All"], "value": ["$__all"]},
            "sort": 1, "hide": 0}


def var_custom(name, label, values):
    return {"name": name, "label": label, "type": "custom", "query": ",".join(values), "multi": True,
            "includeAll": True, "current": {"selected": True, "text": ["All"], "value": ["$__all"]},
            "options": [{"text": v, "value": v, "selected": False} for v in values], "hide": 0}


VARS = {
    "channel": var_query("channel", "Channel", "SELECT DISTINCT channel_group FROM bi.sales_monthly ORDER BY 1"),
    "tclass_s": var_query("tclass", "Therapeutic class", "SELECT DISTINCT therapeutic_class FROM bi.sales_monthly ORDER BY 1"),
    "tclass_d": var_query("tclass", "Therapeutic class", "SELECT DISTINCT therapeutic_class FROM bi.demand_monthly ORDER BY 1"),
    "hospital": var_query("hospital", "Hospital", "SELECT DISTINCT hospital_name FROM bi.demand_monthly ORDER BY 1"),
    "cold_chain": var_custom("cold_chain", "Cold chain (Y/N)", ["Y", "N"]),
}


def color_overrides(mapping):
    return [{"matcher": {"id": "byName", "options": k},
             "properties": [{"id": "color", "value": {"mode": "fixed", "fixedColor": v}}]} for k, v in mapping.items()]


def panel(pid, title, ptype, sql, w, h, x, y, **o):
    p = {"id": pid, "title": title, "type": ptype, "datasource": DS, "gridPos": {"x": x, "y": y, "w": w, "h": h},
         "description": o.get("desc", ""),
         "targets": [{"refId": "A", "datasource": DS, "editorMode": "code", "format": o.get("format", "table"),
                      "rawQuery": True, "rawSql": sql}],
         "fieldConfig": {"defaults": {"unit": o.get("unit", "short"), "color": {"mode": "fixed", "fixedColor": o.get("color", BLUE)}},
                         "overrides": color_overrides(o.get("colors", {}))},
         "options": {}}
    d = p["fieldConfig"]["defaults"]
    if "decimals" in o:
        d["decimals"] = o["decimals"]
    if "thresholds" in o:
        d["thresholds"] = {"mode": "absolute", "steps": o["thresholds"]}
        d["color"] = {"mode": "thresholds"}
    if ptype == "stat":
        p["options"] = {"reduceOptions": {"calcs": ["lastNotNull"], "fields": o.get("fields", ""), "values": False},
                        "colorMode": o.get("color_mode", "background"), "graphMode": "none", "textMode": "value",
                        "justifyMode": "center"}
    elif ptype == "barchart":
        p["options"] = {"orientation": o.get("orientation", "auto"), "showValue": o.get("show_value", "auto"),
                        "stacking": o.get("stacking", "none"), "xTickLabelRotation": 0, "barWidth": 0.75, "groupWidth": 0.7,
                        "legend": {"showLegend": o.get("legend", True), "displayMode": "list", "placement": "bottom"},
                        "tooltip": {"mode": "multi"}}
        if o.get("color_by_field"):
            p["options"]["colorByField"] = o["color_by_field"]
        d["custom"] = {"fillOpacity": 90, "lineWidth": 0, "gradientMode": "none", "axisSoftMin": o.get("min", 0)}
        if "max" in o:
            d["max"] = o["max"]
        if "min" in o:
            d["min"] = o["min"]
    elif ptype == "piechart":
        p["options"] = {"pieType": "donut", "reduceOptions": {"calcs": ["lastNotNull"], "values": False, "fields": ""},
                        "legend": {"showLegend": True, "displayMode": "table", "placement": "right", "values": ["value", "percent"]},
                        "displayLabels": ["percent"], "tooltip": {"mode": "single"}}
        d["color"] = {"mode": "palette-classic"}
    elif ptype == "timeseries":
        bars = o.get("bars", False)
        d["custom"] = {"drawStyle": "bars" if bars else "line", "lineWidth": 2, "fillOpacity": 85 if bars else 0,
                       "showPoints": "never" if bars else "always", "pointSize": 5, "spanNulls": True,
                       "stacking": {"mode": "normal" if o.get("stacked") else "none", "group": "A"},
                       "axisSoftMin": o.get("soft_min", 0), "barAlignment": 0,
                       "thresholdsStyle": {"mode": "line+area" if o.get("threshold_line") else "off"}}
        d["color"] = {"mode": "palette-classic"} if not o.get("colors") else d["color"]
        p["options"] = {"legend": {"showLegend": True, "displayMode": "list", "placement": "bottom"},
                        "tooltip": {"mode": "multi", "sort": "desc"}}
    elif ptype == "table":
        p["options"] = {"showHeader": True, "cellHeight": "sm", "footer": {"show": False}}
        d["custom"] = {"align": "auto", "cellOptions": {"type": "auto"}}
    return p


def layout(panels):
    """Place panels left-to-right on Grafana's 24-column grid."""
    out, x, y, row_h = [], 0, 0, 0
    for i, (title, ptype, sql, w, h, o) in enumerate(panels, start=1):
        if x + w > 24:
            x, y, row_h = 0, y + row_h, 0
        out.append(panel(i, title, ptype, sql, w, h, x, y, **o))
        x, row_h = x + w, max(row_h, h)
    return out


# ------------------------------------------------------------------ BI 1: channels
CH = """sum(net_sales_usd) FILTER (WHERE channel_group = 'Retail') AS "Retail",
        sum(net_sales_usd) FILTER (WHERE channel_group = 'Hospital') AS "Hospital",
        sum(net_sales_usd) FILTER (WHERE channel_group = 'E-commerce') AS "E-commerce\""""
LATEST = f"""WITH m AS (SELECT month_date, sum(net_sales_usd) r FROM bi.sales_monthly WHERE {S_FILTER} GROUP BY 1),
             l AS (SELECT max(month_date) d FROM m)"""
BI1 = [
    ("Net revenue (USD)", "stat", f"SELECT sum(net_sales_usd) AS revenue FROM bi.sales_monthly WHERE {S_FILTER}",
     4, 4, dict(unit="currencyUSD", decimals=0)),
    ("Gross margin (USD)", "stat", f"SELECT sum(gross_margin_usd) AS margin FROM bi.sales_monthly WHERE {S_FILTER}",
     4, 4, dict(unit="currencyUSD", decimals=0, color=GREEN)),
    ("Gross margin %", "stat",
     f"SELECT 100 * sum(gross_margin_usd) / nullif(sum(net_sales_usd), 0) AS margin_pct FROM bi.sales_monthly WHERE {S_FILTER}",
     4, 4, dict(unit="percent", decimals=1, color=GREEN)),
    ("Packs sold", "stat", f"SELECT sum(qty_packs) AS packs FROM bi.sales_monthly WHERE {S_FILTER}", 4, 4, dict(decimals=0)),
    ("Latest month vs same month last year", "stat",
     f"""{LATEST} SELECT 100 * ((SELECT r FROM m WHERE month_date = (SELECT d FROM l))
                 / nullif((SELECT r FROM m WHERE month_date = (SELECT d FROM l) - interval '1 year'), 0) - 1) AS yoy_pct""",
     4, 4, dict(unit="percent", decimals=1, thresholds=[{"color": RED, "value": None}, {"color": GREEN, "value": 0}],
                desc="Revenue of the newest month in the selected time range compared with the same month one year earlier.")),
    ("Data as of", "stat", DATA_AS_OF, 4, 4, dict(color="#5a5a5a", fields="/^data_as_of$/",
                                                 desc="Newest sales month published to the BI layer, and which refresh published it.")),
    ("Revenue share by channel", "piechart", f"SELECT {CH} FROM bi.sales_monthly WHERE {S_FILTER}", 8, 10,
     dict(unit="currencyUSD", decimals=0, colors=CHANNEL_COLORS)),
    ("Gross margin % by channel", "barchart",
     f"""SELECT channel_group AS channel, round(100 * sum(gross_margin_usd) / nullif(sum(net_sales_usd), 0), 2) AS "Gross margin %"
         FROM bi.sales_monthly WHERE {S_FILTER} GROUP BY 1 ORDER BY 1""",
     6, 10, dict(unit="percent", decimals=1, legend=False, show_value="always", color=GREEN, max=30,
                 desc="Margin = (net sales - cost of goods sold) / net sales.")),
    ("Channel scorecard", "table",
     f"""SELECT channel_group AS "Channel", round(sum(net_sales_usd)) AS "Net revenue (USD)",
                round(100 * sum(net_sales_usd) / sum(sum(net_sales_usd)) OVER (), 1) AS "Revenue share %",
                round(sum(gross_margin_usd)) AS "Gross margin (USD)",
                round(100 * sum(gross_margin_usd) / nullif(sum(net_sales_usd), 0), 1) AS "Margin %",
                sum(qty_packs) AS "Packs", round(sum(net_sales_usd) / nullif(sum(qty_packs), 0), 2) AS "Revenue per pack",
                round(100.0 * sum(returned_packs) / nullif(sum(qty_packs), 0), 2) AS "Return rate %"
         FROM bi.sales_monthly WHERE {S_FILTER} GROUP BY 1 ORDER BY 2 DESC""", 10, 10, {}),
    ("Monthly net revenue by channel", "timeseries",
     f"""SELECT month_date AS time, channel_group AS metric, sum(net_sales_usd) AS value
         FROM bi.sales_monthly WHERE {S_FILTER} GROUP BY 1, 2 ORDER BY 1""",
     24, 9, dict(format="time_series", unit="currencyUSD", bars=True, stacked=True, colors=CHANNEL_COLORS)),
    ("Net revenue by disease category and channel", "barchart",
     f"""SELECT disease_category AS category, {CH} FROM bi.sales_monthly WHERE {S_FILTER} GROUP BY 1 ORDER BY sum(net_sales_usd) DESC""",
     16, 10, dict(unit="currencyUSD", orientation="horizontal", stacking="normal", colors=CHANNEL_COLORS, show_value="never")),
    ("Refresh history (BI layer)", "table",
     """SELECT refresh_id AS "Refresh", to_char(published_at AT TIME ZONE 'Asia/Karachi', 'DD Mon HH24:MI') AS "Published (PKT)",
               to_char(sales_to, 'Mon YYYY') AS "Sales up to", fact_sales_rows AS "Sales facts", fact_demand_rows AS "Demand facts"
        FROM bi.refresh_status ORDER BY published_at DESC LIMIT 10""", 8, 10,
     dict(desc="Each row is one refresh of the mart. New rows here prove the dashboards were refreshed with new data.")),
]

# ------------------------------------------------------------------ BI 2: hospital demand
BI2 = [
    ("Forecast packs", "stat", f"SELECT sum(forecast_packs) AS forecast FROM bi.demand_monthly WHERE {D_FILTER}", 4, 4, dict(decimals=0)),
    ("Actual consumption (packs)", "stat", f"SELECT sum(consumed_packs) AS consumed FROM bi.demand_monthly WHERE {D_FILTER}",
     4, 4, dict(decimals=0, color=ORANGE)),
    ("Actual / forecast ratio", "stat",
     f"SELECT sum(consumed_packs)::numeric / nullif(sum(forecast_packs), 0) AS ratio FROM bi.demand_monthly WHERE {D_FILTER}",
     4, 4, dict(decimals=3, thresholds=[{"color": YELLOW, "value": None}, {"color": GREEN, "value": 0.98}, {"color": YELLOW, "value": 1.02}],
                desc="Above 1 = hospitals used more than forecast (under-forecast). Green band = within 2%.")),
    ("Unfulfilled demand (packs)", "stat", f"SELECT sum(unfulfilled_packs) AS unfulfilled FROM bi.demand_monthly WHERE {D_FILTER}",
     4, 4, dict(decimals=0, color=RED)),
    ("Stockout days", "stat", f"SELECT sum(stockout_days) AS stockout_days FROM bi.demand_monthly WHERE {D_FILTER}",
     4, 4, dict(decimals=0, color=RED)),
    ("Data as of", "stat", DATA_AS_OF, 4, 4, dict(color="#5a5a5a", fields="/^data_as_of$/")),
    ("Monthly forecast vs actual consumption", "timeseries",
     f"""SELECT month_date AS time, sum(forecast_packs) AS "Forecast", sum(consumed_packs) AS "Actual consumption"
         FROM bi.demand_monthly WHERE {D_FILTER} GROUP BY 1 ORDER BY 1""",
     14, 9, dict(format="time_series", colors={"Forecast": BLUE, "Actual consumption": ORANGE})),
    ("Monthly actual / forecast ratio", "timeseries",
     f"""SELECT month_date AS time, sum(consumed_packs)::numeric / nullif(sum(forecast_packs), 0) AS "Actual / forecast"
         FROM bi.demand_monthly WHERE {D_FILTER} GROUP BY 1 ORDER BY 1""",
     10, 9, dict(format="time_series", decimals=3, soft_min=0.95, colors={"Actual / forecast": ORANGE},
                 desc="1.00 = perfect forecast.")),
    ("Most under-forecast therapeutic classes (actual / forecast)", "barchart",
     f"""SELECT therapeutic_class AS class, round(sum(consumed_packs)::numeric / nullif(sum(forecast_packs), 0), 4) AS "Actual / forecast"
         FROM bi.demand_monthly WHERE {D_FILTER} GROUP BY 1 ORDER BY 2 DESC LIMIT 12""",
     12, 11, dict(orientation="horizontal", decimals=3, min=0.95, legend=False, show_value="always", color=ORANGE)),
    ("Unfulfilled demand by hospital", "barchart",
     f"""SELECT hospital_name AS hospital, sum(unfulfilled_packs) AS "Unfulfilled packs"
         FROM bi.demand_monthly WHERE {D_FILTER} GROUP BY 1 ORDER BY 2 DESC""",
     12, 11, dict(orientation="horizontal", legend=False, show_value="always", color=RED)),
    ("Hospital scorecard", "table",
     f"""SELECT hospital_name AS "Hospital", max(bed_size_band) AS "Size", sum(forecast_packs) AS "Forecast",
                sum(consumed_packs) AS "Consumed",
                round(sum(consumed_packs)::numeric / nullif(sum(forecast_packs), 0), 3) AS "Actual / forecast",
                sum(unfulfilled_packs) AS "Unfulfilled", sum(stockout_days) AS "Stockout days",
                round(avg(avg_service_level_pct), 2) AS "Avg service level %"
         FROM bi.demand_monthly WHERE {D_FILTER} GROUP BY 1 ORDER BY "Unfulfilled" DESC""", 24, 9, {}),
]

# ------------------------------------------------------------------ BI 3: movers
MED = ("generic_name || CASE WHEN cold_chain_flag = 'Y' THEN ' [cold chain]' ELSE '' END "
       "|| '  (' || therapeutic_class || ')' AS medicine")
MOVE = f"FROM bi.sales_monthly WHERE {M_FILTER} GROUP BY 1"
BI3 = [
    ("Medicines in selection", "stat", f"SELECT count(DISTINCT medicine_id) AS medicines FROM bi.sales_monthly WHERE {M_FILTER}",
     4, 4, dict(decimals=0)),
    ("Packs sold", "stat", f"SELECT sum(qty_packs) AS packs FROM bi.sales_monthly WHERE {M_FILTER}", 4, 4, dict(decimals=0)),
    ("Cold-chain share of packs", "stat",
     f"""SELECT 100.0 * sum(qty_packs) FILTER (WHERE cold_chain_flag = 'Y') / nullif(sum(qty_packs), 0) AS pct
         FROM bi.sales_monthly WHERE {S_FILTER}""", 4, 4, dict(unit="percent", decimals=1, color=YELLOW,
                                                             desc="Ignores the cold-chain filter on purpose.")),
    ("Cold-chain share of revenue", "stat",
     f"""SELECT 100.0 * sum(net_sales_usd) FILTER (WHERE cold_chain_flag = 'Y') / nullif(sum(net_sales_usd), 0) AS pct
         FROM bi.sales_monthly WHERE {S_FILTER}""", 4, 4, dict(unit="percent", decimals=1, color=YELLOW,
                                                             desc="Ignores the cold-chain filter on purpose.")),
    ("Revenue per pack: cold chain vs other", "stat",
     f"""SELECT round(sum(net_sales_usd) FILTER (WHERE cold_chain_flag = 'Y') / nullif(sum(qty_packs) FILTER (WHERE cold_chain_flag = 'Y'), 0)
                  / nullif(sum(net_sales_usd) FILTER (WHERE cold_chain_flag = 'N') / nullif(sum(qty_packs) FILTER (WHERE cold_chain_flag = 'N'), 0), 0), 1)
                AS times FROM bi.sales_monthly WHERE {S_FILTER}""", 4, 4,
     dict(decimals=1, unit="x", color=YELLOW, desc="How many times more revenue one cold-chain pack brings than an average other pack.")),
    ("Data as of", "stat", DATA_AS_OF, 4, 4, dict(color="#5a5a5a", fields="/^data_as_of$/")),
    ("Top 10 fast-moving medicines (packs sold)", "barchart",
     f"""SELECT {MED}, sum(qty_packs) AS "Packs" {MOVE} ORDER BY 2 DESC LIMIT 10""",
     12, 11, dict(orientation="horizontal", legend=False, show_value="always", color=BLUE)),
    ("10 slowest-moving medicines (packs sold)", "barchart",
     f"""SELECT {MED}, sum(qty_packs) AS "Packs" {MOVE} ORDER BY 2 ASC LIMIT 10""",
     12, 11, dict(orientation="horizontal", legend=False, show_value="always", color=YELLOW,
                  desc="The three cold-chain medicines (insulins and semaglutide) are the slowest movers by packs.")),
    ("Monthly packs sold - cold-chain medicines", "timeseries",
     f"""SELECT month_date AS time, generic_name AS metric, sum(qty_packs) AS value FROM bi.sales_monthly
         WHERE $__timeFilter(month_date) AND channel_group IN ($channel) AND cold_chain_flag = 'Y' GROUP BY 1, 2 ORDER BY 1""",
     12, 9, dict(format="time_series", bars=False)),
    ("Fast vs slow by therapeutic class", "table",
     f"""WITH m AS (SELECT therapeutic_class, generic_name, sum(qty_packs) packs FROM bi.sales_monthly WHERE {M_FILTER} GROUP BY 1, 2)
         SELECT therapeutic_class AS "Therapeutic class", count(*) AS "Medicines", sum(packs) AS "Packs",
                (array_agg(generic_name ORDER BY packs DESC))[1] AS "Fastest", max(packs) AS "Fastest packs",
                (array_agg(generic_name ORDER BY packs ASC))[1] AS "Slowest", min(packs) AS "Slowest packs"
         FROM m GROUP BY 1 ORDER BY 3 DESC""", 12, 9, {}),
]

DASHBOARDS = {
    "bi_01_channel_revenue_margin": ("BI 1 | Channel Revenue & Gross Margin", BI1, ["channel", "tclass_s"]),
    "bi_02_hospital_forecast_vs_actual": ("BI 2 | Hospital Forecast vs Actual & Unfulfilled Demand", BI2, ["hospital", "tclass_d"]),
    "bi_03_fast_slow_movers": ("BI 3 | Fast vs Slow Movers & Cold-Chain Medicines", BI3, ["channel", "tclass_s", "cold_chain"]),
}


def build():
    OUT.mkdir(parents=True, exist_ok=True)
    for uid, (title, panels, var_keys) in DASHBOARDS.items():
        dash = {"uid": uid, "title": title, "tags": ["pharma", "phase1", "bi"], "timezone": "browser",
                "schemaVersion": 39, "version": 1, "editable": True, "refresh": "30s",
                "time": {"from": "2023-01-01T00:00:00.000Z", "to": "now"},
                "templating": {"list": [VARS[k] for k in var_keys]},
                "links": [{"title": "BI dashboards", "type": "dashboards", "tags": ["bi"], "asDropdown": True},
                          {"title": "Monitoring dashboards", "type": "dashboards", "tags": ["observability"], "asDropdown": True}],
                "panels": layout(panels)}
        (OUT / f"{uid}.json").write_text(json.dumps(dash, indent=2))
        print("wrote", uid)


if __name__ == "__main__":
    build()
