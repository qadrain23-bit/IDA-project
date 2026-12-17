"""Data oversampling layer.

Creates one new month of realistic data for each of the 7 source files, so the
pipeline can be refreshed and the dashboards can be seen changing.

Method (short version, full reasoning is in docs/Data_Generation_Report.pdf):
  * Volume  : rows per refresh = median monthly volume of the last 12 months
              (median, not mean, because some months - e.g. Jan 2025 sales -
              are big outliers).
  * Content : "time-shifted bootstrap". Real rows from the last 12 months are
              sampled and moved into the new month. All dates inside a row are
              moved by the same number of days, so gaps such as
              order->delivery stay realistic. Expiry dates are NOT moved,
              because expiry belongs to the physical batch.
  * Keys    : every new row gets a new primary key that continues the
              existing sequence (SALE-000500001, ...).
  * Fix-ups : money and stock columns are recomputed so totals stay correct
              (net = gross - discount, closing = opening + received - ...).
  * Master  : the full 63-SKU master is re-sent with a few price changes, so
              the warehouse can show Slowly Changing Dimension (Type 2) history.
  * IoT     : sensor logs are generated to match the new shipments and zones
              (see gen_iot) and go to the EET micro-batch feed, not the landing folder.
  * Noise   : a small share of deliberately broken rows (price <= 0, missing
              MedicineID, impossible dates) is added so the validation step has
              something real to catch.
"""
from __future__ import annotations

import argparse
import json
import re
from datetime import date

import numpy as np
import pandas as pd

from .config import DATA_DIR, IOT_FEED_DIR, LANDING_DIR, SOURCE_DIR, SOURCES, STREAM_DIR

GENERATED_DIR = DATA_DIR / "generated"     # history of everything generated
STATS_FILE = GENERATED_DIR / "generation_stats.json"

SALES_BAD_ROW_SHARE = 0.004      # 0.4 % malformed sales events
HOSPITAL_BAD_ROW_SHARE = 0.003   # 0.3 % malformed hospital rows
OTHER_BAD_ROW_SHARE = 0.002


# --------------------------------------------------------------------------- helpers
def _read(path) -> pd.DataFrame:
    return pd.read_csv(path, dtype=str, keep_default_na=False, na_values=[""])


def _history(key: str) -> pd.DataFrame:
    """Original file + every month generated so far (newest data matters)."""
    fname = SOURCES[key][0]
    frames = [_read(SOURCE_DIR / fname)]
    for p in sorted(GENERATED_DIR.glob(f"{fname[:-4]}__r*.csv")):
        frames.append(_read(p))
    return pd.concat(frames, ignore_index=True)


def _date_columns(df: pd.DataFrame) -> list[str]:
    cols = []
    for c in df.columns:
        if "Expiry" in c:
            continue
        if c.endswith("Date") or c.endswith("Month") or c.endswith("TimestampUTC"):
            cols.append(c)
    return cols


def _next_ids(series: pd.Series, n: int) -> list[str]:
    """Continue an ID sequence such as SALE-000500000 -> SALE-000500001."""
    s = series.dropna().astype(str)
    m = s.str.extract(r"^(.*?)(\d+)$")
    nums = m[1].astype(int)
    idx = nums.idxmax()
    prefix, width, start = m.loc[idx, 0], len(m.loc[idx, 1]), nums.max() + 1
    return [f"{prefix}{str(i).zfill(width)}" for i in range(start, start + n)]


def _shift_into_month(df: pd.DataFrame, anchor: str, target: date, rng) -> pd.DataFrame:
    """Move each row so its anchor date lands in the target month (same day-of-month)."""
    df = df.copy()
    anchor_dt = pd.to_datetime(df[anchor].str[:10], errors="coerce")
    days_in_month = pd.Period(target, "M").days_in_month
    day = anchor_dt.dt.day.clip(upper=days_in_month)
    new_anchor = pd.to_datetime(
        dict(year=[target.year] * len(df), month=[target.month] * len(df), day=day.values)
    )
    delta = (new_anchor.values - anchor_dt.dt.normalize().values)
    delta = pd.to_timedelta(delta)
    for c in _date_columns(df):
        is_ts = df[c].str.contains("T", na=False).any()
        dt = pd.to_datetime(df[c], errors="coerce", utc=is_ts)
        shifted = dt + delta.values
        if is_ts:
            df[c] = shifted.dt.strftime("%Y-%m-%dT%H:%M:%SZ")
        else:
            df[c] = shifted.dt.strftime("%Y-%m-%d")
        df.loc[dt.isna(), c] = np.nan
    return df


def _monthly_volume(df: pd.DataFrame, anchor: str) -> tuple[int, pd.DataFrame]:
    """Median rows per month over the last 12 months + the 12-month row pool."""
    months = pd.to_datetime(df[anchor].str[:10], errors="coerce").dt.to_period("M")
    last = months.max()
    recent_mask = months > (last - 12)
    counts = months[recent_mask].value_counts()
    return int(counts.median()), df[recent_mask]


def _inject_bad_rows(df: pd.DataFrame, share: float, rng, rules: list) -> tuple[pd.DataFrame, int]:
    n_bad = int(round(len(df) * share))
    if n_bad == 0:
        return df, 0
    idx = rng.choice(df.index, size=n_bad, replace=False)
    for i, row_idx in enumerate(idx):
        col, value = rules[i % len(rules)]
        df.loc[row_idx, col] = value
    return df, n_bad


def _num(df, cols):
    for c in cols:
        df[c] = pd.to_numeric(df[c], errors="coerce")
    return df


# --------------------------------------------------------------------------- domains
def gen_master(target: date, refresh_id: int, rng) -> tuple[pd.DataFrame, dict]:
    hist = _history("master")
    latest = hist.sort_values("EffectiveFromDate").groupby("MedicineID").tail(1).copy()
    latest = latest.sort_values("MedicineID").reset_index(drop=True)
    changed = rng.choice(latest.index, size=4, replace=False)
    _num(latest, ["WholesalePriceUSD", "RecommendedRetailPriceUSD", "UnitManufacturingCostUSD"])
    for i in changed[:3]:  # price increase -> SCD Type 2 new version
        latest.loc[i, "RecommendedRetailPriceUSD"] = round(latest.loc[i, "RecommendedRetailPriceUSD"] * 1.05, 2)
        latest.loc[i, "WholesalePriceUSD"] = round(latest.loc[i, "WholesalePriceUSD"] * 1.04, 2)
    latest.loc[changed[3], "SafetyStockDays"] = str(int(latest.loc[changed[3], "SafetyStockDays"]) + 7)
    latest.loc[changed, "EffectiveFromDate"] = target.isoformat()
    info = {"changed_medicines": latest.loc[changed, "MedicineID"].tolist()}
    return latest, info


def gen_sales(target: date, refresh_id: int, rng, master: pd.DataFrame) -> tuple[pd.DataFrame, dict]:
    hist = _history("sales")
    n, pool = _monthly_volume(hist, "SalesDate")
    month_end = pd.Timestamp(target) + pd.offsets.MonthEnd(0)
    # only sell from lots that will still have >= 30 days of shelf life
    pool = pool[pd.to_datetime(pool["BatchExpiryDate"]) > month_end + pd.Timedelta(days=30)]
    df = pool.sample(n=n, replace=len(pool) < n, random_state=int(rng.integers(1e9))).reset_index(drop=True)
    df = _shift_into_month(df, "SalesDate", target, rng)
    df["SalesTransactionID"] = _next_ids(hist["SalesTransactionID"], n)
    has_rx = df["PrescriptionID"].notna()
    df.loc[has_rx, "PrescriptionID"] = _next_ids(hist["PrescriptionID"], int(has_rx.sum()))
    # one new replenishment delivery per old delivery id (keeps delivery ids consistent)
    old = df["PharmacyDeliveryID"].unique()
    new_ids = _next_ids(hist["PharmacyDeliveryID"], len(old))
    dmap = dict(zip(old, new_ids))
    df["PharmacyDeliveryID"] = df["PharmacyDeliveryID"].map(dmap)
    df["PharmacyOrderID"] = df["PharmacyDeliveryID"].str.replace("PHD-", "PHO-", regex=False)
    # prices follow the latest master (so SCD price changes show up in sales)
    price = master.set_index("MedicineID")["RecommendedRetailPriceUSD"].astype(float)
    _num(df, ["QuantitySoldPacks", "GrossSalesAmountUSD", "DiscountAmountUSD", "SalesTaxUSD",
              "CostOfGoodsSoldUSD", "NetSalesAmountUSD", "ReturnedQuantityPacks"])
    disc_ratio = (df["DiscountAmountUSD"] / df["GrossSalesAmountUSD"]).fillna(0)
    tax_ratio = (df["SalesTaxUSD"] / df["NetSalesAmountUSD"]).fillna(0)
    unit_cost = df["CostOfGoodsSoldUSD"] / df["QuantitySoldPacks"]
    df["UnitRetailPriceUSD"] = df["MedicineID"].map(price).round(2)
    df["GrossSalesAmountUSD"] = (df["QuantitySoldPacks"] * df["UnitRetailPriceUSD"]).round(2)
    df["DiscountAmountUSD"] = (df["GrossSalesAmountUSD"] * disc_ratio).round(2)
    df["NetSalesAmountUSD"] = (df["GrossSalesAmountUSD"] - df["DiscountAmountUSD"]).round(2)
    df["SalesTaxUSD"] = (df["NetSalesAmountUSD"] * tax_ratio).round(2)
    df["CostOfGoodsSoldUSD"] = (df["QuantitySoldPacks"] * unit_cost).round(2)
    df["GrossMarginUSD"] = (df["NetSalesAmountUSD"] - df["CostOfGoodsSoldUSD"]).round(2)
    df["DaysToExpiryAtSale"] = (pd.to_datetime(df["BatchExpiryDate"]) - pd.to_datetime(df["SalesDate"])).dt.days
    df = df.sort_values("SalesTimestampUTC").reset_index(drop=True)
    df, bad = _inject_bad_rows(df, SALES_BAD_ROW_SHARE, rng, [
        ("UnitRetailPriceUSD", 0), ("MedicineID", np.nan), ("SalesDate", "2026-13-45"),
        ("UnitRetailPriceUSD", -3.5)])
    return df, {"rows": n, "malformed_injected": bad}


def gen_hospital(target: date, refresh_id: int, rng) -> tuple[pd.DataFrame, dict]:
    hist = _history("hospital")
    hist["DemandMonth"] = hist["DemandMonth"].str[:10]
    last_month = hist["DemandMonth"].max()
    prev = hist[hist["DemandMonth"] == last_month].set_index(["HospitalID", "MedicineID"])
    ly = (pd.Timestamp(target) - pd.DateOffset(years=1)).strftime("%Y-%m-%d")
    base = hist[hist["DemandMonth"] == ly]
    if base.empty:
        base = hist[hist["DemandMonth"] == last_month]
    df = base.copy().reset_index(drop=True)
    qty = ["EstimatedDiseaseCases", "DiseaseRelatedAdmissions", "OutpatientEncounters", "ForecastDemandPacks",
           "RequestedQuantityPacks", "ApprovedQuantityPacks", "ReceivedQuantityPacks",
           "EmergencyRequestQuantityPacks", "DispensedQuantityPacks", "ConsumedQuantityPacks"]
    _num(df, qty + ["WastageQuantityPacks", "UnfulfilledDemandPacks", "StockoutDays"])
    growth = rng.normal(1.04, 0.07, size=len(df)).clip(0.8, 1.3)  # ~4 % year-on-year growth
    for c in qty:
        df[c] = (df[c] * growth).round().astype(int)
    key = list(zip(df["HospitalID"], df["MedicineID"]))
    df["OpeningStockPacks"] = [int(prev.loc[k, "ClosingStockPacks"]) if k in prev.index else 0 for k in key]
    avail = df["OpeningStockPacks"] + df["ReceivedQuantityPacks"] - df["WastageQuantityPacks"]
    short = (df["DispensedQuantityPacks"] - avail).clip(lower=0)
    df["DispensedQuantityPacks"] = df["DispensedQuantityPacks"] - short
    df["ConsumedQuantityPacks"] = df[["ConsumedQuantityPacks", "DispensedQuantityPacks"]].min(axis=1)
    df["UnfulfilledDemandPacks"] = np.where(short > 0, short, (df["UnfulfilledDemandPacks"] * growth).round()).astype(int)
    df["StockoutDays"] = np.where(short > 0, rng.integers(1, 6, len(df)), df["StockoutDays"]).astype(int)
    df["ClosingStockPacks"] = (avail - df["DispensedQuantityPacks"]).astype(int)
    tot = df["DispensedQuantityPacks"] + df["UnfulfilledDemandPacks"]
    df["ServiceLevelPct"] = np.where(tot > 0, (df["DispensedQuantityPacks"] / tot * 100).round(2), 100.0)
    df["MedicationRequestStatus"] = np.where(df["UnfulfilledDemandPacks"] > 0, "Partially fulfilled", "Completed")
    df["DemandMonth"] = target.isoformat()
    df["HospitalDemandRecordID"] = _next_ids(hist["HospitalDemandRecordID"], len(df))
    df, bad = _inject_bad_rows(df, HOSPITAL_BAD_ROW_SHARE, rng, [
        ("MedicineID", np.nan), ("ForecastDemandPacks", -50), ("DemandMonth", "2026-02-30")])
    return df, {"rows": len(df), "malformed_injected": bad}


def gen_generic(key: str, target: date, refresh_id: int, rng) -> tuple[pd.DataFrame, dict]:
    """Time-shifted bootstrap for manufacturing, deliveries, warehouse snapshots and IoT."""
    fname, _tbl, pk, anchor = SOURCES[key]
    hist = _history(key)
    n, pool = _monthly_volume(hist, anchor)
    df = pool.sample(n=n, replace=len(pool) < n, random_state=int(rng.integers(1e9))).reset_index(drop=True)
    df = _shift_into_month(df, anchor, target, rng)
    df[pk[0]] = _next_ids(hist[pk[0]], n)
    if key == "manufacturing":
        df["ProductionBatchID"] = [f"B{target:%y}-{p}-R{refresh_id}{i:05d}" for i, p in enumerate(df["PlantID"])]
        df["ExpiryDate"] = (pd.to_datetime(df["ActualCompletionDate"]) + pd.DateOffset(months=24)).dt.strftime("%Y-%m-%d")
    if key == "warehouse":
        df["DaysToExpiry"] = (pd.to_datetime(df["BatchExpiryDate"]) - pd.to_datetime(df["SnapshotDate"])).dt.days
    if key == "iot":
        df = df.sort_values("EventTimestampUTC").reset_index(drop=True)
    df, bad = _inject_bad_rows(df, OTHER_BAD_ROW_SHARE, rng, [(pk[0], np.nan)])
    return df, {"rows": n, "malformed_injected": bad}


def gen_delivery(target: date, refresh_id: int, rng, mfg: pd.DataFrame, master: pd.DataFrame) -> tuple[pd.DataFrame, dict]:
    """New shipment lines: time-shifted bootstrap, but lines of one old shipment stay one shipment and,
    where a batch of the same medicine was produced in this refresh, the line ships that new batch."""
    hist = _history("delivery")
    n, pool = _monthly_volume(hist, "DispatchDate")
    df = pool.sample(n=n, replace=len(pool) < n, random_state=int(rng.integers(1e9))).reset_index(drop=True)
    df = _shift_into_month(df, "DispatchDate", target, rng)
    old = df["ShipmentID"].tolist()
    new_ids = dict(zip(dict.fromkeys(old), _next_ids(hist["ShipmentID"], len(set(old)))))
    df["ShipmentID"] = [new_ids[o] for o in old]
    df["ShipmentLineNumber"] = df.groupby("ShipmentID").cumcount() + 1
    sscc = dict(zip(new_ids.values(), _next_ids(hist["SSCC18"], len(new_ids))))
    df["SSCC18"] = df["ShipmentID"].map(sscc)
    seal = dict(zip(new_ids.values(), _next_ids(hist["SealNumber"], len(new_ids))))
    df["SealNumber"] = df["ShipmentID"].map(seal)
    new_batches = mfg.dropna(subset=["MedicineID", "ManufacturingOrderID"]).groupby("MedicineID")
    linked = 0
    for i, med in df["MedicineID"].items():
        if med in new_batches.groups:
            b = new_batches.get_group(med).sample(1, random_state=int(rng.integers(1e9))).iloc[0]
            df.loc[i, ["ManufacturingOrderID", "ProductionBatchID", "OriginPlantID"]] = \
                [b["ManufacturingOrderID"], b["ProductionBatchID"], b["PlantID"]]
            linked += 1
    df = df.sort_values(["DispatchDate", "ShipmentID", "ShipmentLineNumber"]).reset_index(drop=True)
    df, bad = _inject_bad_rows(df, OTHER_BAD_ROW_SHARE, rng, [("ShipmentID", np.nan)])
    return df, {"rows": n, "linked_to_new_batches": linked, "malformed_injected": bad}


def gen_warehouse(target: date, refresh_id: int, rng, deliveries: pd.DataFrame, master: pd.DataFrame) -> tuple[pd.DataFrame, dict]:
    """Daily lot snapshots for the new month by ROLLING FORWARD the stock of every open lot.

    Unlike a bootstrap, quantities stay consistent: opening = yesterday's closing, demand per
    warehouse x medicine = its average daily outflow over the last 90 days, demand is picked from
    the lot that expires first (FEFO) except in ~3.5% of picks (the source's FEFO miss rate), lots
    expire on their expiry date, and every new shipment line becomes a new lot on its delivery day.
    """
    hist = _history("warehouse")
    for c in ("ClosingQuantityPacks", "ShippedQuantityPacks", "AllocatedBinCapacityPacks", "WarehouseTotalCapacityPacks"):
        hist[c] = pd.to_numeric(hist[c], errors="coerce")
    hist = hist.dropna(subset=["InventorySnapshotID", "WarehouseLotID"])
    hist["SnapshotDate"] = pd.to_datetime(hist["SnapshotDate"], errors="coerce")
    last_day = hist["SnapshotDate"].max()
    last = hist[hist["SnapshotDate"] == last_day]
    lots = last[last["ClosingQuantityPacks"] > 0].copy()          # open lots carried into the new month
    recent = hist[hist["SnapshotDate"] > last_day - pd.Timedelta(days=90)]
    demand = (recent.groupby(["WarehouseID", "MedicineID"])["ShippedQuantityPacks"].sum() / 90).to_dict()
    wh_info = hist.sort_values("SnapshotDate").groupby("WarehouseID").last()[["WarehouseGLN", "WarehouseName", "WarehouseTotalCapacityPacks"]]
    zones = hist.groupby(["WarehouseID", "StorageCondition"])["StorageZoneID"].agg(lambda z: sorted(set(z)))
    shelf = master.set_index("MedicineID")["ShelfLifeMonths"].astype(int).to_dict()
    cold = master.set_index("MedicineID")["ColdChainFlag"].to_dict()
    gtin = master.set_index("MedicineID")["GTIN14"].to_dict()

    # new lots from this month's deliveries
    dv = deliveries.dropna(subset=["ShipmentID", "MedicineID"]).copy()
    dv["ActualDeliveryDate"] = pd.to_datetime(dv["ActualDeliveryDate"], errors="coerce")
    next_lot = _next_ids(hist["WarehouseLotID"], len(dv))
    arrivals = {}
    for k, (_, d) in enumerate(dv.iterrows()):
        cond = "2-8 C" if cold.get(d["MedicineID"]) == "Y" else "15-25 C"
        zl = zones.get((d["DestinationWarehouseID"], cond)) or zones.get((d["DestinationWarehouseID"], "15-25 C"))
        expiry = d["ActualDeliveryDate"] + pd.DateOffset(months=shelf.get(d["MedicineID"], 24)) - pd.Timedelta(days=60)
        arrivals.setdefault(d["ActualDeliveryDate"].normalize(), []).append({
            "WarehouseLotID": next_lot[k], "InboundShipmentID": d["ShipmentID"],
            "InboundShipmentLineNumber": str(d["ShipmentLineNumber"]), "ProductionBatchID": d["ProductionBatchID"],
            "MedicineID": d["MedicineID"], "WarehouseID": d["DestinationWarehouseID"],
            "StorageZoneID": zl[int(rng.integers(len(zl)))], "StorageCondition": cond,
            "BatchExpiryDate": expiry.strftime("%Y-%m-%d"), "qty": int(pd.to_numeric(d["ReceivedQuantityPacks"], errors="coerce") or 0),
            "AllocatedBinCapacityPacks": int(pd.to_numeric(d["ReceivedQuantityPacks"], errors="coerce") * 1.15 // 100 * 100 + 100)})

    state = {r["WarehouseLotID"]: {**{c: r[c] for c in ("InboundShipmentID", "InboundShipmentLineNumber", "ProductionBatchID",
                                                          "MedicineID", "WarehouseID", "StorageZoneID", "StorageCondition",
                                                          "BatchExpiryDate")},
                                    "closing": int(r["ClosingQuantityPacks"]), "bin": int(r["AllocatedBinCapacityPacks"]),
                                    "age": 99} for _, r in lots.iterrows()}
    out = []
    days = pd.date_range(pd.Timestamp(target), pd.Timestamp(target) + pd.offsets.MonthEnd(0), freq="D")
    fefo_miss = 0
    for day in days:
        for a in arrivals.get(day, []):
            state[a["WarehouseLotID"]] = {**{k: v for k, v in a.items() if k not in ("qty", "AllocatedBinCapacityPacks")},
                                          "closing": 0, "bin": a["AllocatedBinCapacityPacks"], "age": 0, "arriving": a["qty"]}
        by_pair = {}
        for lot_id, st in state.items():
            by_pair.setdefault((st["WarehouseID"], st["MedicineID"]), []).append(lot_id)
        rows_today = {}
        for (wh, med), lot_ids in by_pair.items():
            lot_ids.sort(key=lambda l: state[l]["BatchExpiryDate"])
            need = int(round(demand.get((wh, med), 0) * rng.uniform(0.6, 1.4)))
            pickable = [l for l in lot_ids if state[l]["age"] >= 2 and state[l]["BatchExpiryDate"] > day.strftime("%Y-%m-%d")
                        and state[l]["closing"] > 0]
            order = pickable
            miss = len(pickable) > 1 and rng.random() < 0.035
            if miss:                                     # picker takes a later-expiring lot first
                order = pickable[1:] + pickable[:1]
                fefo_miss += 1
            picked = {}
            for l in order:
                take = min(need, state[l]["closing"])
                if take > 0:
                    picked[l] = take
                    need -= take
            for l in lot_ids:
                rows_today[l] = (picked.get(l, 0), miss and l in picked and l != pickable[0])
        for lot_id, (ship, fefo_n) in rows_today.items():
            st = state[lot_id]
            opening = st["closing"]
            received = st.pop("arriving", 0)
            expired_now = st["BatchExpiryDate"] <= day.strftime("%Y-%m-%d") and opening > 0
            damaged = int(rng.random() < 0.01) * min(opening, int(rng.integers(1, 15)))
            expired = opening - damaged if expired_now else 0
            ship = 0 if expired_now else min(ship, opening - damaged)
            closing = opening + received - ship - damaged - expired
            quarantine = closing if st["age"] < 2 else 0
            reserved = int(min(closing - quarantine, round(ship * rng.uniform(0, 0.3))))
            dte = (pd.Timestamp(st["BatchExpiryDate"]) - day).days
            status = ("Expired" if expired_now else "Quarantined" if quarantine else "Depleted" if closing == 0
                      else "Near expiry" if dte <= 180 else "Available")
            out.append({
                "SnapshotDate": day.strftime("%Y-%m-%d"), "WarehouseLotID": lot_id,
                "InboundShipmentID": st["InboundShipmentID"], "InboundShipmentLineNumber": st["InboundShipmentLineNumber"],
                "ProductionBatchID": st["ProductionBatchID"], "MedicineID": st["MedicineID"], "GTIN14": gtin.get(st["MedicineID"]),
                "WarehouseID": st["WarehouseID"], "WarehouseGLN": wh_info.loc[st["WarehouseID"], "WarehouseGLN"],
                "WarehouseName": wh_info.loc[st["WarehouseID"], "WarehouseName"], "StorageZoneID": st["StorageZoneID"],
                "StorageCondition": st["StorageCondition"], "BatchExpiryDate": st["BatchExpiryDate"], "DaysToExpiry": dte,
                "InventoryStatus": status, "OpeningQuantityPacks": opening, "ReceivedQuantityPacks": received,
                "PutawayQuantityPacks": received, "QuarantineQuantityPacks": quarantine,
                "AvailableQuantityPacks": closing - quarantine - reserved, "ReservedQuantityPacks": reserved,
                "PickedQuantityPacks": ship, "ShippedQuantityPacks": ship, "TransferInQuantityPacks": 0,
                "TransferOutQuantityPacks": 0, "DamagedQuantityPacks": damaged, "ExpiredQuantityPacks": expired,
                "AdjustmentQuantityPacks": 0, "ClosingQuantityPacks": closing, "StockoutFlag": "Y" if closing == 0 else "N",
                "NearExpiryFlag": "Y" if 0 < dte <= 180 else "N", "FEFOComplianceFlag": "N" if fefo_n else "Y",
                "CycleCountPerformedFlag": "N", "CycleCountVariancePacks": 0,
                "DockToStockHours": round(rng.uniform(4, 12), 1) if received else np.nan,
                "OrderPickingAccuracyPct": round(rng.uniform(98.5, 100), 2) if ship else np.nan,
                "AllocatedBinCapacityPacks": st["bin"], "WarehouseTotalCapacityPacks": int(wh_info.loc[st["WarehouseID"], "WarehouseTotalCapacityPacks"]),
                "WarehouseActivityStatus": ("Receive and putaway" if received else "Expiry disposal pending" if expired_now
                                            else "Storage monitoring" if quarantine else "Pick and dispatch"),
                "SourceSystem": "WMS_DAILY_SNAPSHOT"})
            st["closing"] = closing
            st["age"] += 1
        state = {k: v for k, v in state.items() if v["closing"] > 0}   # depleted / expired lots stop reporting
    df = pd.DataFrame(out)
    df.insert(0, "InventorySnapshotID", _next_ids(hist["InventorySnapshotID"], len(df)))
    df, bad = _inject_bad_rows(df, OTHER_BAD_ROW_SHARE, rng, [("InventorySnapshotID", np.nan)])
    return df, {"rows": len(df), "open_lots_carried": len(lots), "new_lots": len(dv), "fefo_misses": fefo_miss,
                "malformed_injected": bad}


SHOCK_LIMIT_G = 2.5              # source rule: a shipment reading with shock >= 2.5 g is a threshold breach


def gen_iot(target: date, refresh_id: int, rng, deliveries: pd.DataFrame, master: pd.DataFrame) -> tuple[pd.DataFrame, dict]:
    """IoT sensor logs for the new month that MATCH the rest of the generated data (Phase 3 / EET).

    * Warehouse zones: every zone logger keeps reporting every 3 hours. Each new day copies one real day
      of the same logger from the same calendar month of an earlier year (day blocks keep excursion
      episodes intact, so the breach rate follows the source).
    * Shipments: every new shipment of this refresh gets its own GPS/temperature logger, reading from
      dispatch to delivery at the cadence of a real shipment with the same route and transport mode
      (template), so in-transit telemetry can be traced to the new shipment lines and batches.
      Earlier shipments dispatched in the target month that have no readings yet also get them: the
      source IoT export stops on 31 Dec 2025, so the 30 source shipments dispatched in Jan 2026 have
      their telemetry arrive with the January feed (every source shipment up to Dec 2025 has a logger).
    * Limits on each reading come from the medicine master (strictest range of the medicines on board),
      breach flags are recomputed from them.
    """
    hist = _history("iot")
    hist = hist.dropna(subset=["SensorReadingID", "EventTimestampUTC"])
    hist["ts"] = pd.to_datetime(hist["EventTimestampUTC"], utc=True, errors="coerce")
    hist = hist.dropna(subset=["ts"])
    hist = hist[pd.to_numeric(hist["TemperatureC"], errors="coerce").notna()]     # skip earlier malformed rows
    cols = [c for c in _read(SOURCE_DIR / SOURCES["iot"][0]).columns]
    med = master.set_index("MedicineID")
    days = pd.date_range(pd.Timestamp(target, tz="UTC"), pd.Timestamp(target, tz="UTC") + pd.offsets.MonthEnd(0), freq="D")

    # ---- warehouse zones: day-block bootstrap per logger
    wz = hist[hist["AssetType"] == "WarehouseZone"].copy()
    wz["day"] = wz["ts"].dt.normalize()
    wz["mon"] = wz["ts"].dt.month
    last_seq = wz.groupby("DeviceID")["EventSequenceNumber"].apply(lambda s: pd.to_numeric(s, errors="coerce").max()).to_dict()
    zone_rows = []
    for dev, g in wz.groupby("DeviceID"):
        same_month = g[g["mon"] == target.month]
        pool_days = sorted(same_month["day"].unique()) or sorted(g["day"].unique())
        by_day = dict(tuple(same_month.groupby("day"))) if len(same_month) else dict(tuple(g.groupby("day")))
        seq = int(last_seq.get(dev, 0))
        for d in days:
            src_day = pool_days[int(rng.integers(len(pool_days)))]
            block = by_day[src_day].sort_values("ts").copy()
            block["ts"] = d + (block["ts"] - src_day)
            seq_vals = range(seq + 1, seq + 1 + len(block))
            seq += len(block)
            block["EventSequenceNumber"] = list(seq_vals)
            zone_rows.append(block)
    zones = pd.concat(zone_rows, ignore_index=True)

    # ---- shipments: one logger per new shipment, template = real shipment with the same route and mode
    sh_hist = hist[hist["AssetType"] == "Shipment"].copy()
    dv_hist = _history("delivery").dropna(subset=["ShipmentID"]).drop_duplicates("ShipmentID")
    sh_hist = sh_hist.merge(dv_hist[["ShipmentID", "OriginPlantID", "DestinationWarehouseID", "TransportMode",
                                     "ColdChainRequiredFlag"]], on="ShipmentID", how="inner")
    templates = {sid: g.sort_values("ts") for sid, g in sh_hist.groupby("ShipmentID")}
    tmeta = sh_hist.drop_duplicates("ShipmentID").set_index("ShipmentID")
    dv = deliveries.dropna(subset=["ShipmentID", "MedicineID"]).copy()
    # + earlier shipments dispatched in this month whose telemetry has not arrived yet
    seen = set(hist.loc[hist["AssetType"] == "Shipment", "ShipmentID"].dropna())
    month = pd.to_datetime(dv_hist["DispatchDate"], errors="coerce").dt.to_period("M") == pd.Period(target, "M")
    old_lines = _history("delivery").dropna(subset=["ShipmentID", "MedicineID"])
    late = old_lines[old_lines["ShipmentID"].isin(dv_hist.loc[month, "ShipmentID"]) & ~old_lines["ShipmentID"].isin(seen)
                     & ~old_lines["ShipmentID"].isin(dv["ShipmentID"])]
    dv = pd.concat([dv, late], ignore_index=True)
    ship_meta = dv.groupby("ShipmentID").agg(
        origin=("OriginPlantID", "first"), dest=("DestinationWarehouseID", "first"), mode=("TransportMode", "first"),
        cold=("ColdChainRequiredFlag", "max"), sscc=("SSCC18", "first"), dispatch=("DispatchDate", "first"),
        delivered=("ActualDeliveryDate", "first"),
        min_t=("MedicineID", lambda m: med.loc[m.dropna(), "StorageMinTempC"].astype(float).max()),
        max_t=("MedicineID", lambda m: med.loc[m.dropna(), "StorageMaxTempC"].astype(float).min()),
        max_h=("MedicineID", lambda m: med.loc[m.dropna(), "MaxHumidityPct"].astype(float).min()))
    next_dev = _next_ids(hist.loc[hist["AssetType"] == "Shipment", "DeviceID"], len(ship_meta))
    ship_rows = []
    for k, (sid, s) in enumerate(ship_meta.iterrows()):
        same_kind = tmeta["ColdChainRequiredFlag"] == s["cold"]           # never put an ambient profile on a cold load
        cand = tmeta[same_kind & (tmeta["OriginPlantID"] == s["origin"]) & (tmeta["DestinationWarehouseID"] == s["dest"])
                     & (tmeta["TransportMode"] == s["mode"])]
        if cand.empty:
            cand = tmeta[same_kind & (tmeta["TransportMode"] == s["mode"])]
        if cand.empty:
            cand = tmeta[same_kind]
        tpl = templates[cand.index[int(rng.integers(len(cand)))]]
        start = pd.Timestamp(s["dispatch"], tz="UTC")
        end = pd.Timestamp(s["delivered"], tz="UTC")
        step = tpl["ts"].diff().median()
        step = step if pd.notna(step) and step > pd.Timedelta(0) else pd.Timedelta(hours=1)
        stamps = pd.date_range(start, max(end, start), freq=step)
        block = tpl.iloc[np.arange(len(stamps)) % len(tpl)].copy()
        block["ts"] = stamps
        block["DeviceID"] = next_dev[k]
        block["ShipmentID"] = sid
        block["SSCC18"] = s["sscc"]
        block["EventSequenceNumber"] = range(1, len(block) + 1)
        block["StorageMinTempC"], block["StorageMaxTempC"], block["MaxHumidityPct"] = s["min_t"], s["max_t"], s["max_h"]
        ship_rows.append(block)
    ships = pd.concat(ship_rows, ignore_index=True) if ship_rows else zones.iloc[0:0]

    df = pd.concat([zones, ships], ignore_index=True).sort_values(["ts", "DeviceID"]).reset_index(drop=True)
    lat = pd.to_numeric(df["DataLatencySeconds"], errors="coerce").fillna(0)
    df["EventTimestampUTC"] = df["ts"].dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    df["IngestionTimestampUTC"] = (df["ts"] + pd.to_timedelta(lat, unit="s")).dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    # breach flags follow the (medicine-based) limits on the row
    t, h = pd.to_numeric(df["TemperatureC"], errors="coerce"), pd.to_numeric(df["RelativeHumidityPct"], errors="coerce")
    lo, hi = pd.to_numeric(df["StorageMinTempC"], errors="coerce"), pd.to_numeric(df["StorageMaxTempC"], errors="coerce")
    hmax = pd.to_numeric(df["MaxHumidityPct"], errors="coerce")
    shock = pd.to_numeric(df["ShockG"], errors="coerce")
    tb, hb = (t < lo) | (t > hi), h > hmax
    sb = (df["AssetType"] == "Shipment") & (shock >= SHOCK_LIMIT_G)
    df["TemperatureBreachFlag"] = np.where(tb, "Y", "N")
    df["HumidityBreachFlag"] = np.where(hb, "Y", "N")
    df["ThresholdBreachFlag"] = np.where(tb | hb | sb, "Y", "N")
    df["AlertSeverity"] = np.where(~(tb | hb | sb), "Normal", df["AlertSeverity"].replace("Normal", "Warning"))
    for c in ("StorageMinTempC", "StorageMaxTempC", "MaxHumidityPct"):
        df[c] = pd.to_numeric(df[c], errors="coerce").map(lambda v: f"{v:g}" if pd.notna(v) else np.nan)
    df["SensorReadingID"] = _next_ids(hist["SensorReadingID"], len(df))
    df = df[cols]
    df, bad = _inject_bad_rows(df, OTHER_BAD_ROW_SHARE, rng, [("SensorReadingID", np.nan), ("TemperatureC", "ERR")])
    return df, {"rows": len(df), "zone_readings": len(zones), "shipment_readings": len(ships),
                "shipments_with_logger": len(ship_rows), "earlier_shipments_backfilled": int(late["ShipmentID"].nunique()),
                "breach_readings": int((tb | hb | sb).sum()), "malformed_injected": bad}


# --------------------------------------------------------------------------- driver
def next_target_month() -> date:
    sales = _history("sales")
    last = pd.to_datetime(sales["SalesDate"].str[:10], errors="coerce").max()
    nxt = (last + pd.offsets.MonthBegin(1)).date()
    return nxt


def generate(refresh_id: int, target: date | None = None, seed: int | None = None) -> dict:
    GENERATED_DIR.mkdir(parents=True, exist_ok=True)
    target = target or next_target_month()
    rng = np.random.default_rng(seed if seed is not None else 1000 + refresh_id)
    tag = f"__r{refresh_id}_{target:%Y%m}"
    stats = {"refresh_id": refresh_id, "target_month": target.isoformat(), "files": {}}

    master, minfo = gen_master(target, refresh_id, rng)
    outputs = {"master": (master, minfo)}
    outputs["sales"] = gen_sales(target, refresh_id, rng, master)
    outputs["hospital"] = gen_hospital(target, refresh_id, rng)
    outputs["manufacturing"] = gen_generic("manufacturing", target, refresh_id, rng)
    outputs["delivery"] = gen_delivery(target, refresh_id, rng, outputs["manufacturing"][0], master)
    outputs["warehouse"] = gen_warehouse(target, refresh_id, rng, outputs["delivery"][0], master)
    outputs["iot"] = gen_iot(target, refresh_id, rng, outputs["delivery"][0], master)

    # sales are POS events -> replayed through the streaming API; IoT sensor logs -> the EET micro-batch
    # feed (drained every few minutes); everything else is a batch file for the landing folder
    routes = {"sales": (STREAM_DIR, "stream"), "iot": (IOT_FEED_DIR, "micro-batch")}
    for key, (df, info) in outputs.items():
        fname = SOURCES[key][0][:-4] + tag + ".csv"
        df.to_csv(GENERATED_DIR / fname, index=False)
        dest, path = routes.get(key, (LANDING_DIR, "batch"))
        df.to_csv(dest / fname, index=False)
        stats["files"][key] = {"file": fname, "rows": len(df), "columns": df.shape[1], "path": path, **info}

    all_stats = json.loads(STATS_FILE.read_text()) if STATS_FILE.exists() else []
    all_stats = [s for s in all_stats if s["refresh_id"] != refresh_id] + [stats]
    STATS_FILE.write_text(json.dumps(all_stats, indent=2, default=str))
    return stats


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="Generate one refresh worth of synthetic data")
    ap.add_argument("--refresh-id", type=int, required=True)
    ap.add_argument("--month", help="YYYY-MM (default: month after the latest sales date)")
    ap.add_argument("--seed", type=int)
    a = ap.parse_args()
    tgt = date.fromisoformat(a.month + "-01") if a.month else None
    print(json.dumps(generate(a.refresh_id, tgt, a.seed), indent=2, default=str))
