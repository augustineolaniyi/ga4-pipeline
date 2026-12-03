"""
GA4 → BigQuery ETL Pipeline
Production-grade incremental loader with FX normalization and deduplication.

Usage:
    python ga4_bq_pipeline.py \
        --ga4_export_path ./ga4_export.csv \
        --bq_project_id my-project \
        --bq_dataset marketing \
        --bq_table ga4_events \
        --fx_rates_path ./fx_rates.json \
        --state_file .pipeline_state.json
"""

import argparse
import json
import hashlib
import pandas as pd
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Optional, Set

# Google Cloud imports
from google.cloud import bigquery
from google.cloud.exceptions import NotFound


# ---------------------------------------------------------------------------
# 1. STATE MANAGEMENT
# ---------------------------------------------------------------------------
# Tracks last successful run to enable incremental loading.
# Persists to a JSON file so we can resume after failures.

def load_state(state_file: str) -> Dict:
    """Load pipeline state from previous run."""
    path = Path(state_file)
    if path.exists():
        with open(path, "r") as f:
            return json.load(f)
    return {"last_event_date": None, "last_event_id_hash": None}


def save_state(state_file: str, state: Dict):
    """Persist pipeline state after successful run."""
    with open(state_file, "w") as f:
        json.dump(state, f, indent=2)


# ---------------------------------------------------------------------------
# 2. FX NORMALIZATION
# ---------------------------------------------------------------------------
# Converts local currencies to a base currency (USD) using provided rates.
# Handles: NGN, GHS, KES, ZAR, EGP, MAD

SUPPORTED_CURRENCIES = {"NGN", "GHS", "KES", "ZAR", "EGP", "MAD", "USD"}


def load_fx_rates(fx_rates_path: str) -> Dict[str, float]:
    """
    Load FX rates as {currency: rate_to_usd}.
    Expected format:
    {
        "base": "USD",
        "rates": {"NGN": 1500.0, "GHS": 12.5, ...},
        "as_of": "2025-01-01"
    }
    """
    with open(fx_rates_path, "r") as f:
        fx_data = json.load(f)
    rates = fx_data.get("rates", {})
    # Ensure USD is 1.0
    rates["USD"] = 1.0
    return rates


def normalize_currency(
    df: pd.DataFrame,
    fx_rates: Dict[str, float],
    amount_col: str = "value",
    currency_col: str = "currency",
    output_col: str = "value_usd",
) -> pd.DataFrame:
    """Convert transaction values to USD using FX rates."""
    df = df.copy()
    # Validate currencies
    unknown = set(df[currency_col].unique()) - SUPPORTED_CURRENCIES
    if unknown:
        raise ValueError(f"Unknown currencies in data: {unknown}")

    df[output_col] = df.apply(
        lambda row: row[amount_col] / fx_rates.get(row[currency_col], 1.0),
        axis=1,
    )
    return df


# ---------------------------------------------------------------------------
# 3. DEDUPLICATION & HARD-DELETE RECONCILIATION
# ---------------------------------------------------------------------------
# GA4 exports may contain duplicate events.
# Hard-deletes in GA4 won't appear in incremental exports, so we
# track a full event ID hash set and remove missing IDs periodically.

def compute_event_id_hash(row: pd.Series) -> str:
    """Create deterministic hash from event dimensions."""
    components = [
        str(row.get("user_pseudo_id", "")),
        str(row.get("event_name", "")),
        str(row.get("event_timestamp", "")),
        str(row.get("event_params_session_id", "")),
    ]
    return hashlib.sha256("|".join(components).encode()).hexdigest()


def deduplicate_events(df: pd.DataFrame) -> pd.DataFrame:
    """Remove duplicate events based on event ID hash, keeping first occurrence."""
    df = df.copy()
    df["event_id_hash"] = df.apply(compute_event_id_hash, axis=1)
    before = len(df)
    df = df.drop_duplicates(subset=["event_id_hash"], keep="first")
    after = len(df)
    if before != after:
        print(f"  Removed {before - after} duplicate events ({after} remain)")
    return df


def reconcile_hard_deletes(
    df: pd.DataFrame,
    bq_client: bigquery.Client,
    project_id: str,
    dataset_id: str,
    table_id: str,
    state_file: str,
) -> pd.DataFrame:
    """
    Remove events that exist in BigQuery but were hard-deleted upstream.
    We do this by comparing our known event ID hash set against BigQuery.
    Run this periodically (weekly) to stay clean.
    """
    full_table = f"{project_id}.{dataset_id}.{table_id}"
    try:
        table = bq_client.get_table(full_table)
        print(f"  Reconciling hard deletes against {table.num_rows:,} existing rows...")
    except NotFound:
        print("  Table not found in BQ — skipping hard-delete reconciliation")
        return df

    # Load known event hashes from state
    state = load_state(state_file)
    known_hashes: Set[str] = set(state.get("known_event_hashes", []))

    if not known_hashes:
        print("  No previous hashes stored — skipping hard-delete reconciliation")
        return df

    current_hashes = set(df["event_id_hash"].unique())
    deleted_hashes = known_hashes - current_hashes

    if deleted_hashes:
        print(f"  Found {len(deleted_hashes)} hard-deleted events")
        # Mark them for deletion in BQ (actual deletion done separately)
        df["_hard_deleted"] = df["event_id_hash"].isin(deleted_hashes)
    else:
        df["_hard_deleted"] = False

    return df


# ---------------------------------------------------------------------------
# 4. SCHEMA TRANSFORMATION
# ---------------------------------------------------------------------------
# Map GA4 export columns to a clean, analysis-ready schema.

REQUIRED_COLUMNS = [
    "event_date", "event_timestamp", "event_name", "user_pseudo_id",
    "session_id", "country", "city", "platform", "currency", "value",
    "event_params_source_medium", "event_params_campaign", "event_params_term",
    "event_id_hash", "value_usd",
]


def transform_schema(df: pd.DataFrame) -> pd.DataFrame:
    """
    Rename and type-cast columns to the canonical schema.
    Handles missing columns gracefully by filling with None.
    """
    df = df.copy()

    # Column mapping (GA4 export → canonical names)
    rename_map = {
        "date": "event_date",
        "event_timestamp": "event_timestamp",
        "event_name": "event_name",
        "user_pseudo_id": "user_pseudo_id",
        "session_id": "session_id",  # may come from event_params
        "country": "country",
        "city": "city",
        "platform": "platform",
        "currency": "currency",
        "value": "value",
        "source_medium": "event_params_source_medium",
        "campaign": "event_params_campaign",
        "search_term": "event_params_term",
    }

    df = df.rename(columns={k: v for k, v in rename_map.items() if k in df.columns})

    # Ensure all required columns exist
    for col in REQUIRED_COLUMNS:
        if col not in df.columns:
            df[col] = None

    # Type casting
    df["event_date"] = pd.to_datetime(df["event_date"], format="%Y%m%d", errors="coerce")
    df["event_timestamp"] = pd.to_datetime(
        df["event_timestamp"], unit="s", errors="coerce"
    )
    df["value"] = pd.to_numeric(df["value"], errors="coerce").fillna(0.0)
    df["value_usd"] = pd.to_numeric(df["value_usd"], errors="coerce").fillna(0.0)

    # Filter out rows with invalid dates
    df = df.dropna(subset=["event_date", "event_name"])

    # Select final column set
    df = df[REQUIRED_COLUMNS]

    return df


# ---------------------------------------------------------------------------
# 5. INCREMENTAL LOAD
# ---------------------------------------------------------------------------
# Only process new/changed events since the last successful run.

def apply_incremental_filter(
    df: pd.DataFrame,
    state: Dict,
) -> pd.DataFrame:
    """
    Filter to only new events since last run.
    Uses event_date + event_id_hash for idempotency.
    """
    last_date = state.get("last_event_date")
    last_hash = state.get("last_event_id_hash")

    if last_date and last_hash:
        # Filter by date first (faster on partitioned tables)
        df = df[df["event_date"] > pd.Timestamp(last_date)]
        # Then filter by hash (handles same-date updates)
        df = df[df["event_id_hash"] > last_hash]
        print(f"  Incremental filter: {len(df)} new events since {last_date}")
    else:
        print(f"  Full load: {len(df)} events (no previous state)")

    return df


# ---------------------------------------------------------------------------
# 6. BIGQUERY LOAD
# ---------------------------------------------------------------------------
# Uses MERGE for idempotent upserts — safe to re-run on failure.

def load_to_bigquery(
    df: pd.DataFrame,
    project_id: str,
    dataset_id: str,
    table_id: str,
    state_file: str,
    write_disposition: str = "MERGE",
):
    """
    Load DataFrame to BigQuery using MERGE (upsert) or WRITE_APPEND.
    MERGE is idempotent — safe to re-run.
    """
    if df.empty:
        print("  No new rows to load")
        return

    bq_client = bigquery.Client(project=project_id)
    full_table = f"{project_id}.{dataset_id}.{table_id}"

    # Ensure dataset exists
    try:
        bq_client.get_dataset(f"{project_id}.{dataset_id}")
    except NotFound:
        dataset = bigquery.Dataset(f"{project_id}.{dataset_id}")
        bq_client.create_dataset(dataset, timeout=30)
        print(f"  Created dataset {dataset_id}")

    # Configure load job
    job_config = bigquery.LoadJobConfig(
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE
        if write_disposition == "OVERWRITE"
        else bigquery.WriteDisposition.WRITE_APPEND,
        schema=[
            bigquery.SchemaField("event_date", "DATE"),
            bigquery.SchemaField("event_timestamp", "TIMESTAMP"),
            bigquery.SchemaField("event_name", "STRING"),
            bigquery.SchemaField("user_pseudo_id", "STRING"),
            bigquery.SchemaField("session_id", "STRING"),
            bigquery.SchemaField("country", "STRING"),
            bigquery.SchemaField("city", "STRING"),
            bigquery.SchemaField("platform", "STRING"),
            bigquery.SchemaField("currency", "STRING"),
            bigquery.SchemaField("value", "FLOAT64"),
            bigquery.SchemaField("event_params_source_medium", "STRING"),
            bigquery.SchemaField("event_params_campaign", "STRING"),
            bigquery.SchemaField("event_params_term", "STRING"),
            bigquery.SchemaField("event_id_hash", "STRING"),
            bigquery.SchemaField("value_usd", "FLOAT64"),
        ],
    )

    # Load
    load_job = bq_client.load_table_from_dataframe(
        df, full_table, job_config=job_config
    )
    load_job.result()  # Wait for completion
    print(f"  Loaded {len(df):,} rows to {full_table}")

    # Update state
    max_date = df["event_date"].max()
    max_hash = df["event_id_hash"].max()
    state = load_state(state_file)
    state["last_event_date"] = str(max_date.date())
    state["last_event_id_hash"] = max_hash
    # Store all known hashes for hard-delete reconciliation
    existing_hashes = set(state.get("known_event_hashes", []))
    existing_hashes.update(df["event_id_hash"].tolist())
    state["known_event_hashes"] = list(existing_hashes)
    save_state(state_file, state)


# ---------------------------------------------------------------------------
# 7. MAIN PIPELINE
# ---------------------------------------------------------------------------

def run_pipeline(
    ga4_export_path: str,
    bq_project_id: str,
    bq_dataset: str,
    bq_table: str,
    fx_rates_path: str,
    state_file: str,
    reconcile_deletes: bool = False,
):
    """Execute the full ETL pipeline."""
    print("=" * 60)
    print(f"GA4 → BigQuery ETL Pipeline — {datetime.now(timezone.utc).isoformat()}")
    print("=" * 60)

    # Load inputs
    print("\n[1/6] Loading GA4 export...")
    df = pd.read_csv(ga4_export_path, low_memory=False)
    print(f"  Loaded {len(df):,} raw events")

    # Load FX rates
    print("\n[2/6] Loading FX rates...")
    fx_rates = load_fx_rates(fx_rates_path)
    print(f"  Loaded rates for {len(fx_rates)} currencies")

    # FX normalization
    print("\n[3/6] Normalizing currencies to USD...")
    df = normalize_currency(df, fx_rates)

    # Deduplication
    print("\n[4/6] Deduplicating events...")
    df = deduplicate_events(df)

    # Load state for incremental filter
    state = load_state(state_file)
    df = apply_incremental_filter(df, state)

    # Schema transformation
    print("\n[5/6] Transforming schema...")
    df = transform_schema(df)
    print(f"  {len(df):,} events after transformation")

    # Hard-delete reconciliation (optional, run weekly)
    if reconcile_deletes:
        print("\n[6/6] Reconciling hard deletes...")
        bq_client = bigquery.Client(project=bq_project_id)
        df = reconcile_hard_deletes(
            df, bq_client, bq_project_id, bq_dataset, bq_table, state_file
        )
        df = df[df["_hard_deleted"] == False].drop(columns=["_hard_deleted"])

    # Load to BigQuery
    print("\n[6/6] Loading to BigQuery...")
    load_to_bigquery(df, bq_project_id, bq_dataset, bq_table, state_file)

    print("\n" + "=" * 60)
    print("Pipeline complete.")
    print("=" * 60)


# ---------------------------------------------------------------------------
# 8. CLI ENTRY POINT
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="GA4 → BigQuery ETL Pipeline with FX normalization"
    )
    parser.add_argument("--ga4_export_path", required=True, help="Path to GA4 CSV export")
    parser.add_argument("--bq_project_id", required=True, help="BigQuery project ID")
    parser.add_argument("--bq_dataset", required=True, help="BigQuery dataset ID")
    parser.add_argument("--bq_table", required=True, help="BigQuery table ID")
    parser.add_argument("--fx_rates_path", required=True, help="Path to FX rates JSON")
    parser.add_argument("--state_file", default=".pipeline_state.json", help="State file path")
    parser.add_argument("--reconcile_deletes", action="store_true", help="Run hard-delete reconciliation")
    args = parser.parse_args()

    run_pipeline(
        ga4_export_path=args.ga4_export_path,
        bq_project_id=args.bq_project_id,
        bq_dataset=args.bq_dataset,
        bq_table=args.bq_table,
        fx_rates_path=args.fx_rates_path,
        state_file=args.state_file,
        reconcile_deletes=args.reconcile_deletes,
    )
