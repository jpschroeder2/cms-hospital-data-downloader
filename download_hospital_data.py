"""
CMS Hospital Data Downloader

Fetches all hospital-related datasets from the CMS Provider Data API,
downloads the CSV files, converts column names to snake_case, and saves
them locally. Uses metadata to skip datasets that haven't changed since
the last successful run.

Features:
- Parallel downloads with ThreadPoolExecutor
- Safe metadata persistence (avoids corruption on failure)
- Column name cleansing to ensure consistent snake_case formatting
- Incremental updates

Usage:
    python download_hospital_data.py
    python download_hospital_data.py --max-workers 8
"""

import argparse
import json
import re
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Dict, List

import pandas as pd
import requests
from tqdm import tqdm

# ====================== CONFIG ======================
METADATA_FILE = Path("metadata.json")
DATA_DIR = Path("data/hospitals")
DEFAULT_MAX_WORKERS = 12

DATA_DIR.mkdir(parents=True, exist_ok=True)


# ====================== HELPERS ======================
def to_snake_case(name: str) -> str:
    """Convert column name to snake_case, handling spaces, special chars, etc."""
    if not name:
        return "unnamed_column"

    # Remove apostrophes and replace any non-alphanumeric characters with space
    name = re.sub(r"['’]", "", name)
    name = re.sub(r"[^a-zA-Z0-9]+", " ", name)

    # Strip whitespace, convert to lowercase, and replace spaces with underscores
    name = name.strip().lower()
    name = re.sub(r"\s+", "_", name)

    # Remove leading and trailing underscores
    name = re.sub(r"^_+|_+$", "", name)

    return name


def load_metadata() -> Dict:
    """Load metadata file if it exists, otherwise return empty dict."""
    if METADATA_FILE.exists():
        try:
            with open(METADATA_FILE, "r", encoding="utf-8") as f:
                return json.load(f)
        except (json.JSONDecodeError, IOError):
            print(f"Warning: Could not load metadata from {METADATA_FILE}. Starting fresh.")
            return {}
    return {}


def save_metadata(metadata: Dict) -> None:
    """Save metadata using atomic write pattern to prevent corruption."""
    temp_file = METADATA_FILE.with_suffix(".tmp")
    try:
        with open(temp_file, "w", encoding="utf-8") as f:
            json.dump(metadata, f, indent=2, ensure_ascii=False)
        temp_file.replace(METADATA_FILE)
    except IOError as e:
        print(f"Error saving metadata: {e}")


def get_hospital_datasets() -> List[Dict]:
    """Fetch list of all hospital-related datasets from CMS API."""
    print("Fetching dataset list from CMS metastore...")
    try:
        response = requests.get(
            "https://data.cms.gov/provider-data/api/1/metastore/schemas/dataset/items",
            timeout=30
        )
        response.raise_for_status()
        datasets = response.json()
    except requests.RequestException as e:
        print(f"Failed to fetch dataset list: {e}")
        return []

    hospital_datasets = []
    for ds in datasets:
        themes = ds.get("theme", [])
        if isinstance(themes, list) and any("Hospitals" in theme for theme in themes):
            # Get the first CSV download URL
            for dist in ds.get("distribution", []):
                if dist.get("mediaType") == "text/csv" and dist.get("downloadURL"):
                    hospital_datasets.append({
                        "identifier": ds.get("identifier"),
                        "title": ds.get("title", "Unknown"),
                        "modified": ds.get("modified"),
                        "download_url": dist["downloadURL"],
                        "filename_base": f"{ds.get('identifier')}_{ds.get('title', 'unknown')[:50]}"
                    })
                    break

    print(f"Found {len(hospital_datasets)} hospital-related datasets.")
    return hospital_datasets


def process_dataset(dataset: Dict, metadata: Dict) -> str:
    """Download, process, and save a single dataset. Returns status message."""
    ds_id = dataset["identifier"]
    last_modified = dataset.get("modified")

    # Skip if unchanged
    if ds_id in metadata and metadata[ds_id] == last_modified:
        return f"Skipped (unchanged): {dataset['title'][:60]}"

    try:
        print(f"Downloading: {dataset['title'][:70]}...")
        df = pd.read_csv(
            dataset["download_url"],
            dtype=str,
            low_memory=False
        )

        # Convert columns to snake_case
        df.columns = [to_snake_case(col) for col in df.columns]

        # Save with timestamp to avoid overwriting previous versions
        timestamp = int(time.time())
        output_path = DATA_DIR / f"{ds_id}_{timestamp}.csv"

        df.to_csv(output_path, index=False)

        # Update metadata
        metadata[ds_id] = last_modified

        return f"Success: {output_path.name} ({len(df):,} rows)"

    except Exception as e:
        return f"Failed {ds_id}: {type(e).__name__} - {e}"


# ====================== MAIN ======================
def main():
    parser = argparse.ArgumentParser(description="CMS Hospital Data Downloader")
    parser.add_argument(
        "--max-workers",
        type=int,
        default=DEFAULT_MAX_WORKERS,
        help=f"Number of parallel download workers (default: {DEFAULT_MAX_WORKERS})"
    )
    args = parser.parse_args()

    start_time = time.time()
    metadata = load_metadata()
    hospital_datasets = get_hospital_datasets()

    if not hospital_datasets:
        print("No hospital datasets found or failed to fetch data.")
        return

    print(f"\nStarting parallel processing with {args.max_workers} workers...\n")

    results = []
    with ThreadPoolExecutor(max_workers=args.max_workers) as executor:
        future_to_ds = {
            executor.submit(process_dataset, ds, metadata): ds
            for ds in hospital_datasets
        }

        for future in tqdm(as_completed(future_to_ds), total=len(future_to_ds), desc="Processing datasets"):
            result = future.result()
            results.append(result)
            # Save metadata incrementally on success/skip
            if "Success" in result or "Skipped" in result:
                save_metadata(metadata)

    # Final metadata save
    save_metadata(metadata)

    # Summary
    print("\n" + "=" * 60)
    print("JOB COMPLETED")
    print("=" * 60)
    for res in results:
        print(res)

    elapsed = time.time() - start_time
    print(f"\nTotal time: {elapsed/60:.1f} minutes")


if __name__ == "__main__":
    main()