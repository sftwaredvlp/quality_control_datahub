"""Ingestion helpers for Kaggle dataset.

Functions:
- list_kaggle_files(): log available files in dataset.
- download_to_raw(file_path): download specific file as CSV into raw directory.
"""
from __future__ import annotations
import logging
import os
from typing import List, Optional

import kagglehub
import pandas as pd
import pathlib

logger = logging.getLogger(__name__)
if not logging.getLogger().handlers:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
DATASET_ID = "podsyp/production-quality"
ENV_FILE_KEY = "KAGGLE_FILE_PATH"

def list_kaggle_files() -> List[str]:
    """Download (if not cached) the dataset and list contained files.

    kagglehub 0.3.x exposes dataset_download which returns a local directory path
    for the dataset (cached under ~/.cache/kagglehub). We walk that directory and
    return relative file paths so callers can pick a CSV.
    """
    base_path = kagglehub.dataset_download(DATASET_ID)
    # Some versions could theoretically return a file path; normalize to dir
    if not os.path.isdir(base_path):
        # If a single file, just return its basename
        logger.info("Dataset download returned single file path: %s", base_path)
        return [os.path.basename(base_path)]
    rel_files: List[str] = []
    for root, _, files in os.walk(base_path):
        for f in files:
            rel = os.path.relpath(os.path.join(root, f), base_path)
            rel_files.append(rel.replace('\\', '/'))
    logger.info("Discovered dataset files (total=%d): %s", len(rel_files), rel_files)
    return rel_files

def _resolve_file_path(explicit: Optional[str]) -> Optional[str]:
    """Determine requested dataset file path.

    Priority:
    1. Function argument explicit
    2. Env var KAGGLE_FILE_PATH
    3. (Fallback) first CSV in dataset (handled by caller)
    """
    if explicit:
        return explicit
    env_choice = os.getenv(ENV_FILE_KEY)
    if env_choice:
        logger.info("Using file from env %s=%s", ENV_FILE_KEY, env_choice)
        return env_choice
    # Airflow Variable optional (avoid hard dependency if Airflow not present)
    try:  # pragma: no cover (runtime in Airflow)
        from airflow.models import Variable  # type: ignore
        var_choice = Variable.get("KAGGLE_FILE_PATH", default_var=None)
        if var_choice:
            logger.info("Using file from Airflow Variable KAGGLE_FILE_PATH=%s", var_choice)
            return var_choice
    except Exception:
        pass
    return None


def download_to_raw(file_path: Optional[str] = None, raw_dir: str = "/opt/airflow/dags/data/raw") -> str:
    """Download selected dataset file to raw directory.

    If file_path not supplied, picks the first CSV file.
    Returns local file path.
    """
    os.makedirs(raw_dir, exist_ok=True)
    files = list_kaggle_files()
    target = _resolve_file_path(file_path)
    if not target:
        # choose first csv file
        csvs = [f for f in files if f.lower().endswith('.csv')]
        if not csvs:
            raise ValueError("No CSV file found in dataset")
        target = csvs[0]
    logger.info("Selected dataset file: %s", target)
    base_path = kagglehub.dataset_download(DATASET_ID)
    if os.path.isdir(base_path):
        candidate = os.path.join(base_path, target)
    else:
        # Single file dataset situation
        candidate = base_path
    if not os.path.exists(candidate):
        raise FileNotFoundError(f"Candidate dataset file not found: {candidate}")
    logger.info("Reading CSV from %s", candidate)
    df = pd.read_csv(candidate)
    local_path = os.path.join(raw_dir, os.path.basename(target))
    df.to_csv(local_path, index=False)
    logger.info("Raw file written: %s (rows=%d)", local_path, len(df))
    return local_path
