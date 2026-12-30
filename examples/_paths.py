"""Shared paths for local examples. No network access is required."""

from pathlib import Path

ROOT = Path(__file__).resolve().parent
FIXTURES = ROOT / "fixtures"
OUTPUT = ROOT / "output"
NOTES = FIXTURES / "notes"
RECORDS = FIXTURES / "records.json"
