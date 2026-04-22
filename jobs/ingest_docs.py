"""
Legacy-compatible ingestion entrypoint.

Keep this file as a stable command target for:
- docs and shell history
- orchestration configs
- external scripts that call `ingest_docs.py`
"""

from de_pipeline import main as run_de_pipeline


def main():
    run_de_pipeline()


if __name__ == "__main__":
    main()
