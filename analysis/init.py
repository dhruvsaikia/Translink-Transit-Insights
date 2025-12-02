from pathlib import Path
import sys


def init_etl_folders(project_root: Path) -> None:
    """Create the folder structure required for the trips ETL outputs.

    This ensures that translink-data/trusted/trips exists, but does not
    actually run any ETL jobs.
    """

    trusted_root = project_root / "translink-data" / "trusted" / "trips"
    trusted_root.mkdir(parents=True, exist_ok=True)


def main() -> None:
    # Assume this file lives in <project_root>/analysis
    analysis_dir = Path(__file__).resolve().parent
    project_root = analysis_dir.parent

    init_etl_folders(project_root)


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        print("ETL run failed:", e, file=sys.stderr)
        sys.exit(1)
