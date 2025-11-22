import os
import zipfile
import hashlib
import json
import tempfile
from pathlib import Path

# -----------------------------------------
# Configuration
# -----------------------------------------
# Dynamically finding project root directory (Sorta, its looking one directory up since n = 0)
SCRIPT_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = SCRIPT_DIR.parents[0]

WEEKLY_ZIP_DIR = PROJECT_ROOT / "translink-data/raw-data"
OUTPUT_VERSION_DIR = PROJECT_ROOT / "translink-data/temporal-data"
VERSION_METADATA_FILE = PROJECT_ROOT / "translink-data/temporal-data/version_metadata.json"


# -----------------------------------------
# Helper: hash all .txt files in folder
# -----------------------------------------
def hash_gtfs_folder(path):
    sha = hashlib.sha256()
    txt_files = sorted(Path(path).glob("*.txt"))
    for file in txt_files:
        with open(file, "rb") as f:
            sha.update(f.read())
    return sha.hexdigest()


# -----------------------------------------
# Load version metadata (if exists)
# -----------------------------------------
def load_metadata():
    if os.path.exists(VERSION_METADATA_FILE):
        with open(VERSION_METADATA_FILE, "r") as f:
            return json.load(f)
    return {}


# -----------------------------------------
# Save version metadata
# -----------------------------------------
def save_metadata(metadata):
    with open(VERSION_METADATA_FILE, "w") as f:
        json.dump(metadata, f, indent=4)


# -----------------------------------------
# Extract ZIP and return path to temp folder
# -----------------------------------------
def extract_zip(zip_path):
    temp_dir = tempfile.mkdtemp()
    with zipfile.ZipFile(zip_path, "r") as z:
        z.extractall(temp_dir)
    return temp_dir


# -----------------------------------------
# Main script
# -----------------------------------------
def main():
    os.makedirs(OUTPUT_VERSION_DIR, exist_ok=True)

    metadata = load_metadata()
    known_hashes = {v["hash"]: version_id for version_id, v in metadata.items()}

    zip_files = sorted(Path(WEEKLY_ZIP_DIR).glob("*.zip"))

    if not zip_files:
        print("No ZIP files found in weekly_zips/")
        return

    for zip_file in zip_files:
        zip_name = zip_file.stem  # Name without .zip

        # Extract date/week string from filename (simple approach)
        # e.g. "gtfs_week_2024-11-06" → "2024-11-06"
        week_str = "".join(ch for ch in zip_name if ch.isdigit() or ch == '-')

        print(f"\nProcessing {zip_file.name} ...")

        # Extract GTFS
        extracted = extract_zip(zip_file)

        # Compute hash of all .txt files
        folder_hash = hash_gtfs_folder(extracted)

        if folder_hash in known_hashes:
            print(f" → Duplicate of existing version ({known_hashes[folder_hash]}), skipping.")
            continue
        
        # New version detected
        version_id = week_str.replace("-", "")     # machine format
        folder_name = week_str                     # human-readable
        version_folder = Path(OUTPUT_VERSION_DIR, folder_name)

        version_folder.mkdir(parents=True, exist_ok=True)

        # Save the raw GTFS .txt files
        for file in Path(extracted).glob("*.txt"):
            dest = version_folder / file.name
            dest.write_bytes(file.read_bytes())

        print(f" → NEW SCHEDULE VERSION: saved as {version_id}")

        metadata[version_id] = {
            "zip_name": zip_file.name,
            "hash": folder_hash,
            "week_detected": week_str
        }

        known_hashes[folder_hash] = version_id

    save_metadata(metadata)
    print("\nDone! Version metadata saved.")


if __name__ == "__main__":
    main()
