from pathlib import Path
from kaggle.api.kaggle_api_extended import KaggleApi

DATASET = "marwa80/userbehavior"
DATA_DIR = Path("data")
EXPECTED_SIZE = 3672347465

DATA_DIR.mkdir(exist_ok=True)
csv_file = DATA_DIR / "UserBehavior.csv"

if not csv_file.exists():
    api = KaggleApi()
    api.authenticate()

    print("Downloading Taobao dataset...")
    api.dataset_download_files(
        DATASET,
        path=str(DATA_DIR),
        unzip=True
    )
else:
    print("Dataset already exists. Skipping download.")

if not csv_file.exists():
    raise FileNotFoundError("Dataset not found.")

actual_size = csv_file.stat().st_size

print(f"Expected bytes: {EXPECTED_SIZE}")
print(f"Actual bytes:   {actual_size}")

if actual_size != EXPECTED_SIZE:
    raise ValueError("Dataset size validation failed.")

print("Dataset size validation PASSED.")
print("Data collection completed successfully.")
