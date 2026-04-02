# CMS Hospital Data Downloader

A Python script that fetches all hospital-related datasets from the Centers for Medicare & Medicaid Services (CMS) Provider Data API, processes them by converting column names to `snake_case`, and saves them locally with support for incremental updates.

### Features
- Automatically discovers all hospital-related datasets from the CMS API
- Parallel downloading with configurable worker threads
- Conversion of column names to clean `snake_case`
- Metadata tracking to skip unchanged datasets
- Safe atomic writes to prevent metadata file corruption

### Requirements
- Python 3.8+

### Installation

1. Clone the repository:
   ```bash
   git clone https://github.com/jpschroeder2/cms-hospital-data-downloader.git
   cd cms-hospital-data-downloader

2. (Recommended) Create and activate a virtual environment:
    ```bash
    # Create venv
    python -m venv venv

    # Activate venv on Windows:
    venv\Scripts\activate

    # Activate venv on macOS / Linux:
    source venv/bin/activate

3. Install the required dependencies:
    ```bash
    pip install -r requirements.txt

### Usage

- Run the downloader with default settings:
    ```bash
    python download_hospital_data.py

- Run with a custom number of parallel workers (useful for faster downloads):
	```bash
    python download_hospital_data.py --max-workers 16