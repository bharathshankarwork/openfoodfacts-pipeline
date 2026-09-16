import subprocess
import sys

result = subprocess.run(["venv/Scripts/python.exe", "ingest.py"],check=False)
if result.returncode != 0:
    print("Ingestion failed, stopping pipeline.")
    sys.exit(1)

result = subprocess.run(["venv/Scripts/python.exe", "enrich.py"],check=False)
if result.returncode != 0:
    print("Enrichment failed, continuing anyway — dbt tests will surface any resulting data issues.")

result = subprocess.run(["venv/Scripts/dbt.exe", "run", "--project-dir", "openfoodfacts_dbt"],check=False)
if result.returncode != 0:
    print("dbt run failed, stopping before tests.")
    sys.exit(1)

result = subprocess.run(["venv/Scripts/dbt.exe", "test", "--project-dir", "openfoodfacts_dbt"],check=False)
if result.returncode != 0:
    print("dbt tests failed.")
    sys.exit(1)

print("Pipeline completed successfully.")