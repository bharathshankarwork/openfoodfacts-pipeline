import json

from enrich import call_ollama
from enrich import get_db_connection  # used to read the failing rows


def load_failures():
    with open("openfoodfacts_dbt/target/run_results.json") as f:
        data = json.load(f)
    failures = [r for r in data["results"] if r["status"] != "pass"]
    return failures


def load_failing_values(failure):
    # Table name from the dbt test error: dbt_test__audit.<test name>
    table = "dbt_test__audit.accepted_values_products_7f184c856810c925026972ba4adb5515"
    conn = get_db_connection()
    try:
        cur = conn.cursor()
        cur.execute(f"select value_field, n_records from {table}")
        rows = cur.fetchall()
        cur.close()
        return rows
    finally:
        conn.close()


def build_triage_prompt(failure, failing_values):
    lines = "\n".join(f"- {value}: {count} row(s)" for value, count in failing_values)
    return f"""A dbt test failed. Using only the context below, name the failing values and row counts, and give the most likely cause in 2-3 sentences. If the context is insufficient, say so rather than guess. Do not suggest changing the test to make it pass.
Test: {failure['unique_id']}
Failing values:
{lines}
"""


def run():
    failures = load_failures()
    if not failures:
        print("No test failures to triage.")
        return

    summaries = []
    for failure in failures:
        failing_values = load_failing_values(failure)
        prompt = build_triage_prompt(failure, failing_values)
        summary = call_ollama(prompt)
        summaries.append(f"## {failure['unique_id']}\n\n{summary}\n")

    with open("triage_report.md", "w") as f:
        f.write("\n".join(summaries))


if __name__ == "__main__":
    run()