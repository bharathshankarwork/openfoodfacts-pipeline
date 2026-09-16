import json

from enrich import call_ollama


def load_failures():
    with open("openfoodfacts_dbt/target/run_results.json") as f:
        data = json.load(f)
    failures = [r for r in data["results"] if r["status"] != "pass"]
    return failures

def build_triage_prompt(failure):
    return f"""A dbt test failed. Explain in plain English what this likely means and possible causes, in 2-3 sentences.
Test: {failure['unique_id']}
Message: {failure['message']}
Failing rows: {failure['failures']}
"""
def run():
    failures = load_failures()
    if not failures:
        print("No test failures to triage.")
        return

    summaries = []
    for failure in failures:
        prompt = build_triage_prompt(failure)
        summary = call_ollama(prompt)
        summaries.append(f"## {failure['unique_id']}\n\n{summary}\n")

    with open("triage_report.md", "w") as f:
        f.write("\n".join(summaries))

if __name__ == "__main__":
    run()