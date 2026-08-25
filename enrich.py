import hashlib
import requests
import json

ALLOWED_CATEGORIES = {"cereal", "spread", "beverage", "dairy", "snack", "other"}

def hash_input(tags: list) -> str:
    sorted_tags = sorted(tags)
    joined = ",".join(sorted_tags)
    return hashlib.sha256(joined.encode()).hexdigest()

from ingest import get_db_connection

def get_cached_category(cur, code, input_hash):
    cur.execute(
        "SELECT category FROM raw.category_enrichment WHERE code = %s AND input_hash = %s AND model_name != %s",
        (code, input_hash, "fallback"),
    )
    row = cur.fetchone()
    return row[0] if row else None

def build_prompt(batch):
    lines = []
    for i, (code, tags) in enumerate(batch, start=1):
        line = f"{i}. code: {code}, tags: {tags}"
        lines.append(line)
    products_block = "\n".join(lines)
    return f"""You are classifying grocery products into exactly one category based on their raw category tags from Open Food Facts.
Allowed categories (choose exactly one per product): cereal, spread, beverage, dairy, snack, other.
Classify each of the following products. Respond with ONLY a JSON array, no other text, in this exact format:
[{{"code": "12345", "category": "cereal"}}, {{"code": "67890", "category": "spread"}}]
Products:
{products_block}"""

def call_ollama(prompt):
    url = "http://localhost:11434/api/generate"
    payload = {"model": "llama3.2", "prompt": prompt, "stream": False}
    try:
        response = requests.post(url, json=payload, timeout=60)
        return response.json()["response"]
    except requests.exceptions.ConnectionError:
        print("Ollama isn't reachable — is it running?")
        return None
    except requests.exceptions.Timeout:
        try:
            response = requests.post(url, json=payload, timeout=60)
            return response.json()["response"]
        except requests.exceptions.Timeout:
            print("Timed out twice, giving up")
            return None

import json

def parse_and_validate(raw_text, batch):
    valid = {}
    if raw_text is not None:
        try:
            items = json.loads(raw_text)
            for item in items:
                code = item.get("code")
                category = item.get("category")
                if category in ALLOWED_CATEGORIES:
                    valid[code] = category
        except (json.JSONDecodeError, TypeError):
            pass  # malformed response, valid stays empty or partial

    results = {}
    for code, tags in batch:
        if code in valid:
            results[code] = (valid[code], "llama3.2")
        else:
            results[code] = ("other", "fallback")
    return results

def save_enrichment(cur, code, category, input_hash, model_name, prompt_version):
    cur.execute(
        """
        INSERT INTO raw.category_enrichment (code, category, input_hash, model_name, prompt_version)
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (code) DO UPDATE
        SET
            category = EXCLUDED.category,
            input_hash = EXCLUDED.input_hash,
            model_name = EXCLUDED.model_name,
            prompt_version = EXCLUDED.prompt_version,
            created_at = now()
        """,
        (code, category, input_hash, model_name, prompt_version),
    )

def run():
    conn = get_db_connection()
    conn.autocommit = False
    cur = conn.cursor()
    cur.execute("SELECT code, raw_json->'categories_tags' FROM raw.products")
    all_products = cur.fetchall()
    to_process = []
    for code, tags in all_products:
        input_hash = hash_input(tags)
        cached = get_cached_category(cur, code, input_hash)
        if cached is None:
            to_process.append((code, tags))
            print(len(to_process))

    BATCH_SIZE = 3
    PROMPT_VERSION = "v1"
    for i in range(0, len(to_process), BATCH_SIZE):
        batch = to_process[i:i + BATCH_SIZE]
        prompt = build_prompt(batch)
        raw_text = call_ollama(prompt)
        results = parse_and_validate(raw_text, batch)
        batch_tags = dict(batch)
        for code, (category, model_name) in results.items():
            input_hash = hash_input(batch_tags[code])
            save_enrichment(cur, code, category, input_hash, model_name, PROMPT_VERSION)
        conn.commit()

    cur.close()
    conn.close()

if __name__ == "__main__":
    run()