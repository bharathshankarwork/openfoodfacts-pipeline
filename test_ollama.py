import requests

try:
    response = requests.post(
        "http://localhost:11434/api/generate",
        json={"model": "llama3.2", "prompt": "Say hello in one sentence.", "stream": False},
        timeout=60,
    )
    print(response.json()["response"])
except requests.exceptions.ConnectionError:
    print("Ollama isn't reachable — is it running?")
    raise
except requests.exceptions.Timeout:
    try:
        response = requests.post(
            "http://localhost:11434/api/generate",
            json={"model": "llama3.2", "prompt": "Say hello in one sentence.", "stream": False},
            timeout=60,
        )
        print(response.json()["response"])
    except requests.exceptions.Timeout:
        print("Timed out twice, giving up")
        raise