import requests

API_URL = "http://127.0.0.1:8000"


def get(path, **params):
    """Call the QuantStream API. Return the JSON, or None if it fails."""
    try:
        response = requests.get(f"{API_URL}{path}", params=params, timeout=5)
        response.raise_for_status()
        return response.json()
    except requests.RequestException:
        return None