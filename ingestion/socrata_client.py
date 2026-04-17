import requests

BASE_URL = "https://data.cityofnewyork.us/resource/erm2-nwe9.json"

def fetch_sample(limit: int = 100) -> list[dict]:
    params = {
        "$limit": limit,
        "$where": "borough='BROOKLYN'",
        "$order": "created_date DESC",
    }
    response = requests.get(BASE_URL, params=params)
    response.raise_for_status()
    return response.json()

if __name__ == "__main__":
    data = fetch_sample()
    print(f"✓ Fetched {len(data)} records")
    print(f"Fields: {list(data[0].keys())}")
    print(f"Sample: {data[0]}")