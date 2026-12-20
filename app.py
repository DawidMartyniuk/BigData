import re
import time
from datetime import datetime, timezone
import requests

HEADERS = {
    "User-Agent": "Mozilla/5.0 (BigDataUniversityProject/1.0)"
}

# 1. Pobranie listy AppID gier wydawcy Ubisoft ze sklepu Steam
def get_ubisoft_appids(limit=10):
    url = "https://store.steampowered.com/search/results/"
    params = {
        "publisher": "Ubisoft",
        "infinite": 1,
        "start": 0,
        "count": limit
    }
    resp = requests.get(url, params=params, headers=HEADERS, timeout=10)
    resp.raise_for_status()
    html = resp.json().get("results_html", "")
    # Wyciągnięcie unikalnych identyfikatorów gier z atrybutów HTML
    appids = list(dict.fromkeys(re.findall(r'data-ds-appid="(\d+)"', html)))
    return appids

# 2. Strumień LIVE: aktualna liczba graczy (oficjalne Steam Web API)
def get_live_players(appid):
    url = "https://api.steampowered.com/ISteamUserStats/GetNumberOfCurrentPlayers/v1/"
    resp = requests.get(url, params={"appid": appid}, headers=HEADERS, timeout=10)
    data = resp.json()
    return {
        "appid": int(appid),
        "player_count": data.get("response", {}).get("player_count"),
        "timestamp_utc": datetime.now(timezone.utc).isoformat()
    }

# 3. Metadane i aktualna promocja ze sklepu Steam
def get_store_metadata(appid):
    url = "https://store.steampowered.com/api/appdetails"
    resp = requests.get(url, params={"appids": appid, "cc": "pl"}, headers=HEADERS, timeout=10)
    app_data = resp.json().get(str(appid), {}).get("data", {})
    price_info = app_data.get("price_overview", {})
    return {
        "appid": int(appid),
        "name": app_data.get("name"),
        "type": app_data.get("type"),
        "currency": price_info.get("currency", "FREE"),
        "discount_percent": price_info.get("discount_percent", 0),
        "final_price": price_info.get("final", 0) / 100.0
    }

# 4. Dane HISTORYCZNE (szereg czasowy od premiery gry)
def get_historical_players(appid):
    url = f"https://steamcharts.com/app/{appid}/chart-data.json"
    resp = requests.get(url, headers=HEADERS, timeout=10)
    raw_series = resp.json()  # lista par [timestamp_ms, liczba_graczy]
    # Zwracamy 3 ostatnie punkty pomiarowe jako przykład
    return [
        {
            "appid": int(appid),
            "recorded_at": datetime.fromtimestamp(ts / 1000, tz=timezone.utc).isoformat(),
            "player_count": count
        }
        for ts, count in raw_series[-3:]
    ]

if __name__ == "__main__":
    print("--- Katalog Ubisoft (pierwsze 10 AppID) ---")
    ids = get_ubisoft_appids(limit=10)
    print(ids)

    sample_appid = "359550"  # Tom Clancy's Rainbow Six Siege
    time.sleep(0.5)

    print("\n--- 1. Odczyt LIVE (do wysłania na Kafkę) ---")
    print(get_live_players(sample_appid))

    print("\n--- 2. Metadane i promocja ---")
    print(get_store_metadata(sample_appid))

    print("\n--- 3. Próbka danych HISTORYCZNYCH ---")
    for row in get_historical_players(sample_appid):
        print(row)