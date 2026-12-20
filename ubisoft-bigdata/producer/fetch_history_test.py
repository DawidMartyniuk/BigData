import json
import os
import time as pytime
from collections import defaultdict
from datetime import datetime, timezone
import requests

# APP_ID = 359550  # Tom Clancy's Rainbow Six Siege
# GAME_NAME = "Tom Clancy's Rainbow Six Siege"
# OUTPUT_FILE = os.path.join("data", "ubisoft_history_all.jsonl")

OUTPUT_DIR = os.path.join("data", "history")
SKIP_EXISTING = True  # fales jeśli pobrać jesze raz 


POPULAR_UBISOFT_GAMES = [
    # Tom Clancy's
    {"appid": 359550, "name": "Tom Clancy's Rainbow Six Siege", "franchise": "Tom_Clancys"},
    {"appid": 2221490, "name": "Tom Clancy's The Division 2", "franchise": "Tom_Clancys"},
    {"appid": 365590, "name": "Tom Clancy's The Division", "franchise": "Tom_Clancys"},
    {"appid": 460930, "name": "Tom Clancy's Ghost Recon Wildlands", "franchise": "Tom_Clancys"},
    {"appid": 2231380, "name": "Tom Clancy's Ghost Recon Breakpoint", "franchise": "Tom_Clancys"},
    # Assassin's Creed
    {"appid": 812140, "name": "Assassin's Creed Odyssey", "franchise": "Assassins_Creed"},
    {"appid": 582160, "name": "Assassin's Creed Origins", "franchise": "Assassins_Creed"},
    {"appid": 2208920, "name": "Assassin's Creed Valhalla", "franchise": "Assassins_Creed"},
    {"appid": 289650, "name": "Assassin's Creed Unity", "franchise": "Assassins_Creed"},
    {"appid": 242050, "name": "Assassin's Creed IV Black Flag", "franchise": "Assassins_Creed"},
    {"appid": 368500, "name": "Assassin's Creed Syndicate", "franchise": "Assassins_Creed"},
    {"appid": 3035570, "name": "Assassin's Creed Mirage", "franchise": "Assassins_Creed"},
    {"appid": 3159330, "name": "Assassin's Creed Shadows", "franchise": "Assassins_Creed"},
    # Far Cry
    {"appid": 552520, "name": "Far Cry 5", "franchise": "Far_Cry"},
    {"appid": 2369390, "name": "Far Cry 6", "franchise": "Far_Cry"},
    {"appid": 298110, "name": "Far Cry 4", "franchise": "Far_Cry"},
    {"appid": 220240, "name": "Far Cry 3", "franchise": "Far_Cry"},
    {"appid": 371660, "name": "Far Cry Primal", "franchise": "Far_Cry"},
    # Pozostałe główne marki
    {"appid": 304390, "name": "For Honor", "franchise": "For_Honor"},
    {"appid": 447040, "name": "Watch_Dogs 2", "franchise": "Watch_Dogs"},
    {"appid": 916440, "name": "Anno 1800", "franchise": "Anno"},
]
def fetch_game_history(session: requests.Session, game: dict) -> list[dict]:
    appid = game["appid"]
    url = f"https://steamcharts.com/app/{appid}/chart-data.json"
    HEADERS = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
        "Referer": f"https://steamcharts.com/app/{appid}",
    }

    try:
        response = requests.get(url, headers=HEADERS, timeout=15)
        response.raise_for_status()
        raw_data = response.json()
    except requests.RequestException as e:
        print(f"Błąd podczas pobierania danych: {e}")
        return
    
    daily_buckets = defaultdict(list)
    for ts_ms, count in raw_data:
        if count is not None:
            date_str = datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc).strftime("%Y-%m-%d")
            daily_buckets[date_str].append(int(count))

    records = []
    for date_str in sorted(daily_buckets.keys()):
        counts = daily_buckets[date_str]
        records.append({
            "appid": appid,
            "game_name": game["name"],
            "franchise": game["franchise"],
            "date": date_str,
            "peak_players": max(counts),
            "avg_players": round(sum(counts) / len(counts), 2),
            "samples_count": len(counts),
            "source": "steamcharts_history",
        })
    return records
def main() -> None:
    BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))  # ubisoft-bigdata
    DATA_DIR = os.path.join(BASE_DIR, "data", "history")
    os.makedirs(DATA_DIR, exist_ok=True)

    total_files = 0
    total_records = 0

    with requests.Session() as session:
        for idx, game in enumerate(POPULAR_UBISOFT_GAMES, start=1):
            appid = game["appid"]
            file_path = os.path.join(DATA_DIR, f"{appid}.jsonl")

            if SKIP_EXISTING and os.path.exists(file_path) and os.path.getsize(file_path) > 0:
                print(f"[{idx}/{len(POPULAR_UBISOFT_GAMES)}] Pomijam (już istnieje): {game['name']} -> {file_path}")
                continue

            print(f"[{idx}/{len(POPULAR_UBISOFT_GAMES)}] Pobieranie: {game['name']} ({appid})...")
            try:
                records = fetch_game_history(session, game)
                with open(file_path, "w", encoding="utf-8") as f:
                    for rec in records:
                        f.write(json.dumps(rec, ensure_ascii=False) + "\n")

                total_files += 1
                total_records += len(records)
                print(f"   -> Zapisano {len(records)} dni do {file_path}")
            except requests.RequestException as e:
                print(f"   -> Błąd dla {game['name']}: {e}")

            pytime.sleep(1.5)

    print(f"\nGotowe! Utworzono {total_files} nowych plików (łącznie {total_records} rekordów) w katalogu: {DATA_DIR}")


if __name__ == "__main__":
    main()