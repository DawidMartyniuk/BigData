import json
import logging
import os
import signal
import threading
import time as pytime
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

import requests
from kafka import KafkaProducer
from kafka.errors import KafkaError, KafkaTimeoutError
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from games import GAMES


def env_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


# Konfiguracja ze zmiennych środowiskowych
KAFKA_BOOTSTRAP_SERVERS = [
    s.strip()
    for s in os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092").split(",")
    if s.strip()
]
TOPIC_PLAYERS_LIVE = os.getenv("TOPIC_PLAYERS_LIVE", "ubisoft.players.live")
TOPIC_PLAYERS_HISTORY = os.getenv("TOPIC_PLAYERS_HISTORY", "ubisoft.players.history")
TOPIC_STORE_METADATA = os.getenv("TOPIC_STORE_METADATA", "ubisoft.store.metadata")

LIVE_POLL_INTERVAL_SECONDS = int(os.getenv("LIVE_POLL_INTERVAL_SECONDS", "300"))
METADATA_POLL_INTERVAL_SECONDS = int(os.getenv("METADATA_POLL_INTERVAL_SECONDS", "3600"))
LIVE_REQUEST_DELAY_SECONDS = float(os.getenv("LIVE_REQUEST_DELAY_SECONDS", "0.5"))
METADATA_REQUEST_DELAY_SECONDS = float(os.getenv("METADATA_REQUEST_DELAY_SECONDS", "1.5"))
HISTORY_REQUEST_DELAY_SECONDS = float(os.getenv("HISTORY_REQUEST_DELAY_SECONDS", "1.5"))
STORE_COUNTRY_CODE = os.getenv("STORE_COUNTRY_CODE", "pl")

ENABLE_HISTORY_BACKFILL = env_bool("ENABLE_HISTORY_BACKFILL", True)
FORCE_HISTORY_RESEND = env_bool("FORCE_HISTORY_RESEND", False)

DATA_DIR = Path(os.getenv("DATA_DIR", "/app/data"))
HISTORY_CACHE_DIR = DATA_DIR / "history"
HISTORY_STATE_DIR = DATA_DIR / "state"

LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()

logging.basicConfig(
    level=LOG_LEVEL,
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("ubisoft-producer")

stop_event = threading.Event()


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def handle_stop(signum, _frame) -> None:
    logger.info("Otrzymano sygnał %s — kończenie pracy kontenera...", signum)
    stop_event.set()


def build_http_session() -> requests.Session:
    retry_policy = Retry(
        total=4,
        connect=4,
        read=4,
        status=4,
        backoff_factor=1.5,
        status_forcelist=[408, 429, 500, 502, 503, 504],
        allowed_methods=["GET", "HEAD", "OPTIONS"],
        raise_on_status=False,
    )
    adapter = HTTPAdapter(max_retries=retry_policy)
    session = requests.Session()
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    session.headers.update(
        {
            "User-Agent": (
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) "
                "Chrome/131.0.0.0 Safari/537.36"
            )
        }
    )
    return session


class KafkaIngestor:
    """Wrapper na KafkaProducer (kafka-python 3.x) z automatycznym reconnectem."""

    def __init__(self, bootstrap_servers: list[str]) -> None:
        self.bootstrap_servers = bootstrap_servers
        self.producer: KafkaProducer | None = None

    def connect(self) -> bool:
        delay = 2.0
        while not stop_event.is_set():
            try:
                logger.info("Łączenie z Apache Kafka: %s", self.bootstrap_servers)
                producer = KafkaProducer(
                    bootstrap_servers=self.bootstrap_servers,
                    key_serializer=lambda k: str(k).encode("utf-8"),
                    value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
                    acks="all",
                    enable_idempotence=True,
                    retries=5,
                    retry_backoff_ms=500,
                    bootstrap_timeout_ms=15000,
                    request_timeout_ms=15000,
                    delivery_timeout_ms=45000,
                    linger_ms=50,
                )
                self.producer = producer
                logger.info("Połączono z Apache Kafka.")
                return True
            except (KafkaTimeoutError, KafkaError, OSError) as exc:
                logger.warning(
                    "Brak połączenia z Kafką (%s). Ponowna próba za %.0f s...",
                    exc,
                    delay,
                )
                stop_event.wait(delay)
                delay = min(delay * 2, 30.0)
        return False

    def reset_connection(self) -> None:
        if self.producer is not None:
            try:
                self.producer.close(timeout=5)
            except Exception:
                pass
            finally:
                self.producer = None

    def send_batch(
        self,
        topic: str,
        items: list[tuple[str, dict]],
        chunk_size: int = 200,
        max_attempts: int = 4,
    ) -> bool:
        if not items:
            return True

        for start in range(0, len(items), chunk_size):
            if stop_event.is_set():
                return False

            chunk = items[start : start + chunk_size]
            sent_chunk = False
            backoff = 2.0

            for attempt in range(1, max_attempts + 1):
                if stop_event.is_set():
                    return False

                if self.producer is None and not self.connect():
                    return False

                try:
                    futures = [
                        self.producer.send(topic, key=key, value=payload)
                        for key, payload in chunk
                    ]
                    self.producer.flush(timeout=30)
                    for future in futures:
                        future.get(timeout=20)
                    sent_chunk = True
                    break
                except (KafkaTimeoutError, KafkaError, OSError) as exc:
                    logger.warning(
                        "Błąd wysyłki paczki do topicu '%s' (próba %d/%d): %s. "
                        "Odtwarzanie połączenia z Kafką za %.0f s...",
                        topic,
                        attempt,
                        max_attempts,
                        exc,
                        backoff,
                    )
                    self.reset_connection()
                    stop_event.wait(backoff)
                    backoff = min(backoff * 2, 30.0)

            if not sent_chunk:
                logger.error(
                    "Nie udało się wysłać paczki (%d rekordów) do topicu '%s' po %d próbach.",
                    len(chunk),
                    topic,
                    max_attempts,
                )
                return False

        return True

    def close(self) -> None:
        if self.producer is not None:
            try:
                self.producer.flush(timeout=10)
            except Exception:
                pass
            try:
                self.producer.close(timeout=10)
            except Exception:
                pass
            self.producer = None


def load_cached_history(file_path: Path) -> list[dict]:
    records: list[dict] = []
    with file_path.open("r", encoding="utf-8") as f:
        for line_no, line in enumerate(f, start=1):
            line = line.strip()
            if not line:
                continue
            try:
                rec = json.loads(line)
                rec.setdefault("event_type", "players_history_daily")
                rec.setdefault("ingested_at_utc", utc_now_iso())
                records.append(rec)
            except json.JSONDecodeError:
                logger.warning("Pominięto uszkodzoną linię %d w %s", line_no, file_path)
    return records


def fetch_and_cache_history(session: requests.Session, game: dict) -> list[dict]:
    appid = game["appid"]
    url = f"https://steamcharts.com/app/{appid}/chart-data.json"
    resp = session.get(
        url,
        headers={"Referer": f"https://steamcharts.com/app/{appid}"},
        timeout=(5, 20),
    )
    resp.raise_for_status()
    raw_data = resp.json()

    if not isinstance(raw_data, list):
        raise ValueError(f"Nieoczekiwany format historii dla appid={appid}: {type(raw_data)}")

    daily_buckets: dict[str, list[int]] = defaultdict(list)
    for point in raw_data:
        if isinstance(point, list) and len(point) == 2:
            ts_ms, count = point
            if ts_ms is not None and count is not None:
                date_str = datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc).strftime(
                    "%Y-%m-%d"
                )
                daily_buckets[date_str].append(int(count))

    ingested_at = utc_now_iso()
    records = []
    for date_str in sorted(daily_buckets.keys()):
        counts = daily_buckets[date_str]
        records.append(
            {
                "event_type": "players_history_daily",
                "appid": appid,
                "game_name": game["name"],
                "franchise": game["franchise"],
                "date": date_str,
                "peak_players": max(counts),
                "avg_players": round(sum(counts) / len(counts), 2),
                "samples_count": len(counts),
                "ingested_at_utc": ingested_at,
                "source": "steamcharts_history",
            }
        )

    HISTORY_CACHE_DIR.mkdir(parents=True, exist_ok=True)
    target_path = HISTORY_CACHE_DIR / f"{appid}.jsonl"
    tmp_path = HISTORY_CACHE_DIR / f"{appid}.jsonl.tmp"
    with tmp_path.open("w", encoding="utf-8") as f:
        for rec in records:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")
    tmp_path.replace(target_path)

    return records


def run_history_backfill(session: requests.Session, ingestor: KafkaIngestor) -> None:
    HISTORY_CACHE_DIR.mkdir(parents=True, exist_ok=True)
    HISTORY_STATE_DIR.mkdir(parents=True, exist_ok=True)

    logger.info("Start backfillu historii dla %d gier...", len(GAMES))
    sent_games = 0
    skipped_games = 0
    failed_games = 0

    for idx, game in enumerate(GAMES, start=1):
        if stop_event.is_set():
            break

        appid = game["appid"]
        cache_file = HISTORY_CACHE_DIR / f"{appid}.jsonl"
        done_marker = HISTORY_STATE_DIR / f"{appid}.done"

        if done_marker.exists() and not FORCE_HISTORY_RESEND:
            skipped_games += 1
            logger.info("[%d/%d] Historia już wysłana (pomijam): %s", idx, len(GAMES), game["name"])
            continue

        try:
            if cache_file.exists() and cache_file.stat().st_size > 0:
                logger.info(
                    "[%d/%d] Odczyt historii z cache: %s (%s)",
                    idx,
                    len(GAMES),
                    game["name"],
                    cache_file,
                )
                records = load_cached_history(cache_file)
            else:
                logger.info(
                    "[%d/%d] Pobieranie historii ze SteamCharts: %s (%d)",
                    idx,
                    len(GAMES),
                    game["name"],
                    appid,
                )
                records = fetch_and_cache_history(session, game)
                stop_event.wait(HISTORY_REQUEST_DELAY_SECONDS)

            if not records:
                logger.warning("Brak rekordów historycznych dla %s (%d)", game["name"], appid)
                continue

            batch = [(str(appid), rec) for rec in records]
            if ingestor.send_batch(TOPIC_PLAYERS_HISTORY, batch):
                done_marker.write_text(utc_now_iso() + "\n", encoding="utf-8")
                sent_games += 1
                logger.info(
                    "   -> Wysłano %d dni historii na topic '%s'.",
                    len(records),
                    TOPIC_PLAYERS_HISTORY,
                )
            else:
                failed_games += 1
        except (requests.RequestException, ValueError, OSError) as exc:
            failed_games += 1
            logger.error("Błąd backfillu dla %s (%d): %s", game["name"], appid, exc)
            stop_event.wait(HISTORY_REQUEST_DELAY_SECONDS)

    logger.info(
        "Zakończono backfill historii | wysłane=%d, pominięte=%d, błędy=%d",
        sent_games,
        skipped_games,
        failed_games,
    )


def fetch_live_players(session: requests.Session, game: dict) -> dict | None:
    appid = game["appid"]
    url = "https://api.steampowered.com/ISteamUserStats/GetNumberOfCurrentPlayers/v1/"
    resp = session.get(url, params={"appid": appid}, timeout=(5, 15))
    resp.raise_for_status()

    body = resp.json().get("response", {})
    if body.get("result") != 1 or body.get("player_count") is None:
        logger.warning("Niekompletna odpowiedź LIVE dla %s (%d): %s", game["name"], appid, body)
        return None

    now_iso = utc_now_iso()
    return {
        "event_type": "players_live",
        "appid": appid,
        "game_name": game["name"],
        "franchise": game["franchise"],
        "player_count": int(body["player_count"]),
        "observed_at_utc": now_iso,
        "ingested_at_utc": now_iso,
        "source": "steam_web_api",
    }


def fetch_store_metadata(session: requests.Session, game: dict) -> dict | None:
    appid = game["appid"]
    url = "https://store.steampowered.com/api/appdetails"
    resp = session.get(
        url,
        params={"appids": appid, "cc": STORE_COUNTRY_CODE, "l": "english"},
        timeout=(5, 15),
    )
    resp.raise_for_status()

    entry = resp.json().get(str(appid), {})
    if not entry.get("success"):
        logger.warning("Brak danych appdetails dla %s (%d).", game["name"], appid)
        return None

    data = entry.get("data", {})
    is_free = bool(data.get("is_free", False))
    po = data.get("price_overview")

    if is_free or not po:
        currency = "FREE" if is_free else None
        initial_price = 0.0 if is_free else None
        final_price = 0.0 if is_free else None
        discount_percent = 0
        price_formatted = "Free" if is_free else None
    else:
        currency = po.get("currency")
        initial_price = round(po["initial"] / 100.0, 2) if po.get("initial") is not None else None
        final_price = round(po["final"] / 100.0, 2) if po.get("final") is not None else None
        discount_percent = int(po.get("discount_percent", 0))
        price_formatted = po.get("final_formatted")

    now_iso = utc_now_iso()
    return {
        "event_type": "store_metadata",
        "appid": appid,
        "game_name": game["name"],
        "store_name": data.get("name"),
        "franchise": game["franchise"],
        "app_type": data.get("type"),
        "is_free": is_free,
        "currency": currency,
        "initial_price": initial_price,
        "final_price": final_price,
        "discount_percent": discount_percent,
        "price_formatted": price_formatted,
        "release_date_raw": data.get("release_date", {}).get("date"),
        "genres": [g.get("description") for g in data.get("genres", []) if g.get("description")],
        "metacritic_score": data.get("metacritic", {}).get("score"),
        "country_code": STORE_COUNTRY_CODE.upper(),
        "observed_at_utc": now_iso,
        "ingested_at_utc": now_iso,
        "source": "steam_store_api",
    }


def run_live_cycle(session: requests.Session, ingestor: KafkaIngestor) -> None:
    started = pytime.monotonic()
    ok = 0
    failed = 0

    for game in GAMES:
        if stop_event.is_set():
            break

        try:
            event = fetch_live_players(session, game)
            if event and ingestor.send_batch(TOPIC_PLAYERS_LIVE, [(str(game["appid"]), event)]):
                ok += 1
            else:
                failed += 1
        except (requests.RequestException, ValueError) as exc:
            failed += 1
            logger.warning("Błąd LIVE dla %s (%d): %s", game["name"], game["appid"], exc)

        stop_event.wait(LIVE_REQUEST_DELAY_SECONDS)

    elapsed = pytime.monotonic() - started
    logger.info(
        "Cykl LIVE zakończony | ok=%d, błędy=%d, czas=%.1f s, następny za %d s",
        ok,
        failed,
        elapsed,
        LIVE_POLL_INTERVAL_SECONDS,
    )


def run_metadata_cycle(session: requests.Session, ingestor: KafkaIngestor) -> None:
    started = pytime.monotonic()
    ok = 0
    failed = 0

    for game in GAMES:
        if stop_event.is_set():
            break

        try:
            event = fetch_store_metadata(session, game)
            if event and ingestor.send_batch(TOPIC_STORE_METADATA, [(str(game["appid"]), event)]):
                ok += 1
            else:
                failed += 1
        except (requests.RequestException, ValueError) as exc:
            failed += 1
            logger.warning("Błąd METADATA dla %s (%d): %s", game["name"], game["appid"], exc)

        stop_event.wait(METADATA_REQUEST_DELAY_SECONDS)

    elapsed = pytime.monotonic() - started
    logger.info(
        "Cykl METADATA zakończony | ok=%d, błędy=%d, czas=%.1f s, następny za %d s",
        ok,
        failed,
        elapsed,
        METADATA_POLL_INTERVAL_SECONDS,
    )


def main() -> None:
    signal.signal(signal.SIGTERM, handle_stop)
    signal.signal(signal.SIGINT, handle_stop)

    logger.info(
        "Start Ubisoft Steam Ingestor | gry=%d | kafka=%s | live=%ds | metadata=%ds | backfill=%s",
        len(GAMES),
        KAFKA_BOOTSTRAP_SERVERS,
        LIVE_POLL_INTERVAL_SECONDS,
        METADATA_POLL_INTERVAL_SECONDS,
        ENABLE_HISTORY_BACKFILL,
    )

    ingestor = KafkaIngestor(KAFKA_BOOTSTRAP_SERVERS)
    if not ingestor.connect():
        return

    next_metadata_at = 0.0
    next_live_at = 0.0

    with build_http_session() as session:
        try:
            if ENABLE_HISTORY_BACKFILL:
                run_history_backfill(session, ingestor)

            while not stop_event.is_set():
                now = pytime.monotonic()

                if now >= next_metadata_at:
                    run_metadata_cycle(session, ingestor)
                    next_metadata_at = pytime.monotonic() + METADATA_POLL_INTERVAL_SECONDS

                if stop_event.is_set():
                    break

                if pytime.monotonic() >= next_live_at:
                    run_live_cycle(session, ingestor)
                    next_live_at = pytime.monotonic() + LIVE_POLL_INTERVAL_SECONDS

                sleep_seconds = max(1.0, min(next_live_at, next_metadata_at) - pytime.monotonic())
                stop_event.wait(sleep_seconds)
        finally:
            ingestor.close()
            logger.info("Producent zatrzymany poprawnie.")


if __name__ == "__main__":
    main()
