import os
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlparse

import matplotlib
matplotlib.use("Agg")  # Tryb bez okna graficznego (do kontenera Docker)
import matplotlib.dates as mdates
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import pyarrow.dataset as ds
import pyarrow.fs as pafs
import seaborn as sns

S3_ENDPOINT = os.getenv("S3_ENDPOINT_URL", "http://rustfs:9000")
S3_ACCESS_KEY = os.getenv("S3_ACCESS_KEY", "ubisoftadmin")
S3_SECRET_KEY = os.getenv("S3_SECRET_KEY", "ubisoftsecret123")
REPORTS_DIR = Path(os.getenv("REPORTS_DIR", "/app/reports"))

sns.set_theme(style="whitegrid", context="talk")
plt.rcParams["figure.dpi"] = 300
plt.rcParams["savefig.dpi"] = 300
plt.rcParams["axes.titlesize"] = 14
plt.rcParams["axes.labelsize"] = 11


def build_s3_fs() -> pafs.S3FileSystem:
    parsed = urlparse(S3_ENDPOINT)
    endpoint_host = parsed.netloc or parsed.path
    scheme = parsed.scheme or "http"
    return pafs.S3FileSystem(
        access_key=S3_ACCESS_KEY,
        secret_key=S3_SECRET_KEY,
        endpoint_override=endpoint_host,
        scheme=scheme,
        region="us-east-1",
        force_virtual_addressing=False,
    )


def read_parquet_s3(s3: pafs.S3FileSystem, path: str, hive_partitioned: bool = True) -> pd.DataFrame | None:
    try:
        info = s3.get_file_info(path)
        if info.type == pafs.FileType.NotFound:
            print(f"[WARN] Ścieżka nie istnieje w RustFS: s3://{path}")
            return None
        dataset = ds.dataset(
            path,
            filesystem=s3,
            format="parquet",
            partitioning="hive" if hive_partitioned else None,
            ignore_prefixes=[".", "_"],
        )
        df = dataset.to_table().to_pandas()
        print(f"[OK] Wczytano s3://{path} -> {len(df)} wierszy")
        return df
    except Exception as exc:
        print(f"[WARN] Nie udało się odczytać s3://{path}: {exc}")
        return None


def short_name(name: str) -> str:
    return (
        name.replace("Tom Clancy's ", "")
        .replace("Assassin's Creed ", "AC: ")
        .replace("Ghost Recon ", "GR: ")
    )


# ==============================================================================
# WYKRES 1: Zasada Pareto (80/20) - koncentracja graczy w katalogu Ubisoftu
# ==============================================================================
def chart_pareto(history_df: pd.DataFrame, out_dir: Path) -> dict:
    game_stats = (
        history_df.groupby(["appid", "game_name", "franchise"], as_index=False)
        .agg(
            avg_peak=("peak_players", "mean"),
            max_peak=("peak_players", "max"),
            median_peak=("peak_players", "median"),
            min_peak=("peak_players", "min"),
            std_peak=("peak_players", "std"),
            days=("event_date", "count"),
        )
        .sort_values("avg_peak", ascending=False)
        .reset_index(drop=True)
    )
    game_stats["share_pct"] = game_stats["avg_peak"] / game_stats["avg_peak"].sum() * 100
    game_stats["cum_share_pct"] = game_stats["share_pct"].cumsum()
    game_stats["short_name"] = game_stats["game_name"].map(short_name)

    top_n = game_stats.head(12)

    fig, ax1 = plt.subplots(figsize=(13, 6.5))
    bars = ax1.bar(top_n["short_name"], top_n["avg_peak"], color="#1f77b4", alpha=0.88, label="Średni dzienny szczyt graczy")
    ax1.set_ylabel("Średni dzienny szczyt graczy (historycznie)", color="#1f77b4")
    ax1.tick_params(axis="x", rotation=35, labelsize=9.5)
    for lbl in ax1.get_xticklabels():
        lbl.set_ha("right")

    ax2 = ax1.twinx()
    ax2.plot(top_n["short_name"], top_n["cum_share_pct"], color="#d62728", marker="o", linewidth=2.5, label="Skumulowany udział (%)")
    ax2.axhline(80, color="gray", linestyle="--", linewidth=1.2, label="Próg 80% (Pareto)")
    ax2.set_ylabel("Skumulowany udział w bazie graczy (%)", color="#d62728")
    ax2.set_ylim(0, 108)
    ax2.grid(False)

    for i, val in enumerate(top_n["cum_share_pct"]):
        if i in (0, 2, 4, len(top_n) - 1):
            ax2.annotate(f"{val:.1f}%", (i, val), textcoords="offset points", xytext=(0, 7), ha="center", fontsize=9, color="#d62728", fontweight="bold")

    plt.title("Analiza Pareto: koncentracja graczy Ubisoftu (TOP 12 gier na Steam)")
    lines1, labels1 = ax1.get_legend_handles_labels()
    lines2, labels2 = ax2.get_legend_handles_labels()
    ax1.legend(lines1 + lines2, labels1 + labels2, loc="center right", fontsize=9.5)
    fig.tight_layout()
    fig.savefig(out_dir / "01_pareto_koncentracja_graczy.png")
    plt.close(fig)

    game_stats.to_csv(out_dir / "statystyki_gry.csv", index=False)

    top3_share = float(game_stats.head(3)["share_pct"].sum())
    top1_name = game_stats.iloc[0]["game_name"]
    top1_share = float(game_stats.iloc[0]["share_pct"])
    return {"top3_share_pct": top3_share, "top1_name": top1_name, "top1_share_pct": top1_share, "game_stats": game_stats}


# ==============================================================================
# WYKRES 2: Trendy czasowe i udział franczyz Ubisoftu w czasie
# ==============================================================================
def chart_franchise_trends(franchise_daily: pd.DataFrame, out_dir: Path) -> None:
    df = franchise_daily.copy()
    df["event_date"] = pd.to_datetime(df["event_date"])
    df["month_start"] = df["event_date"].dt.to_period("M").dt.to_timestamp()

    monthly = (
        df.groupby(["month_start", "franchise"], as_index=False)["franchise_total_peak"]
        .mean()
        .pivot(index="month_start", columns="franchise", values="franchise_total_peak")
        .fillna(0)
    )

    # Sortowanie kolumn według łącznej popularności (czytelniejszy wykres warstwowy)
    col_order = monthly.sum().sort_values(ascending=False).index.tolist()
    monthly = monthly[col_order]

    fig, ax = plt.subplots(figsize=(13, 6.2))
    palette = sns.color_palette("tab10", n_colors=len(col_order))
    ax.stackplot(
        monthly.index,
        [monthly[c] for c in col_order],
        labels=[c.replace("_", " ") for c in col_order],
        colors=palette,
        alpha=0.88,
    )
    ax.set_title("Zmiany aktywności graczy Ubisoftu w czasie w podziale na franczyzy (średnia miesięczna)")
    ax.set_xlabel("Okres (rok / miesiąc)")
    ax.set_ylabel("Średnia suma dziennych szczytów graczy")
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%Y-%m"))
    plt.xticks(rotation=30, ha="right")
    ax.legend(loc="upper left", ncol=2, fontsize=9.5, frameon=True)
    fig.tight_layout()
    fig.savefig(out_dir / "02_trendy_czasowe_franczyz.png")
    plt.close(fig)


# ==============================================================================
# WYKRES 3: Porównanie bieżącego ruchu LIVE z historyczną średnią i promocjami
# ==============================================================================
def chart_live_vs_history(live_cmp: pd.DataFrame, out_dir: Path) -> None:
    df = live_cmp.dropna(subset=["live_players", "hist_avg_peak"]).copy()
    df = df.sort_values("live_players", ascending=False).head(12).iloc[::-1]
    df["label"] = df.apply(
        lambda r: f"{short_name(r['game_name'])}" + (f" (-{int(r['discount_percent'])}%)" if pd.notna(r.get("discount_percent")) and r["discount_percent"] > 0 else ""),
        axis=1,
    )

    y = np.arange(len(df))
    height = 0.38

    fig, ax = plt.subplots(figsize=(13, 6.8))
    ax.barh(y + height / 2, df["hist_avg_peak"], height, label="Średnia historyczna (dzienny szczyt)", color="#9ecae1")
    ax.barh(y - height / 2, df["live_players"], height, label="Bieżąca liczba graczy (LIVE)", color="#08519c")

    ax.set_yticks(y)
    ax.set_yticklabels(df["label"], fontsize=10)
    ax.set_xlabel("Liczba jednoczesnych graczy (skala logarytmiczna)")
    ax.set_xscale("log")
    ax.set_title("Porównanie bieżącej aktywności LIVE z historyczną średnią (z oznaczeniem aktywnych promocji)")

    for idx, (_, row) in enumerate(df.iterrows()):
        ratio = row.get("ratio_vs_hist_avg")
        if pd.notna(ratio):
            x_pos = max(row["live_players"], row["hist_avg_peak"]) * 1.08
            color = "#2ca02c" if ratio >= 1.0 else "#555555"
            ax.text(x_pos, idx, f"{ratio:.2f}x śr. hist.", va="center", fontsize=8.8, color=color, fontweight="bold")

    ax.set_xlim(right=max(df["hist_avg_peak"].max(), df["live_players"].max()) * 3.2)
    ax.legend(loc="lower right", fontsize=10)
    fig.tight_layout()
    fig.savefig(out_dir / "03_live_vs_historia.png")
    plt.close(fig)

    live_cmp.to_csv(out_dir / "live_vs_historia.csv", index=False)


# ==============================================================================
# WYKRES 4: Identyfikacja anomalii (Z-Score) - szereg czasowy dla topowej gry
# ==============================================================================
def chart_anomalies(history_df: pd.DataFrame, anomalies_df: pd.DataFrame, out_dir: Path) -> None:
    # Wybierz grę o największej liczbie anomalii z top 5 pod względem popularności
    top5_ids = history_df.groupby("appid")["peak_players"].mean().nlargest(5).index.tolist()
    anom_top = anomalies_df[anomalies_df["appid"].isin(top5_ids)] if anomalies_df is not None else pd.DataFrame()

    if not anom_top.empty:
        target_appid = int(anom_top["appid"].value_counts().index[0])
    else:
        target_appid = int(top5_ids[0])

    g_hist = history_df[history_df["appid"] == target_appid].copy()
    g_hist["event_date"] = pd.to_datetime(g_hist["event_date"])
    g_hist = g_hist.sort_values("event_date")
    g_hist["rolling_30d"] = g_hist["peak_players"].rolling(30, min_periods=5).mean()
    game_title = g_hist["game_name"].iloc[0]

    g_anom = anomalies_df[anomalies_df["appid"] == target_appid].copy() if anomalies_df is not None else pd.DataFrame()
    if not g_anom.empty:
        g_anom["event_date"] = pd.to_datetime(g_anom["event_date"])

    fig, ax = plt.subplots(figsize=(13, 6))
    ax.plot(g_hist["event_date"], g_hist["peak_players"], color="#1f77b4", alpha=0.65, linewidth=1.3, label="Dzienny szczyt graczy")
    ax.plot(g_hist["event_date"], g_hist["rolling_30d"], color="#ff7f0e", linewidth=2.2, label="Średnia krocząca (30 dni)")

    if not g_anom.empty:
        spikes = g_anom[g_anom["anomaly_type"] == "SPIKE"]
        drops = g_anom[g_anom["anomaly_type"] == "DROP"]
        if not spikes.empty:
            ax.scatter(spikes["event_date"], spikes["peak_players"], color="#d62728", s=45, zorder=5, label=f"Anomalia SPIKE (z ≥ 2.5, n={len(spikes)})")
        if not drops.empty:
            ax.scatter(drops["event_date"], drops["peak_players"], color="#9467bd", marker="v", s=50, zorder=5, label=f"Anomalia DROP (z ≤ -2.5, n={len(drops)})")

    ax.set_title(f"Wykrywanie anomalii aktywności graczy (Z-Score, okno 30d): {game_title}")
    ax.set_xlabel("Data")
    ax.set_ylabel("Dzienny szczyt graczy")
    ax.legend(loc="upper right", fontsize=9.5)
    fig.tight_layout()
    fig.savefig(out_dir / "04_anomalie_zscore.png")
    plt.close(fig)


# ==============================================================================
# WYKRES 5: Efekt weekendu (Dni robocze vs Weekend) w podziale na franczyzy
# ==============================================================================
def chart_weekend_effect(history_df: pd.DataFrame, out_dir: Path) -> pd.DataFrame:
    wk = (
        history_df.groupby(["franchise", "is_weekend"], as_index=False)["peak_players"]
        .mean()
        .pivot(index="franchise", columns="is_weekend", values="peak_players")
        .rename(columns={False: "weekday_avg", True: "weekend_avg"})
        .dropna()
    )
    wk["uplift_pct"] = (wk["weekend_avg"] - wk["weekday_avg"]) / wk["weekday_avg"] * 100
    wk = wk.sort_values("uplift_pct", ascending=True).reset_index()

    fig, ax = plt.subplots(figsize=(11, 5.5))
    colors = ["#2ca02c" if v >= 0 else "#d62728" for v in wk["uplift_pct"]]
    bars = ax.barh(wk["franchise"].str.replace("_", " "), wk["uplift_pct"], color=colors, alpha=0.88)
    ax.axvline(0, color="black", linewidth=1)
    ax.set_xlabel("Zmiana średniej liczby graczy w weekend względem dni roboczych (%)")
    ax.set_title("Efekt weekendu: porównanie marek Ubisoftu (Sobota–Niedziela vs Poniedziałek–Piątek)")

    for bar, val in zip(bars, wk["uplift_pct"]):
        offset = 0.6 if val >= 0 else -0.6
        ha = "left" if val >= 0 else "right"
        ax.text(val + offset, bar.get_y() + bar.get_height() / 2, f"{val:+.1f}%", va="center", ha=ha, fontweight="bold", fontsize=10)

    ax.set_xlim(min(-5, wk["uplift_pct"].min() - 4), wk["uplift_pct"].max() + 5)
    fig.tight_layout()
    fig.savefig(out_dir / "05_efekt_weekendu_franczyzy.png")
    plt.close(fig)
    return wk


# ==============================================================================
# WYKRES 6: Ocena Metacritic / Promocje a relatywna kondycja gry (LIVE / średnia hist.)
# ==============================================================================
def chart_metacritic_and_sales(live_cmp: pd.DataFrame, out_dir: Path) -> float | None:
    df = live_cmp.dropna(subset=["metacritic_score", "hist_avg_peak"]).copy()
    if len(df) < 3:
        return None

    df["status"] = np.where(df["discount_percent"].fillna(0) > 0, "W promocji", "Cena regularna / F2P")
    corr = float(df["metacritic_score"].corr(np.log10(df["hist_avg_peak"].clip(lower=1))))

    fig, ax = plt.subplots(figsize=(11.5, 6))
    sns.scatterplot(
        data=df,
        x="metacritic_score",
        y="hist_avg_peak",
        hue="status",
        size="live_players",
        sizes=(80, 900),
        palette={"W promocji": "#d62728", "Cena regularna / F2P": "#1f77b4"},
        alpha=0.82,
        ax=ax,
    )
    ax.set_yscale("log")
    for _, row in df.iterrows():
        ax.annotate(
            short_name(row["game_name"]),
            (row["metacritic_score"], row["hist_avg_peak"]),
            textcoords="offset points",
            xytext=(6, 4),
            fontsize=8.5,
        )

    ax.set_title(f"Ocena Metacritic a długoterminowa popularność gier Ubisoftu (r = {corr:.2f})")
    ax.set_xlabel("Ocena krytyków Metacritic (0–100)")
    ax.set_ylabel("Średni dzienny szczyt graczy — historia (skala log)")
    ax.legend(title="Status cenowy / LIVE", loc="lower right", fontsize=9)
    fig.tight_layout()
    fig.savefig(out_dir / "06_metacritic_vs_popularnosc.png")
    plt.close(fig)
    return corr


# ==============================================================================
# RAPORT TEKSTOWY ZE STATYSTYKAMI POD PREZENTACJĘ (Markdown)
# ==============================================================================
def write_markdown_report(
    out_dir: Path,
    history_df: pd.DataFrame,
    live_cmp: pd.DataFrame | None,
    anomalies_df: pd.DataFrame | None,
    pareto_info: dict,
    weekend_df: pd.DataFrame,
    meta_corr: float | None,
) -> None:
    dates = pd.to_datetime(history_df["event_date"])
    lines = [
        "# Raport analityczny — Ubisoft na platformie Steam (Warstwa Gold / Silver)",
        f"Wygenerowano: `{datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}`",
        "",
        "## 1. Zakres i podsumowanie zbioru",
        f"- **Liczba analizowanych gier:** {history_df['appid'].nunique()}",
        f"- **Liczba franczyz (klucz partycjonowania):** {history_df['franchise'].nunique()}",
        f"- **Łączna liczba dziennych obserwacji historycznych (Silver):** {len(history_df):,}",
        f"- **Zakres dat historii:** `{dates.min().strftime('%Y-%m-%d')}` — `{dates.max().strftime('%Y-%m-%d')}`",
        "",
        "## 2. Kluczowe statystyki (do slajdów)",
        f"- **Zasada Pareto:** TOP 3 gry generują **{pareto_info['top3_share_pct']:.1f}%** całego średniego ruchu w analizowanym katalogu.",
        f"- **Lider katalogu:** *{pareto_info['top1_name']}* odpowiada samodzielnie za **{pareto_info['top1_share_pct']:.1f}%** bazy graczy.",
    ]

    if meta_corr is not None:
        lines.append(f"- **Korelacja Metacritic vs log(popularności):** $r = {meta_corr:.2f}$ (siła związku ocen krytyków z utrzymaniem graczy).")

    lines += ["", "### Statystyki per franczyza (średnia, mediana, min, max, odchylenie std.)"]
    fr_stats = (
        history_df.groupby("franchise", as_index=False)
        .agg(
            gry=("appid", "nunique"),
            srednia=("peak_players", "mean"),
            mediana=("peak_players", "median"),
            minimum=("peak_players", "min"),
            maksimum=("peak_players", "max"),
            odch_std=("peak_players", "std"),
        )
        .sort_values("srednia", ascending=False)
    )
    lines.append("| Franczyza | Liczba gier | Średni szczyt | Mediana | Min | Max | Odch. std. |")
    lines.append("| :--- | :---: | :---: | :---: | :---: | :---: | :---: |")
    for _, r in fr_stats.iterrows():
        lines.append(
            f"| {r['franchise'].replace('_', ' ')} | {int(r['gry'])} | {r['srednia']:,.1f} | "
            f"{r['mediana']:,.1f} | {int(r['minimum']):,} | {int(r['maksimum']):,} | {r['odch_std']:,.1f} |"
        )

    lines += ["", "### Efekt weekendu (Sobota–Niedziela vs Dni robocze)"]
    for _, r in weekend_df.sort_values("uplift_pct", ascending=False).iterrows():
        lines.append(f"- **{r['franchise'].replace('_', ' ')}:** `{r['uplift_pct']:+.1f}%` (dni robocze: {r['weekday_avg']:,.0f}, weekend: {r['weekend_avg']:,.0f})")

    if anomalies_df is not None and not anomalies_df.empty:
        spikes_cnt = int((anomalies_df["anomaly_type"] == "SPIKE").sum())
        drops_cnt = int((anomalies_df["anomaly_type"] == "DROP").sum())
        lines += [
            "",
            "## 3. Wykryte anomalie ($|z\\text{-score}| \\ge 2.5$, okno 30 dni)",
            f"- **Łącznie wykryto:** {len(anomalies_df)} dni anomalnych (**SPIKE:** {spikes_cnt}, **DROP:** {drops_cnt}).",
            "",
            "| Data | Gra | Typ | Szczyt dnia | Średnia 30d | Z-score |",
            "| :--- | :--- | :---: | :---: | :---: | :---: |",
        ]
        top_anom = anomalies_df.reindex(anomalies_df["z_score"].abs().sort_values(ascending=False).index).head(10)
        for _, r in top_anom.iterrows():
            lines.append(
                f"| {str(r['event_date'])[:10]} | {r['game_name']} | {r['anomaly_type']} | "
                f"{int(r['peak_players']):,} | {r['rolling_avg_30d']:,.1f} | {r['z_score']:+.2f} |"
            )

    if live_cmp is not None and not live_cmp.empty:
        on_sale = live_cmp[live_cmp["discount_percent"].fillna(0) > 0]
        lines += [
            "",
            "## 4. Porównanie LIVE vs Historia i aktualne promocje",
            f"- **Gry aktualnie na promocji Steam:** {len(on_sale)} z {len(live_cmp)}",
            f"- **Łącznie graczy ONLINE w chwili pomiaru:** {int(live_cmp['live_players'].sum()):,}",
            "",
            "| Gra | LIVE | Śr. hist. | Rekord (All-Time) | % rekordu | Zniżka | Cena |",
            "| :--- | :---: | :---: | :---: | :---: | :---: | :---: |",
        ]
        for _, r in live_cmp.sort_values("live_players", ascending=False).head(10).iterrows():
            disc = f"-{int(r['discount_percent'])}%" if pd.notna(r.get("discount_percent")) and r["discount_percent"] > 0 else "0%"
            price = "Free" if r.get("is_free") else (f"{r['final_price']:.2f} {r['currency']}" if pd.notna(r.get("final_price")) else "-")
            lines.append(
                f"| {r['game_name']} | {int(r['live_players']):,} | {r['hist_avg_peak']:,.0f} | "
                f"{int(r['all_time_peak']):,} | {r['pct_of_all_time_peak']:.1f}% | {disc} | {price} |"
            )

    report_path = out_dir / "raport_statystyki.md"
    report_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"[OK] Zapisano raport tekstowy: {report_path}")


def main() -> None:
    REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    s3 = build_s3_fs()

    history_df = read_parquet_s3(s3, "silver/players_history", hive_partitioned=True)
    franchise_daily = read_parquet_s3(s3, "gold/franchise_daily_summary", hive_partitioned=True)
    anomalies_df = read_parquet_s3(s3, "gold/anomalies", hive_partitioned=True)
    live_cmp = read_parquet_s3(s3, "gold/live_vs_history_comparison", hive_partitioned=False)

    if history_df is None or history_df.empty:
        print("[BŁĄD] Brak danych w warstwie Silver/Gold. Najpierw uruchom zadanie Spark: medallion_etl.py")
        return

    pareto_info = chart_pareto(history_df, REPORTS_DIR)

    if franchise_daily is not None and not franchise_daily.empty:
        chart_franchise_trends(franchise_daily, REPORTS_DIR)

    meta_corr = None
    if live_cmp is not None and not live_cmp.empty:
        chart_live_vs_history(live_cmp, REPORTS_DIR)
        meta_corr = chart_metacritic_and_sales(live_cmp, REPORTS_DIR)

    chart_anomalies(history_df, anomalies_df, REPORTS_DIR)
    weekend_df = chart_weekend_effect(history_df, REPORTS_DIR)

    write_markdown_report(REPORTS_DIR, history_df, live_cmp, anomalies_df, pareto_info, weekend_df, meta_corr)
    print(f"\n[GOTOWE] Wszystkie wykresy PNG i raport zapisano w: {REPORTS_DIR}")


if __name__ == "__main__":
    main()
