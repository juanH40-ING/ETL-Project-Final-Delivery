"""Static analytical report (point-in-time) built ONLY from queries against the validated star schema.

Outputs (reports/static_output/): 7 PNG charts, mobility_analytical_report.md and a self-contained
mobility_analytical_report.html. Regenerate with:  python -m reports.generate_static_report
"""
import base64
import json
import logging
import re
import sqlite3
from datetime import datetime
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

from src.utils.config import DB_PATH, MODEL_PATH, REPORT_OUTPUT_DIR

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

PURPLE, LILAC, RED, GREY = "#6A4C93", "#8E6CC3", "#C0392B", "#7f8c8d"

Q = {
    "annual": "SELECT * FROM vw_resumen_anual_gravedad",
    "hour": """SELECT franja_horaria, hora_hecho, COUNT(*) AS n, ROUND(100.0*AVG(es_grave),2) AS tasa
               FROM vw_siniestros_analitico GROUP BY franja_horaria, hora_hecho ORDER BY hora_hecho""",
    "weekday": """SELECT nombre_dia, es_fin_de_semana, COUNT(*) AS n, ROUND(100.0*AVG(es_grave),2) AS tasa
                  FROM vw_siniestros_analitico GROUP BY nombre_dia, es_fin_de_semana""",
    "rain": """SELECT condicion_lluvia, COUNT(*) AS n, ROUND(100.0*AVG(es_grave),2) AS tasa
               FROM vw_siniestros_analitico GROUP BY condicion_lluvia""",
    "vehicle": """SELECT vehiculos_implicados, COUNT(*) AS n, ROUND(100.0*AVG(es_grave),2) AS tasa
                  FROM vw_siniestros_analitico GROUP BY vehiculos_implicados HAVING COUNT(*) >= 200
                  ORDER BY tasa DESC LIMIT 10""",
    "clase": """SELECT clase_accidente, COUNT(*) AS n, ROUND(100.0*AVG(es_grave),2) AS tasa
               FROM vw_siniestros_analitico GROUP BY clase_accidente HAVING COUNT(*) >= 200 ORDER BY tasa DESC""",
    "risk": "SELECT * FROM vw_riesgo_por_vehiculo_clima LIMIT 10",
    "victims": "SELECT * FROM dim_victimas_historico ORDER BY total_2004_2021 DESC",
    "quality": "SELECT run_id, executed_at, row_count, passed, critical_failed, warnings_failed FROM dq_validation_log ORDER BY validation_id DESC LIMIT 1",
    "runlog": "SELECT * FROM etl_run_log ORDER BY executed_at DESC LIMIT 1",
}


def _safe(conn, sql):
    try:
        return pd.read_sql(sql, conn)
    except Exception as exc:
        logger.warning(f"Query failed ({exc}); section will be skipped.")
        return pd.DataFrame()


def _save(fig, path: Path):
    fig.tight_layout()
    fig.savefig(path, dpi=140)
    plt.close(fig)
    return path


def generate_analytical_report(db_path: Path = DB_PATH, output_dir: Path = REPORT_OUTPUT_DIR) -> Path:
    output_dir.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path)
    try:
        d = {k: _safe(conn, q) for k, q in Q.items()}
    finally:
        conn.close()
    annual, hour, weekday, rain, vehicle, clase, risk, victims = (
        d[k] for k in ["annual", "hour", "weekday", "rain", "vehicle", "clase", "risk", "victims"])
    if annual.empty:
        raise RuntimeError("The warehouse is empty - run the ETL pipeline first.")

    charts: dict[str, Path] = {}
    total = int(annual["total_siniestros"].sum())
    severe = int(annual["total_graves"].sum())
    rate = 100.0 * severe / max(total, 1)

    # 1. volume + severity by year
    fig, ax = plt.subplots(figsize=(9, 4.5))
    ax.bar(annual["anio"].astype(str), annual["total_siniestros"], color=LILAC, label="Incidents")
    ax.set_ylabel("Incidents"); ax.set_xlabel("Year")
    ax2 = ax.twinx()
    ax2.plot(annual["anio"].astype(str), annual["tasa_gravedad_pct"], color=RED, marker="o", label="Severe rate (%)")
    ax2.set_ylabel("Severe rate (%)")
    ax.set_title("Incidents and severe-crash rate per year")
    charts["annual"] = _save(fig, output_dir / "annual_severity_rate.png")

    # 2. hour of day
    if not hour.empty:
        fig, ax = plt.subplots(figsize=(9, 4.5))
        ax.bar(hour["hora_hecho"], hour["tasa"], color=PURPLE)
        ax.axhline(rate, color=RED, ls="--", label=f"Overall {rate:.1f}%")
        ax.set_xlabel("Hour of day (default 12 when the source has no hour)"); ax.set_ylabel("Severe rate (%)")
        ax.set_title("Severity by hour of day"); ax.legend()
        charts["hour"] = _save(fig, output_dir / "severity_by_hour.png")

    # 3. weekday
    if not weekday.empty:
        order = ["Lunes", "Martes", "Miércoles", "Jueves", "Viernes", "Sábado", "Domingo"]
        w = weekday.set_index("nombre_dia").reindex([o for o in order if o in set(weekday["nombre_dia"])])
        fig, ax = plt.subplots(figsize=(8, 4))
        ax.bar(w.index, w["tasa"], color=[RED if x else PURPLE for x in w["es_fin_de_semana"]])
        ax.set_ylabel("Severe rate (%)"); ax.set_title("Severity by weekday (red = weekend)")
        charts["weekday"] = _save(fig, output_dir / "severity_by_weekday.png")

    # 4. vehicle type
    if not vehicle.empty:
        fig, ax = plt.subplots(figsize=(9, 5))
        ax.barh(vehicle["vehiculos_implicados"][::-1], vehicle["tasa"][::-1], color=LILAC)
        ax.set_xlabel("Severe rate (%)"); ax.set_title("Highest severity by vehicle type (n >= 200)")
        charts["vehicle"] = _save(fig, output_dir / "severity_by_vehicle.png")

    # 5. top vehicle x class x rain combinations (view)
    if not risk.empty:
        fig, ax = plt.subplots(figsize=(10, 5))
        labels = risk["vehiculos_implicados"] + " | " + risk["clase_accidente"] + " | " + risk["condicion_lluvia"]
        ax.barh(labels[::-1], risk["tasa_gravedad_pct"][::-1], color=PURPLE)
        ax.set_xlabel("Severe rate (%)"); ax.set_title("Top risk combinations (vehicle | class | rain)")
        charts["risk"] = _save(fig, output_dir / "top_risk_combinations.png")

    # 6. Source 2: historical victims
    if not victims.empty:
        fig, ax = plt.subplots(figsize=(8, 4.5))
        ax.bar(victims["condicion_victima"], victims["total_2004_2021"], color=PURPLE)
        ax.set_ylabel("Deaths 2004-2021"); ax.set_title("Historical traffic deaths by victim condition (Source 2)")
        plt.setp(ax.get_xticklabels(), rotation=30, ha="right")
        charts["victims"] = _save(fig, output_dir / "historical_victims.png")

    # 7. model performance
    metrics = {}
    mp = MODEL_PATH.parent / "metrics.json"
    if mp.exists():
        metrics = json.loads(mp.read_text(encoding="utf-8"))
        keys = ["accuracy", "precision", "recall", "f1_score", "roc_auc"]
        fig, ax = plt.subplots(figsize=(7, 4))
        ax.bar(keys, [metrics.get(k, 0) for k in keys], color=LILAC)
        ax.set_ylim(0, 1); ax.set_title("Severity model - hold-out metrics")
        for i, k in enumerate(keys):
            ax.text(i, metrics.get(k, 0) + 0.02, f"{metrics.get(k, 0):.2f}", ha="center")
        charts["model"] = _save(fig, output_dir / "model_metrics.png")

    # ---------------- computed insights ----------------
    ins = []
    worst, best = annual.loc[annual["tasa_gravedad_pct"].idxmax()], annual.loc[annual["tasa_gravedad_pct"].idxmin()]
    first, last = annual.iloc[0], annual.iloc[-1]
    if len(annual) < 2:
        ins.append(f"**Trend.** Only one year ({int(first['anio'])}) is loaded, so no trend can be computed.")
    else:
        ins.append(f"**Trend.** The severe-crash rate ranged from {best['tasa_gravedad_pct']:.1f}% ({int(best['anio'])}) to "
                   f"{worst['tasa_gravedad_pct']:.1f}% ({int(worst['anio'])}); it moved from {first['tasa_gravedad_pct']:.1f}% in "
                   f"{int(first['anio'])} to {last['tasa_gravedad_pct']:.1f}% in {int(last['anio'])}.")
    if not hour.empty and hour["hora_hecho"].nunique() > 1:
        top = hour[hour["n"] >= 50].sort_values("tasa", ascending=False).head(1)
        if not top.empty:
            ins.append(f"**Time of day.** Hour {int(top.iloc[0]['hora_hecho'])}:00 has the highest severe rate "
                       f"({top.iloc[0]['tasa']:.1f}% over {int(top.iloc[0]['n']):,} incidents).")
    elif not hour.empty:
        ins.append("**Time of day.** The source has no usable hour of day (all events fall in one hour bucket), so "
                   "hour-based conclusions are not supported by this dataset.")
    if not weekday.empty:
        we = weekday[weekday["es_fin_de_semana"] == 1]; wd = weekday[weekday["es_fin_de_semana"] == 0]
        if not we.empty and not wd.empty:
            r_we = (we["tasa"] * we["n"]).sum() / we["n"].sum(); r_wd = (wd["tasa"] * wd["n"]).sum() / wd["n"].sum()
            ins.append(f"**Weekend effect.** Severe rate is {r_we:.1f}% on weekends vs {r_wd:.1f}% on weekdays "
                       f"({r_we - r_wd:+.1f} pp).")
    if len(rain) == 2:
        r = rain.set_index("condicion_lluvia")["tasa"]
        if "Con lluvia" in r and "Seco / Llovizna leve" in r:
            ins.append(f"**Weather.** Rain-hour profile: {r['Con lluvia']:.1f}% vs {r['Seco / Llovizna leve']:.1f}% in dry hours. "
                       "Caution: weather is an hour-of-day climatological profile, not the weather of each crash date, "
                       "so this is a weak proxy and must not be read as causal.")
    if not vehicle.empty:
        v = vehicle.iloc[0]
        ins.append(f"**Vehicle profile.** `{v['vehiculos_implicados']}` has the highest severe rate ({v['tasa']:.1f}%, n={int(v['n']):,}).")
    if not clase.empty:
        c = clase.iloc[0]
        ins.append(f"**Crash class.** `{c['clase_accidente']}` is the most severe class ({c['tasa']:.1f}%, n={int(c['n']):,}).")
    if not victims.empty:
        vt = victims["total_2004_2021"].sum()
        v0 = victims.iloc[0]
        ins.append(f"**Historical victims (Source 2).** {int(vt):,} deaths in 2004-2021; `{v0['condicion_victima']}` is the largest group "
                   f"({v0['participacion_pct']:.1f}%). Vulnerable users (pedestrians, motorcyclists, cyclists) weigh most.")
    if metrics:
        t = metrics.get("temporal_holdout")
        ins.append(f"**Model.** On the hold-out set the pipeline reaches ROC-AUC {metrics.get('roc_auc', float('nan')):.2f}, "
                   f"recall {metrics.get('recall', float('nan')):.2f} and precision {metrics.get('precision', float('nan')):.2f}: "
                   "it is tuned to catch most severe crashes at the price of many false alarms (acceptable for triage, not for automatic decisions)."
                   + (f" Temporal hold-out ({t['test_year']}): ROC-AUC {t['roc_auc']:.2f}." if t else ""))

    q = d["quality"]; rl = d["runlog"]
    quality_txt = ""
    if not q.empty:
        r0 = q.iloc[0]
        quality_txt = (f"Last Great Expectations run `{r0['run_id']}`: {'PASSED' if r0['passed'] else 'FAILED'} "
                       f"({int(r0['row_count']):,} rows, {int(r0['critical_failed'])} critical / {int(r0['warnings_failed'])} warning failures).")
    if not rl.empty:
        r1 = rl.iloc[0]
        quality_txt += f" Row reconciliation: raw {r1['raw_rows']} -> clean {int(r1['clean_rows']):,} -> loaded in fact {int(r1['loaded_fact_rows']):,}."

    questions = [
        ("Is road-crash severity improving or worsening over time?", "annual"),
        ("When (hour / weekday) are crashes most likely to be severe?", "hour"),
        ("Which vehicle types and crash classes carry the highest risk?", "vehicle"),
        ("Do rainy hours change severity?", None),
        ("Which road users bear the historical fatality burden?", "victims"),
        ("How good is the severity model that feeds the real-time stream?", "model"),
    ]
    md = [f"# Cali Mobility Analytical Report",
          f"_Point-in-time report generated {datetime.now():%Y-%m-%d %H:%M} from `{db_path.name}` (validated star schema)._", "",
          "## Executive summary",
          f"- **{total:,}** incidents analysed; **{severe:,}** severe (`es_grave = 1`, {rate:.2f}%).",
          f"- Data quality: {quality_txt or 'n/a'}", "",
          "## Questions addressed", *[f"{i+1}. {t}" for i, (t, _) in enumerate(questions)], "", "## Findings"]
    md += [f"- {x}" for x in ins]
    md += ["", "## Charts"]
    for name, p in charts.items():
        md.append(f"![{name}]({p.name})")
    md += ["", "## Recommendations",
           "- Focus enforcement and awareness on the vehicle/crash-class profiles with the highest severe rate.",
           "- Use the real-time HIGH alerts to prioritise dispatch; treat model output as triage support, not a decision.",
           "- Capture exact crash time, comuna/barrio and event-date weather at source: today these limit every analysis above.", ""]
    report_md = output_dir / "mobility_analytical_report.md"
    report_md.write_text("\n".join(md), encoding="utf-8")

    # self-contained HTML copy
    def img(p):
        return f'<img style="max-width:100%" src="data:image/png;base64,{base64.b64encode(p.read_bytes()).decode()}">'
    html = ["<html><head><meta charset='utf-8'><title>Cali Mobility Report</title>"
            "<style>body{font-family:sans-serif;max-width:960px;margin:2em auto;line-height:1.5}</style></head><body>",
            "<h1>Cali Mobility Analytical Report</h1>", f"<p><b>{total:,}</b> incidents, <b>{severe:,}</b> severe ({rate:.2f}%).</p>",
            f"<p>{quality_txt}</p>", "<h2>Findings</h2><ul>"]
    bold = re.compile(r"\*\*(.+?)\*\*")
    html += ["<li>" + bold.sub(r"<b>\1</b>", x) + "</li>" for x in ins]
    html += ["</ul><h2>Charts</h2>"] + [img(p) for p in charts.values()] + ["</body></html>"]
    (output_dir / "mobility_analytical_report.html").write_text("\n".join(html), encoding="utf-8")
    logger.info(f"Static analytical report generated at {report_md}")
    return report_md


if __name__ == "__main__":
    generate_analytical_report()
