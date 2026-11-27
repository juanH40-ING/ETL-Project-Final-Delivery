import logging
import sqlite3
from pathlib import Path

import pandas as pd

from src.utils.config import DB_PATH, SCHEMA_PATH

logger = logging.getLogger(__name__)

MESES_ES = {
    1: "Enero", 2: "Febrero", 3: "Marzo", 4: "Abril", 5: "Mayo", 6: "Junio",
    7: "Julio", 8: "Agosto", 9: "Septiembre", 10: "Octubre", 11: "Noviembre", 12: "Diciembre",
}
DIAS_ES = {0: "Lunes", 1: "Martes", 2: "Miércoles", 3: "Jueves", 4: "Viernes", 5: "Sábado", 6: "Domingo"}

MAX_ROW_LOSS_RATIO = 0.001  # more than 0.1% of rows lost while resolving surrogate keys aborts the load


class LoadReconciliationError(Exception):
    pass


def _franja_horaria(h: int) -> str:
    if 0 <= h <= 5:
        return "Madrugada (00-05)"
    if 6 <= h <= 11:
        return "Mañana (06-11)"
    if 12 <= h <= 17:
        return "Tarde (12-17)"
    return "Noche (18-23)"


def _history_shares(df_hist: pd.DataFrame | None) -> dict[str, tuple[str, float]]:
    """Map road-user group -> (official condition label, % of historical fatalities)."""
    if df_hist is None or df_hist.empty:
        return {}
    h = df_hist[df_hist["CONDICION_VICTIMA"].astype(str).str.upper() != "TOTAL"].copy()
    h["t"] = pd.to_numeric(h["TOTAL"], errors="coerce").fillna(0)
    total = max(float(h["t"].sum()), 1.0)
    out = {}
    for label, t in zip(h["CONDICION_VICTIMA"].astype(str).str.strip(), h["t"]):
        out[label.upper()] = (label, round(float(t) / total * 100.0, 2))
    return out


def _victim_group(vehiculos: str, clase: str) -> str | None:
    v, c = str(vehiculos).upper(), str(clase).upper()
    if "ATROPELLO" in c:
        return "PEATON"
    if "MOTO" in v:
        return "MOTOCICLISTA"
    if "BICI" in v or "CICLA" in v:
        return "CICLISTA"
    return None


def _lookup_share(shares: dict, group: str | None):
    if not group or not shares:
        return None, None
    if group in shares:                       # exact match first (CICLISTA must not hit MOTOCICLISTA)
        return shares[group]
    for key, (label, pct) in shares.items():
        if key.startswith(group[:5]):
            return label, pct
    return None, None


def _insert(conn: sqlite3.Connection, table: str, df: pd.DataFrame, chunk: int = 20000) -> None:
    """Insert with executemany on the caller's connection. (pandas.to_sql commits on its own,
    which would break the all-or-nothing transaction.)"""
    cols = list(df.columns)
    sql = f"INSERT INTO {table} ({', '.join(cols)}) VALUES ({', '.join('?' * len(cols))})"
    clean = df.astype(object).where(pd.notna(df), None)
    for start in range(0, len(clean), chunk):
        conn.executemany(sql, clean.iloc[start:start + chunk].itertuples(index=False, name=None))


def _migrate(conn: sqlite3.Connection) -> None:
    """Add columns introduced after a database was first created (CREATE IF NOT EXISTS does not)."""
    cols = {r[1] for r in conn.execute("PRAGMA table_info(dim_vehiculo_reporte)")}
    if "condicion_victima_ref" not in cols:
        conn.execute("ALTER TABLE dim_vehiculo_reporte ADD COLUMN condicion_victima_ref TEXT")
    if "fatalidad_hist_pct" not in cols:
        conn.execute("ALTER TABLE dim_vehiculo_reporte ADD COLUMN fatalidad_hist_pct REAL")


def load_to_warehouse(
    df_enriched: pd.DataFrame,
    df_homicides_hist: pd.DataFrame | None = None,
    db_path: Path = DB_PATH,
    run_id: str = "manual",
    raw_rows: int | None = None,
    dq_passed: bool = True,
) -> dict:
    """Idempotent load of the star schema.

    Re-running (or re-triggering the DAG) first empties the batch tables inside ONE transaction and
    reloads them, so the result is always the same snapshot. The streaming predictions table and the
    audit tables are never touched. Row counts are reconciled before commit.
    """
    db_path.parent.mkdir(parents=True, exist_ok=True)
    logger.info(f"Loading star schema into SQLite warehouse at {db_path}...")

    conn = sqlite3.connect(db_path)
    try:
        conn.execute("PRAGMA foreign_keys = ON;")
        conn.executescript(SCHEMA_PATH.read_text(encoding="utf-8"))
        _migrate(conn)
        conn.commit()

        with conn:  # single transaction: commit on success, rollback on any exception
            for table in ["fact_siniestros", "dim_tiempo", "dim_ubicacion", "dim_vehiculo_reporte", "dim_clima"]:
                conn.execute(f"DELETE FROM {table};")

            # dim_tiempo
            df_t = (
                df_enriched[["fecha_hecho", "anio", "mes", "dia_semana", "es_fin_de_semana"]]
                .drop_duplicates(subset=["fecha_hecho"]).copy()
            )
            dt = pd.to_datetime(df_t["fecha_hecho"])
            df_t["nombre_mes"] = df_t["mes"].map(MESES_ES)
            df_t["trimestre"] = dt.dt.quarter.astype(int)
            df_t["dia_mes"] = dt.dt.day.astype(int)
            df_t["nombre_dia"] = df_t["dia_semana"].map(DIAS_ES)
            _insert(conn, "dim_tiempo", df_t)

            # dim_ubicacion
            df_u = (
                df_enriched[["comuna", "barrio", "zona", "via_tipo", "traffic_density_index"]]
                .drop_duplicates(subset=["comuna", "barrio", "via_tipo"]).copy()
            )
            _insert(conn, "dim_ubicacion", df_u)

            # dim_vehiculo_reporte (+ link to Source 2 historical fatalities)
            shares = _history_shares(df_homicides_hist)
            df_v = (
                df_enriched[["clase_accidente", "vehiculos_implicados", "medio_reporte"]]
                .drop_duplicates().copy()
            )
            refs = [
                _lookup_share(shares, _victim_group(v, c))
                for v, c in zip(df_v["vehiculos_implicados"], df_v["clase_accidente"])
            ]
            df_v["condicion_victima_ref"] = [r[0] for r in refs]
            df_v["fatalidad_hist_pct"] = [r[1] for r in refs]
            _insert(conn, "dim_vehiculo_reporte", df_v)

            # dim_clima
            df_c = (
                df_enriched[["hora_hecho", "temperature_c", "precipitation_mm", "wind_speed_kmh"]]
                .drop_duplicates(subset=["hora_hecho"]).rename(columns={"hora_hecho": "hour_of_day"}).copy()
            )
            df_c["franja_horaria"] = df_c["hour_of_day"].apply(_franja_horaria)
            df_c["condicion_lluvia"] = df_c["precipitation_mm"].apply(
                lambda p: "Con lluvia" if p >= 0.5 else "Seco / Llovizna leve"
            )
            _insert(conn, "dim_clima", df_c)

            # dim_victimas_historico (Source 2, annual series 2004-2021)
            if shares:
                conn.execute("DELETE FROM dim_victimas_historico;")
                h = df_homicides_hist[df_homicides_hist["CONDICION_VICTIMA"].astype(str).str.upper() != "TOTAL"].copy()
                h["total_2004_2021"] = pd.to_numeric(h["TOTAL"], errors="coerce").fillna(0).astype(int)
                total = max(int(h["total_2004_2021"].sum()), 1)
                _insert(conn, "dim_victimas_historico", pd.DataFrame({
                    "condicion_victima": h["CONDICION_VICTIMA"].astype(str).str.strip(),
                    "total_2004_2021": h["total_2004_2021"],
                    "participacion_pct": (h["total_2004_2021"] / total * 100.0).round(2),
                }))

            # fact table: resolve surrogate keys
            map_t = pd.read_sql("SELECT tiempo_key, fecha_hecho FROM dim_tiempo", conn)
            map_u = pd.read_sql("SELECT ubicacion_key, comuna, barrio, via_tipo FROM dim_ubicacion", conn)
            map_v = pd.read_sql(
                "SELECT vehiculo_reporte_key, clase_accidente, vehiculos_implicados, medio_reporte FROM dim_vehiculo_reporte", conn)
            map_c = pd.read_sql("SELECT clima_key, hour_of_day FROM dim_clima", conn)

            fact = df_enriched.merge(map_t, on="fecha_hecho", how="inner")
            fact = fact.merge(map_u, on=["comuna", "barrio", "via_tipo"], how="inner")
            fact = fact.merge(map_v, on=["clase_accidente", "vehiculos_implicados", "medio_reporte"], how="inner")
            fact = fact.merge(map_c, left_on="hora_hecho", right_on="hour_of_day", how="inner")

            lost = len(df_enriched) - len(fact)
            if lost > 0:
                logger.warning(f"Row reconciliation: {lost} of {len(df_enriched)} rows lost resolving surrogate keys.")
            if lost > MAX_ROW_LOSS_RATIO * len(df_enriched):
                raise LoadReconciliationError(
                    f"{lost} rows lost while resolving keys (> {MAX_ROW_LOSS_RATIO:.1%}); load rolled back.")

            _insert(conn, "fact_siniestros", fact[[
                "incident_id", "tiempo_key", "ubicacion_key", "vehiculo_reporte_key", "clima_key",
                "fecha_hecho", "hora_hecho", "direccion_reporte", "numero_vehiculos",
                "tipo_confirmado_limpio", "es_grave",
            ]])

            conn.execute(
                "INSERT OR REPLACE INTO etl_run_log (run_id, raw_rows, clean_rows, loaded_fact_rows, dq_passed) "
                "VALUES (?,?,?,?,?)",
                (run_id, raw_rows, int(len(df_enriched)), int(len(fact)), int(dq_passed)),
            )

        stats = {"run_id": run_id, "raw_rows": raw_rows, "clean_rows": int(len(df_enriched)), "loaded_fact_rows": int(len(fact))}
        logger.info(f"Warehouse load completed: {stats}")
        return stats
    finally:
        conn.close()
