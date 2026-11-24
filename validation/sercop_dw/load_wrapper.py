#!/usr/bin/env python3
"""
Wrapper to load cohort without polars import at top level.
Uses DuckDB's read_csv_auto directly.
"""

import os
os.environ['POLARS_SKIP_CPU_CHECK'] = '1'

# Now import and run
import sys
sys.path.insert(0, "C:/Users/JHAIR/Desktop/equiframe/packages/equiframe-sercop")

# We need to avoid importing polars at module level
# Let's exec the optimized function directly

import argparse
import sys
from datetime import date, datetime
from decimal import Decimal, InvalidOperation, localcontext, Context
from pathlib import Path

import duckdb

# ───── Config ─────
MAX_DECIMAL = Decimal("9999999999999999.99")
UTC = datetime.now().astimezone().tzinfo


def money(value: str | None) -> Decimal | None:
    """Convierte string a Decimal exacto (2 decimales, rango DECIMAL(18,2))."""
    if value is None or value == "":
        return None
    try:
        d = Decimal(value)
    except (InvalidOperation, ValueError):
        raise ValueError(f"Monto inválido: {value}")
    if not d.is_finite() or (d.is_zero() and d.is_signed()):
        raise ValueError(f"Monto no soportado: {value}")
    with localcontext(Context(prec=64)):
        stored = d.quantize(Decimal("0.01"))
    if d != stored or stored.copy_abs() > MAX_DECIMAL:
        raise ValueError(f"Monto fuera de rango DECIMAL(18,2): {value}")
    return stored


def calendar_date(value: str | None) -> date | None:
    """Convierte string a date (solo YYYY-MM-DD)."""
    if value is None or value == "":
        return None
    # Manejar ISO con T y Z
    if "T" in value:
        value = value.split("T")[0]
    try:
        return date.fromisoformat(value)
    except ValueError:
        raise ValueError(f"Fecha inválida: {value}")


def currency_code(value: str | None) -> str | None:
    """Valida código de moneda ISO 4217 (3 letras mayúsculas)."""
    if value is None or value == "":
        return None
    if len(value) == 3 and value.isalpha() and value.isupper():
        return value
    raise ValueError(f"Moneda inválida: {value}")


def require(condition, message):
    if not condition:
        raise ValueError(message)


def load_cohort_2025_optimized(
    csv_dir: Path,
    snapshot_id: str,
    db_path: Path,
    snapshot_timestamp: str | None = None,
    source: str = "SERCOP-2025-CSV",
    version: str = "1.0",
) -> dict:
    """
    Carga optimizada usando DuckDB para joins y agregaciones.
    """
    print(f"Conectando a {db_path}...")
    con = duckdb.connect(str(db_path))

    # Cargar schema
    schema_path = Path("C:/Users/JHAIR/Desktop/equiframe/packages/equiframe-sercop/dw_schema.sql")
    con.execute(schema_path.read_text(encoding="utf-8"))

    # Verificar/crear snapshot
    stamp = datetime.now(UTC) if snapshot_timestamp is None else datetime.fromisoformat(
        snapshot_timestamp.replace("Z", "+00:00")
    )
    require(
        con.execute("SELECT 1 FROM snapshot WHERE snapshot_id = ?", [snapshot_id]).fetchone() is None,
        f"Snapshot {snapshot_id} ya existe; use uno nuevo",
    )
    con.execute(
        "INSERT INTO snapshot (snapshot_id, snapshot_timestamp, source, version) VALUES (?, ?, ?, ?)",
        [snapshot_id, stamp.replace(tzinfo=None), source, version],
    )
    print(f"Snapshot {snapshot_id} creado.")

    # Registrar CSVs como vistas en DuckDB
    awards_csv = str(csv_dir / "awards_2025.csv")
    releases_csv = str(csv_dir / "releases_2025.csv")
    suppliers_csv = str(csv_dir / "suppliers_2025.csv")

    con.execute(f"CREATE VIEW awards_raw AS SELECT * FROM read_csv_auto('{awards_csv}', ALL_VARCHAR=1)")
    con.execute(f"CREATE VIEW releases_raw AS SELECT * FROM read_csv_auto('{releases_csv}', ALL_VARCHAR=1)")
    con.execute(f"CREATE VIEW suppliers_raw AS SELECT * FROM read_csv_auto('{suppliers_csv}', ALL_VARCHAR=1)")

    # ───── dim_entidad desde releases ─────
    print("Cargando dim_entidad...")
    con.execute("""
        INSERT OR IGNORE INTO dim_entidad (entidad_surrogate_key, entidad_id, entidad_nombre, entidad_tipo, "entidad_ubicación")
        SELECT
            ROW_NUMBER() OVER () + COALESCE((SELECT MAX(entidad_surrogate_key) FROM dim_entidad), 0),
            buyer_id, buyer_name, NULL, NULL
        FROM (
            SELECT DISTINCT buyer_id, buyer_name FROM releases_raw
        )
    """)
    entidad_count = con.execute("SELECT COUNT(*) FROM dim_entidad").fetchone()[0]
    print(f"  {entidad_count:,} entidades")

    # ───── dim_proveedor desde suppliers ─────
    print("Cargando dim_proveedor...")
    con.execute("""
        INSERT OR IGNORE INTO dim_proveedor (proveedor_surrogate_key, proveedor_id, proveedor_nombre, proveedor_tipo, proveedor_país)
        SELECT
            ROW_NUMBER() OVER () + COALESCE((SELECT MAX(proveedor_surrogate_key) FROM dim_proveedor), 0),
            id, name, NULL, NULL
        FROM (
            SELECT DISTINCT id, name FROM suppliers_raw
        )
    """)
    prov_count = con.execute("SELECT COUNT(*) FROM dim_proveedor").fetchone()[0]
    print(f"  {prov_count:,} proveedores")

    # ───── fact_adjudicacion + adjudicacion_proveedor ─────
    print("Cargando fact_adjudicacion y bridge adjudicacion_proveedor...")

    # Primero, crear tabla temporal con awards enriquecidos (join releases para buyer_id)
    con.execute("""
        CREATE TEMP TABLE awards_enriched AS
        SELECT
            a.ocid,
            a.release_id,
            a.id as award_id,
            a.title,
            a.description,
            a.status,
            a.date,
            a.amount,
            a.currency,
            a.correctedValue_amount,
            a.correctedValue_currency,
            a.enteredValue_amount,
            a.enteredValue_currency,
            a.contractPeriod_startDate,
            a.contractPeriod_endDate,
            a.contractPeriod_maxExtentDate,
            a.contractPeriod_durationInDays,
            r.buyer_id,
            r.buyer_name,
            r.initiationType,
            r.date as release_date,
            r.tag
        FROM awards_raw a
        LEFT JOIN releases_raw r ON a.ocid = r.ocid AND a.release_id = r.id
    """)

    awards_count = con.execute("SELECT COUNT(*) FROM awards_enriched").fetchone()[0]
    print(f"  {awards_count:,} awards enriquecidos")

    # ───── dim_fecha (fechas de adjudicación Y procedimiento) ─────
    # Insertar dim_fecha ANTES de fact_adjudicacion por FK constraint
    # Incluir ambas fechas: date (adjudicación) y contractPeriod_startDate (procedimiento)
    print("Cargando dim_fecha...")
    con.execute("""
        INSERT OR IGNORE INTO dim_fecha (fecha_surrogate_key, fecha, "año", mes, "día", trimestre)
        SELECT DISTINCT
            CAST(strftime(fecha_adj, '%Y%m%d') AS BIGINT),
            fecha_adj,
            CAST(strftime(fecha_adj, '%Y') AS INTEGER),
            CAST(strftime(fecha_adj, '%m') AS INTEGER),
            CAST(strftime(fecha_adj, '%d') AS INTEGER),
            (CAST(strftime(fecha_adj, '%m') AS INTEGER) - 1) / 3 + 1
        FROM (
            SELECT
                CASE
                    WHEN date LIKE '%T%' THEN CAST(SUBSTRING(date, 1, 10) AS DATE)
                    ELSE CAST(date AS DATE)
                END as fecha_adj
            FROM awards_enriched
            WHERE date IS NOT NULL AND date != ''
            UNION
            SELECT
                CASE
                    WHEN contractPeriod_startDate LIKE '%T%' THEN CAST(SUBSTRING(contractPeriod_startDate, 1, 10) AS DATE)
                    ELSE CAST(contractPeriod_startDate AS DATE)
                END as fecha_adj
            FROM awards_enriched
            WHERE contractPeriod_startDate IS NOT NULL AND contractPeriod_startDate != ''
        )
    """)

    fecha_count = con.execute("SELECT COUNT(*) FROM dim_fecha").fetchone()[0]
    print(f"  {fecha_count:,} fechas")

    # Insertar en fact_adjudicacion (una fila por award, sin duplicar montos)
    # Parsear fechas de forma robusta
    # Usar contractPeriod_startDate (fecha_procedimiento) para fecha_surrogate_key
    con.execute("""
        INSERT INTO fact_adjudicacion (
            fact_id, snapshot_id, ocid, award_id, monto, moneda, estado,
            fecha_procedimiento, fecha_adjudicacion,
            entidad_surrogate_key, item_surrogate_key, fecha_surrogate_key
        )
        SELECT
            ROW_NUMBER() OVER (ORDER BY ae.ocid, ae.award_id) + COALESCE((SELECT MAX(fact_id) FROM fact_adjudicacion), 0),
            ?,
            ae.ocid,
            ae.award_id,
            CASE WHEN ae.amount = '' THEN NULL ELSE CAST(ae.amount AS DECIMAL(18,2)) END,
            NULLIF(ae.currency, ''),
            NULLIF(ae.status, ''),
            CASE
                WHEN ae.contractPeriod_startDate = '' THEN NULL
                WHEN ae.contractPeriod_startDate LIKE '%T%' THEN CAST(SUBSTRING(ae.contractPeriod_startDate, 1, 10) AS DATE)
                ELSE CAST(ae.contractPeriod_startDate AS DATE)
            END,
            CASE
                WHEN ae.date = '' THEN NULL
                WHEN ae.date LIKE '%T%' THEN CAST(SUBSTRING(ae.date, 1, 10) AS DATE)
                ELSE CAST(ae.date AS DATE)
            END,
            e.entidad_surrogate_key,
            NULL,
            CASE
                WHEN ae.contractPeriod_startDate = '' THEN NULL
                WHEN ae.contractPeriod_startDate LIKE '%T%' THEN CAST(strftime(CAST(SUBSTRING(ae.contractPeriod_startDate, 1, 10) AS DATE), '%Y%m%d') AS BIGINT)
                ELSE CAST(strftime(CAST(ae.contractPeriod_startDate AS DATE), '%Y%m%d') AS BIGINT)
            END
        FROM awards_enriched ae
        LEFT JOIN dim_entidad e ON ae.buyer_id = e.entidad_id
    """, [snapshot_id])

    fact_count = con.execute("SELECT COUNT(*) FROM fact_adjudicacion WHERE snapshot_id = ?", [snapshot_id]).fetchone()[0]
    print(f"  {fact_count:,} hechos insertados en fact_adjudicacion")

    # ───── Bridge adjudicacion_proveedor ─────
    # Join suppliers con fact_adjudicacion para obtener fact_id
    con.execute("""
        INSERT INTO adjudicacion_proveedor (adjudicacion_proveedor_id, fact_id, proveedor_surrogate_key, proveedor_rol)
        SELECT
            ROW_NUMBER() OVER (ORDER BY f.fact_id, p.proveedor_surrogate_key) + COALESCE((SELECT MAX(adjudicacion_proveedor_id) FROM adjudicacion_proveedor), 0),
            f.fact_id,
            p.proveedor_surrogate_key,
            'supplier'
        FROM suppliers_raw s
        JOIN fact_adjudicacion f ON f.snapshot_id = ? AND f.ocid = s.ocid AND f.award_id = s.award_id
        JOIN dim_proveedor p ON s.id = p.proveedor_id
    """, [snapshot_id])

    bridge_count = con.execute("SELECT COUNT(*) FROM adjudicacion_proveedor WHERE fact_id IN (SELECT fact_id FROM fact_adjudicacion WHERE snapshot_id = ?)", [snapshot_id]).fetchone()[0]
    print(f"  {bridge_count:,} relaciones en adjudicacion_proveedor")

    
    # ───── Stats finales ─────
    stats = {
        "snapshot_id": snapshot_id,
        "entidades": entidad_count,
        "proveedores": prov_count,
        "adjudicaciones": fact_count,
        "bridge_relaciones": bridge_count,
        "fechas": fecha_count,
    }

    con.close()
    print("\n[OK] Carga completada:")
    for k, v in stats.items():
        if isinstance(v, int):
            print(f"  {k}: {v:,}")
        else:
            print(f"  {k}: {v}")

    return stats


def main():
    parser = argparse.ArgumentParser(description="Cargar cohorte 2025 SERCOP CSV a DuckDB DW")
    parser.add_argument("--csv-dir", type=Path, required=True, help="Directorio con CSVs anuales (awards_2025.csv, releases_2025.csv, suppliers_2025.csv)")
    parser.add_argument("--snapshot-id", required=True, help="ID del snapshot (ej: 20251012)")
    parser.add_argument("--db-path", type=Path, default=Path("dw_sercop.duckdb"), help="Ruta a base DuckDB")
    parser.add_argument("--snapshot-timestamp", help="Timestamp ISO del snapshot")
    parser.add_argument("--source", default="SERCOP-2025-CSV", help="Fuente")
    parser.add_argument("--version", default="1.0", help="Versión")
    args = parser.parse_args()

    try:
        stats = load_cohort_2025_optimized(
            csv_dir=args.csv_dir,
            snapshot_id=args.snapshot_id,
            db_path=args.db_path,
            snapshot_timestamp=args.snapshot_timestamp,
            source=args.source,
            version=args.version,
        )
    except Exception as e:
        print(f"ERROR: {e}", file=sys.stderr)
        import traceback
        traceback.print_exc()
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())