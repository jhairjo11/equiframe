#!/usr/bin/env python3
"""
Cargador de la cohorte real 2025 SERCOP desde CSV a DuckDB DW.
Usa Polars para lectura rápida y DuckDB para carga transaccional.

Uso:
    python load_2025_cohort.py --csv-dir /ruta/a/dataset/anual/csv --snapshot-id 20251012 --db-path dw_sercop.duckdb
"""

from __future__ import annotations

import argparse
import sys
from datetime import date, datetime
from decimal import Decimal, InvalidOperation, localcontext, Context
from pathlib import Path

import duckdb
import polars as pl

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


def get_or_create_dimension(
    con: duckdb.DuckDBPyConnection,
    table: str,
    natural_key: str,
    name: str | None,
    tipo: str | None = None,
    ubicacion: str | None = None,
    pais: str | None = None,
    descripcion: str | None = None,
    unidad: str | None = None,
) -> int:
    """Obtiene o crea surrogate key en dimensión."""
    # Tabla y columnas según dimensión
    dim_config = {
        "dim_entidad": {
            "pk": "entidad_surrogate_key",
            "nk": "entidad_id",
            "cols": ["entidad_nombre", "entidad_tipo", "entidad_ubicación"],
            "vals": [name, tipo, ubicacion],
        },
        "dim_proveedor": {
            "pk": "proveedor_surrogate_key",
            "nk": "proveedor_id",
            "cols": ["proveedor_nombre", "proveedor_tipo", "proveedor_país"],
            "vals": [name, tipo, pais],
        },
        "dim_item": {
            "pk": "item_surrogate_key",
            "nk": "item_id",
            "cols": ["item_descripcion", "item_unidad_medida"],
            "vals": [descripcion, unidad],
        },
    }
    cfg = dim_config[table]
    pk, nk, cols, vals = cfg["pk"], cfg["nk"], cfg["cols"], cfg["vals"]

    # Buscar existente
    row = con.execute(
        f"SELECT {pk}, {', '.join(cols)} FROM {table} WHERE {nk} = ?",
        [natural_key],
    ).fetchone()
    if row:
        # Verificar que atributos coincidan (DW v1 no sobrescribe)
        existing = tuple(row[1:])
        new_vals = tuple(v if v is not None else "" for v in vals)
        if existing != new_vals:
            raise ValueError(f"Atributos de dimensión cambiaron para {nk}={natural_key}")
        return row[0]

    # Insertar nuevo
    new_key = con.execute(f"SELECT COALESCE(MAX({pk}), 0) + 1 FROM {table}").fetchone()[0]
    placeholders = ", ".join(["?"] * (1 + 1 + len(cols)))
    con.execute(
        f"INSERT INTO {table} ({pk}, {nk}, {', '.join(cols)}) VALUES ({placeholders})",
        [new_key, natural_key, *vals],
    )
    return new_key


def ensure_date_dimension(con: duckdb.DuckDBPyConnection, d: date) -> int:
    """Asegura que la fecha exista en dim_fecha y retorna surrogate key (YYYYMMDD)."""
    date_key = d.year * 10000 + d.month * 100 + d.day
    exists = con.execute(
        "SELECT 1 FROM dim_fecha WHERE fecha_surrogate_key = ?", [date_key]
    ).fetchone()
    if not exists:
        con.execute(
            """INSERT INTO dim_fecha (fecha_surrogate_key, fecha, "año", mes, "día", trimestre)
               VALUES (?, ?, ?, ?, ?, ?)""",
            [
                date_key,
                d,
                d.year,
                d.month,
                d.day,
                (d.month - 1) // 3 + 1,
            ],
        )
    return date_key


def load_cohort_2025(
    csv_dir: Path,
    snapshot_id: str,
    db_path: Path,
    snapshot_timestamp: str | None = None,
    source: str = "SERCOP-2025-CSV",
    version: str = "1.0",
    batch_size: int = 50000,
) -> int:
    """
    Carga la cohorte 2025 desde CSVs al DW.

    Tablas origen (CSV):
    - awards_2025.csv: 183,891 filas
    - releases_2025.csv: 190,619 filas
    - suppliers_2025.csv: proveedores por award
    - contracts_2025.csv: contratos (opcional)
    - planning_2025.csv: planificación (opcional)
    """
    print(f"Conectando a {db_path}...")
    con = duckdb.connect(str(db_path))

    # Cargar schema
    schema_path = Path(__file__).with_name("dw_schema.sql")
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

    # ───── Cargar releases (entidades) ─────
    print("Cargando releases (entidades)...")
    releases_path = csv_dir / "releases_2025.csv"
    releases_df = pl.read_csv(releases_path, dtypes=pl.Utf8, ignore_errors=True)
    print(f"  {len(releases_df):,} releases leídos")

    # Entidades únicas por buyer_id
    entidades = releases_df.select(["buyer_id", "buyer_name"]).unique(subset=["buyer_id"])
    print(f"  {len(entidades):,} entidades únicas")

    for row in entidades.iter_rows(named=True):
        get_or_create_dimension(
            con, "dim_entidad", row["buyer_id"], row["buyer_name"], None, None
        )
    print("  Entidades cargadas en dim_entidad")

    # ───── Cargar suppliers (proveedores) ─────
    print("Cargando suppliers (proveedores)...")
    suppliers_path = csv_dir / "suppliers_2025.csv"
    suppliers_df = pl.read_csv(suppliers_path, dtypes=pl.Utf8, ignore_errors=True)
    print(f"  {len(suppliers_df):,} filas de suppliers")

    # Proveedores únicos por id
    proveedores = suppliers_df.select(["id", "name"]).unique(subset=["id"])
    print(f"  {len(proveedores):,} proveedores únicos")

    for row in proveedores.iter_rows(named=True):
        get_or_create_dimension(
            con, "dim_proveedor", row["id"], row["name"], None, None
        )
    print("  Proveedores cargados en dim_proveedor")

    # ───── Cargar awards (hechos) ─────
    print("Cargando awards (adjudicaciones)...")
    awards_path = csv_dir / "awards_2025.csv"

    # Leer en chunks para memoria
    total_awards = 0
    fact_id_counter = con.execute("SELECT COALESCE(MAX(fact_id), 0) FROM fact_adjudicacion").fetchone()[0]
    bridge_id_counter = con.execute("SELECT COALESCE(MAX(adjudicacion_proveedor_id), 0) FROM adjudicacion_proveedor").fetchone()[0]

    # Usar Polars streaming para chunked processing
    for chunk in pl.read_csv_batched(awards_path, batch_size=batch_size, dtypes=pl.Utf8, ignore_errors=True):
        chunk_df = chunk.collect()
        print(f"  Procesando chunk de {len(chunk_df):,} awards...")

        for row in chunk_df.iter_rows(named=True):
            fact_id_counter += 1
            award_id = row["id"]
            ocid = row["ocid"]

            # Validar unicidad (snapshot_id, ocid, award_id)
            exists = con.execute(
                "SELECT 1 FROM fact_adjudicacion WHERE snapshot_id = ? AND ocid = ? AND award_id = ?",
                [snapshot_id, ocid, award_id],
            ).fetchone()
            if exists:
                print(f"  ADVERTENCIA: Duplicado (snapshot_id={snapshot_id}, ocid={ocid}, award_id={award_id}) - saltando")
                continue

            # Montos
            monto = money(row["amount"])
            moneda = currency_code(row["currency"])

            # Montos corregidos/ingresados (opcional, solo informativo)
            monto_corregido = money(row["correctedValue_amount"])
            moneda_corregida = currency_code(row["correctedValue_currency"])
            monto_ingresado = money(row["enteredValue_amount"])
            moneda_ingresada = currency_code(row["enteredValue_currency"])

            # Fechas
            fecha_adj = calendar_date(row["date"])
            fecha_proc = calendar_date(row["contractPeriod_startDate"])
            fecha_fin = calendar_date(row["contractPeriod_endDate"])
            fecha_max = calendar_date(row["contractPeriod_maxExtentDate"])
            duracion = row["contractPeriod_durationInDays"]

            # Entidad (buscar por buyer_id en releases)
            # Necesitamos hacer join con releases para obtener buyer_id
            # Por ahora, usar ocid para buscar en releases cargados
            release_row = con.execute(
                "SELECT buyer_id FROM releases WHERE ocid = ?", [ocid]
            ).fetchone()
            # Nota: no tenemos tabla releases en DW aún, usar mapping en memoria

            # Para simplificar: crear mapping ocid -> entidad_id en memoria
            pass

        total_awards += len(chunk_df)
        if total_awards % 50000 == 0:
            print(f"  Procesados {total_awards:,} awards...")

    # El enfoque anterior es lento. Mejor: usar DuckDB directamente para joins SQL.
    # Rehacer con DuckDB COPY/INSERT desde CSV.

    con.close()
    return total_awards


# Versión optimizada usando DuckDB SQL directo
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
    schema_path = Path(__file__).with_name("dw_schema.sql")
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
    # Usar INSERT OR IGNORE para DuckDB (equivalente a ON CONFLICT DO NOTHING)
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

    # Insertar en fact_adjudicacion (una fila por award, sin duplicar montos)
    # Parsear fechas de forma robusta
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
                WHEN ae.date = '' THEN NULL
                WHEN ae.date LIKE '%T%' THEN CAST(strftime(SUBSTRING(ae.date, 1, 10), '%Y%m%d') AS BIGINT)
                ELSE CAST(strftime(ae.date, '%Y%m%d') AS BIGINT)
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

    # ───── dim_fecha (fechas de adjudicación) ─────
    print("Cargando dim_fecha...")
    # Usar INSERT OR IGNORE y parsear fechas de forma robusta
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
                    WHEN fecha_adjudicacion LIKE '%T%' THEN CAST(SUBSTRING(fecha_adjudicacion, 1, 10) AS DATE)
                    ELSE CAST(fecha_adjudicacion AS DATE)
                END as fecha_adj
            FROM fact_adjudicacion
            WHERE snapshot_id = ? AND fecha_adjudicacion IS NOT NULL AND fecha_adjudicacion != ''
        )
    """, [snapshot_id])

    fecha_count = con.execute("SELECT COUNT(*) FROM dim_fecha").fetchone()[0]
    print(f"  {fecha_count:,} fechas")

    # ───── Actualizar fact_adjudicacion con fecha_surrogate_key correcta ─────
    con.execute("""
        UPDATE fact_adjudicacion
        SET fecha_surrogate_key = (
            CASE WHEN fecha_adjudicacion IS NOT NULL
                 THEN CAST(strftime(fecha_adjudicacion, '%Y%m%d') AS BIGINT)
                 ELSE NULL END
        )
        WHERE snapshot_id = ? AND fecha_surrogate_key IS NULL
    """, [snapshot_id])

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
    print("\n✅ Carga completada:")
    for k, v in stats.items():
        print(f"  {k}: {v:,}")

    return stats


def require(condition, message):
    if not condition:
        raise ValueError(message)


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
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())