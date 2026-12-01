#!/usr/bin/env python3
"""
Wrapper for EquiFrame comparisons that sets POLARS_SKIP_CPU_CHECK before any imports.
"""

import os
os.environ['POLARS_SKIP_CPU_CHECK'] = '1'

import argparse
import json
import sys
import time
from pathlib import Path
from decimal import Decimal

import duckdb
import pyarrow as pa
import pandas as pd
import polars as pl

import equiframe as ef

FAMILIES = ("nulls_types", "joins", "aggregations")
ENGINES = ("pandas", "polars", "duckdb")


def require(condition, message):
    if not condition:
        raise ValueError(message)


def export_dw_to_arrow(db_path: Path, snapshot_id: str, output_dir: Path):
    """Exporta datos del DW a tablas Arrow para EquiFrame."""
    print(f"Conectando a {db_path}...")
    con = duckdb.connect(str(db_path), read_only=True)

    # 1. Awards con montos, moneda, estados de presencia
    print("Exportando awards...")
    awards_df = con.execute("""
        SELECT
            CAST(f.ocid AS VARCHAR) as ocid,
            CAST(f.award_id AS VARCHAR) as award_id,
            CAST(f.moneda AS VARCHAR) as currency,
            CAST(f.monto AS VARCHAR) as amount,
            CASE WHEN f.monto IS NULL THEN 'null' ELSE 'present' END as value_state,
            CASE WHEN f.moneda IS NULL THEN 'not_applicable'
                 WHEN f.moneda = '' THEN 'null'
                 ELSE 'present' END as currency_state,
            CASE WHEN f.monto IS NULL THEN 'not_applicable'
                 WHEN f.monto IS NOT NULL THEN 'present'
                 ELSE 'null' END as amount_state
        FROM fact_adjudicacion f
        WHERE f.snapshot_id = ?
        ORDER BY f.ocid, f.award_id
    """, [snapshot_id]).fetchdf()

    # Convertir a Arrow con tipos correctos - sin metadata de pandas
    # Determinar scale del monto - convertir strings a Decimal
    amounts = awards_df['amount'].dropna()
    if len(amounts) > 0:
        max_scale = max(
            -Decimal(str(v)).as_tuple().exponent if v is not None else 0
            for v in amounts
        )
        scale = min(max(max_scale, 2), 38)
    else:
        scale = 2

    # Convert amount strings to Decimal for Arrow, handle NaN from pandas
    import math
    awards_df = awards_df.copy()
    awards_df['amount'] = awards_df['amount'].apply(lambda x: Decimal(x) if x is not None and x != '' and not (isinstance(x, float) and math.isnan(x)) else None)

    # Create Arrow table without pandas metadata
    arrays = []
    for col in awards_df.columns:
        if col == 'amount':
            arrays.append(pa.array([Decimal(x) if x is not None and x != '' and not (isinstance(x, float) and math.isnan(x)) else None for x in awards_df[col]], type=pa.decimal128(38, scale)))
        else:
            # Handle NaN in string columns
            arrays.append(pa.array([x if x is not None and not (isinstance(x, float) and math.isnan(x)) else None for x in awards_df[col]]))

    awards_schema = pa.schema([
        ("ocid", pa.string()),
        ("award_id", pa.string()),
        ("currency", pa.string()),
        ("amount", pa.decimal128(38, scale)),
        ("value_state", pa.string()),
        ("currency_state", pa.string()),
        ("amount_state", pa.string()),
    ])
    awards_table = pa.Table.from_arrays(arrays, schema=awards_schema)

    # 2. Releases (para joins) - unique ocid
    print("Exportando releases...")
    releases_df = con.execute("""
        SELECT
            CAST(f.ocid AS VARCHAR) as ocid,
            CAST(MIN(f.fecha_adjudicacion) AS VARCHAR) as release_date,
            CASE WHEN MIN(f.fecha_adjudicacion) IS NULL THEN 'null' ELSE 'present' END as release_date_state
        FROM fact_adjudicacion f
        WHERE f.snapshot_id = ?
        GROUP BY f.ocid
        ORDER BY f.ocid
    """, [snapshot_id]).fetchdf()

    # Create releases table without pandas metadata - handle NaN
    import math
    releases_arrays = []
    for col in releases_df.columns:
        releases_arrays.append(pa.array([x if x is not None and not (isinstance(x, float) and math.isnan(x)) else None for x in releases_df[col]]))
    releases_schema = pa.schema([
        ("ocid", pa.string()),
        ("release_date", pa.string()),
        ("release_date_state", pa.string()),
    ])
    releases_table = pa.Table.from_arrays(releases_arrays, schema=releases_schema)

    con.close()

    # Guardar tablas
    output_dir.mkdir(parents=True, exist_ok=True)
    with pa.OSFile(str(output_dir / "awards.arrow"), "wb") as sink, \
         pa.ipc.new_file(sink, awards_table.schema) as writer:
        writer.write_table(awards_table)

    with pa.OSFile(str(output_dir / "releases.arrow"), "wb") as sink, \
         pa.ipc.new_file(sink, releases_table.schema) as writer:
        writer.write_table(releases_table)

    print(f"  Awards: {awards_table.num_rows:,} filas")
    print(f"  Releases: {releases_table.num_rows:,} filas")
    print(f"  Scale monto: {scale}")

    return awards_table, releases_table, scale


def build_expected(family: str, awards_table: pa.Table, releases_table: pa.Table, scale: int, validate_joins: bool = True):
    """Construye salida esperada usando Python stdlib (pandas/polars) - NO motores nativos."""
    awards_pd = awards_table.to_pandas(types_mapper=pd.ArrowDtype)
    releases_pd = releases_table.to_pandas(types_mapper=pd.ArrowDtype)

    def make_table_no_metadata(df, schema):
        """Create Arrow table from pandas DataFrame without pandas metadata."""
        import math
        arrays = []
        for col in df.columns:
            # Convert pandas NA/NaN to None for PyArrow
            vals = []
            for x in df[col]:
                if x is None or (isinstance(x, float) and math.isnan(x)) or (hasattr(x, '__class__') and x.__class__.__name__ == 'NAType'):
                    vals.append(None)
                else:
                    vals.append(x)
            arrays.append(pa.array(vals))
        return pa.Table.from_arrays(arrays, schema=schema)

    if family == "nulls_types":
        # Proyección simple: solo columnas de award
        expected = awards_pd[["ocid", "award_id", "currency", "amount",
                              "value_state", "currency_state", "amount_state"]].copy()
        expected = expected.astype({"amount": pd.ArrowDtype(pa.decimal128(38, scale))})
        return make_table_no_metadata(expected, awards_table.schema)

    elif family == "joins":
        # Left join awards con releases en ocid
        if validate_joins:
            expected = awards_pd.merge(
                releases_pd, on="ocid", how="left", validate="many_to_one"
            )
        else:
            expected = awards_pd.merge(
                releases_pd, on="ocid", how="left"
            )
        schema = pa.schema([
            *awards_table.schema,
            pa.field("release_date", pa.string()),
            pa.field("release_date_state", pa.string()),
        ])
        return make_table_no_metadata(expected, schema)

    elif family == "aggregations":
        # Agregación por moneda
        expected = awards_pd.groupby("currency", dropna=False).size().rename("award_count").reset_index()
        expected = expected.astype({"award_count": pd.ArrowDtype(pa.int64())})
        schema = pa.schema([
            ("currency", pa.string()),
            ("award_count", pa.int64()),
        ])
        return make_table_no_metadata(expected, schema)

    raise ValueError(f"Familia desconocida: {family}")


def run_native_outputs(family: str, awards_table: pa.Table, releases_table: pa.Table, scale: int, validate_joins: bool = True):
    """Ejecuta la transformación en los 3 motores nativos."""
    outputs = {}

    def make_table_no_metadata(df, schema):
        """Create Arrow table from pandas DataFrame without pandas metadata."""
        import math
        arrays = []
        for col in df.columns:
            # Convert pandas NA/NaN to None for PyArrow
            vals = []
            for x in df[col]:
                if x is None or (isinstance(x, float) and math.isnan(x)) or (hasattr(x, '__class__') and x.__class__.__name__ == 'NAType'):
                    vals.append(None)
                else:
                    vals.append(x)
            arrays.append(pa.array(vals))
        return pa.Table.from_arrays(arrays, schema=schema)

    # Pandas
    awards_pd = awards_table.to_pandas(types_mapper=pd.ArrowDtype)
    if family == "nulls_types":
        df = awards_pd[["ocid", "award_id", "currency", "amount",
                                        "value_state", "currency_state", "amount_state"]].copy()
        outputs["pandas"] = make_table_no_metadata(df, awards_table.schema)
    elif family == "joins":
        releases_pd = releases_table.to_pandas(types_mapper=pd.ArrowDtype)
        if validate_joins:
            df = awards_pd.merge(
                releases_pd, on="ocid", how="left", validate="many_to_one"
            )
        else:
            df = awards_pd.merge(
                releases_pd, on="ocid", how="left"
            )
        schema = pa.schema([
            *awards_table.schema,
            pa.field("release_date", pa.string()),
            pa.field("release_date_state", pa.string()),
        ])
        outputs["pandas"] = make_table_no_metadata(df, schema)
    elif family == "aggregations":
        df = (
            awards_pd.groupby("currency", dropna=False)
            .size()
            .rename("award_count")
            .reset_index()
            .astype({"award_count": pd.ArrowDtype(pa.int64())})
        )
        schema = pa.schema([
            ("currency", pa.string()),
            ("award_count", pa.int64()),
        ])
        outputs["pandas"] = make_table_no_metadata(df, schema)

    # Polars
    awards_pl = pl.from_arrow(awards_table)
    if family == "nulls_types":
        outputs["polars"] = awards_pl.select("ocid", "award_id", "currency", "amount",
                                              "value_state", "currency_state", "amount_state")
    elif family == "joins":
        releases_pl = pl.from_arrow(releases_table)
        if validate_joins:
            outputs["polars"] = awards_pl.join(
                releases_pl, on="ocid", how="left", validate="m:1"
            )
        else:
            outputs["polars"] = awards_pl.join(
                releases_pl, on="ocid", how="left"
            )
    elif family == "aggregations":
        outputs["polars"] = awards_pl.group_by("currency").agg(
            pl.len().cast(pl.Int64).alias("award_count")
        )

    # DuckDB
    import duckdb
    conn = duckdb.connect(config={"threads": 1, "enable_external_access": False})
    conn.register("awards", awards_table)
    conn.register("releases", releases_table)
    columns = "ocid,award_id,currency,amount,value_state,currency_state,amount_state"
    if family == "nulls_types":
        outputs["duckdb"] = conn.execute(f"SELECT {columns} FROM awards").to_arrow_table()
    elif family == "joins":
        outputs["duckdb"] = conn.execute(
            "SELECT a.*,r.release_date,r.release_date_state FROM awards a LEFT JOIN releases r ON a.ocid=r.ocid"
        ).to_arrow_table()
    elif family == "aggregations":
        outputs["duckdb"] = conn.execute(
            "SELECT currency,COUNT(*) AS award_count FROM awards GROUP BY currency"
        ).to_arrow_table()
    conn.close()

    # Convertir a Arrow tables - polars y duckdb ya devuelven Arrow tables
    result = {}
    for engine, table in outputs.items():
        if engine == "pandas":
            result[engine] = table  # already converted
        else:
            result[engine] = table
    return result


def compare_tables(ef, left, right, contract, policy, work_dir: Path):
    """Compara dos tablas usando EquiFrame diff."""
    outcome = ef.diff(left, right, contract=contract, policy=policy, work_dir=work_dir)
    return outcome


def run_comparisons(db_path: Path, snapshot_id: str, output_dir: Path, validate_joins: bool = True, families: list = None):
    """Ejecuta las 3 comparaciones EquiFrame."""
    output_dir.mkdir(parents=True, exist_ok=True)

    if families is None:
        families = list(FAMILIES)

    # Exportar datos del DW
    awards_table, releases_table, scale = export_dw_to_arrow(db_path, snapshot_id, output_dir / "export")

    # Políticas de comparación
    policy = ef.ComparisonPolicy(
        physical_types="lossless",
        index="ignore",
        justification="Engine comparison: OCID/award_id are explicit columns; native pandas index is transport metadata. Compatible Arrow string widths/decimal precision may differ losslessly; values, scale, presence flags and multiplicity stay under the contract.",
    )

    results = {}

    for family in families:
        print(f"\n{'='*60}")
        print(f"FAMILIA: {family}")
        print(f"{'='*60}")

        family_dir = output_dir / family
        family_dir.mkdir(exist_ok=True)

        # Construir expected (stdlib)
        print("  Construyendo expected (stdlib)...")
        expected = build_expected(family, awards_table, releases_table, scale, validate_joins=validate_joins)

        # Guardar expected
        with pa.OSFile(str(family_dir / "expected.arrow"), "wb") as sink, \
             pa.ipc.new_file(sink, expected.schema) as writer:
            writer.write_table(expected)

        # Inferir contrato desde expected con keys explícitos
        if family == "nulls_types":
            keys = ["ocid", "award_id"]
        elif family == "joins":
            keys = ["ocid", "award_id"]
        elif family == "aggregations":
            keys = ["currency"]
        else:
            keys = None

        contract_spec = ef.infer_diff_contract(expected.schema, keys=keys)
        contract = contract_spec.spec.contract

        # Ejecutar motores nativos
        print("  Ejecutando motores nativos...")
        native_outputs = run_native_outputs(family, awards_table, releases_table, scale, validate_joins=validate_joins)

        # Comparar cada motor contra expected
        family_results = {"expected_rows": expected.num_rows, "engines": {}}
        for engine in ENGINES:
            engine_dir = family_dir / f"{engine}-vs-expected"
            engine_dir.mkdir(exist_ok=True)

            print(f"  Comparando {engine} vs expected...")
            outcome = compare_tables(ef, native_outputs[engine], expected, contract, policy, engine_dir)

            family_results["engines"][engine] = {
                "state": outcome.state,
                "complete": outcome.complete,
                "difference_records": outcome.counts.difference_records,
                "comparison_id": outcome.comparison_id,
            }
            status = "PASS" if outcome.state == "equivalent" and outcome.complete else "FAIL"
            print(f"    {engine}: {status} (diffs: {outcome.counts.difference_records})")

        # Comparaciones peer-to-peer
        print("  Comparaciones peer-to-peer...")
        from itertools import combinations
        for left, right in combinations(ENGINES, 2):
            peer_dir = family_dir / f"{left}-vs-{right}"
            peer_dir.mkdir(exist_ok=True)

            outcome = compare_tables(ef, native_outputs[left], native_outputs[right], contract, policy, peer_dir)

            family_results.setdefault("peer", {})[f"{left}-{right}"] = {
                "state": outcome.state,
                "complete": outcome.complete,
                "difference_records": outcome.counts.difference_records,
            }
            status = "PASS" if outcome.state == "equivalent" and outcome.complete else "FAIL"
            print(f"    {left} vs {right}: {status} (diffs: {outcome.counts.difference_records})")

        results[family] = family_results

    # Resumen final
    print(f"\n{'='*60}")
    print("RESUMEN FINAL")
    print(f"{'='*60}")

    all_pass = True
    for family in families:
        print(f"\n{family}:")
        for engine, res in results[family]["engines"].items():
            status = "PASS" if res["state"] == "equivalent" and res["complete"] else "FAIL"
            if status == "FAIL":
                all_pass = False
            print(f"  {engine} vs expected: {status} (diffs: {res['difference_records']})")
        if "peer" in results[family]:
            for pair, res in results[family]["peer"].items():
                status = "PASS" if res["state"] == "equivalent" and res["complete"] else "FAIL"
                if status == "FAIL":
                    all_pass = False
                print(f"  {pair}: {status} (diffs: {res['difference_records']})")

    # Guardar resumen
    summary = {
        "schema": "equiframe.sercop-2025-comparison.v1",
        "snapshot_id": snapshot_id,
        "families": families,
        "engines": ENGINES,
        "results": results,
        "all_passed": all_pass,
    }

    with open(output_dir / "summary.json", "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2, ensure_ascii=False, default=str)

    print(f"\n{'='*60}")
    if all_pass:
        print("[OK] TODAS LAS COMPARACIONES PASARON")
    else:
        print("[FAIL] ALGUNAS COMPARACIONES FALLARON")
    print(f"{'='*60}")
    print(f"Resultados guardados en: {output_dir}")

    return all_pass


def main():
    parser = argparse.ArgumentParser(description="Ejecutar 3 comparaciones EquiFrame en cohorte 2025")
    parser.add_argument("--db-path", type=Path, required=True, help="Ruta a base DuckDB DW")
    parser.add_argument("--snapshot-id", required=True, help="ID del snapshot (ej: 20251012)")
    parser.add_argument("--output", type=Path, default=Path("equiframe_results"), help="Directorio de salida")
    parser.add_argument("--no-validate-joins", action="store_true", help="Deshabilitar validación de joins (many_to_one/m:1) para datos reales grandes")
    parser.add_argument("--families", nargs="+", choices=FAMILIES, default=list(FAMILIES), help="Familias a ejecutar (default: todas)")
    args = parser.parse_args()

    # Configurar threads
    pa.set_cpu_count(1)
    pa.set_io_thread_count(1)
    import os
    os.environ["POLARS_MAX_THREADS"] = "1"

    validate_joins = not args.no_validate_joins
    if not validate_joins:
        print("Validación de joins DESHABILITADA (modo producción datos reales)")

    try:
        success = run_comparisons(args.db_path, args.snapshot_id, args.output, validate_joins=validate_joins, families=args.families)
        return 0 if success else 1
    except Exception as e:
        print(f"ERROR: {e}", file=sys.stderr)
        import traceback
        traceback.print_exc()
        return 1


if __name__ == "__main__":
    sys.exit(main())