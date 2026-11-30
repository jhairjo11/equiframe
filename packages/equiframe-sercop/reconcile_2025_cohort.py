#!/usr/bin/env python3
"""
Reconciliación de la cohorte 2025 SERCOP (CSV) contra el DW.
Incluye:
- Comparación de claves, conteos y montos por moneda, estado y entidad
- Validación de bridge table adjudicacion_proveedor
- Reporte de excepciones en recon_excepciones
"""

import argparse
import sys
from pathlib import Path
from decimal import Decimal

import duckdb


def load_csv_source(csv_dir: Path):
    """Carga CSVs de origen en DuckDB como vistas."""
    con = duckdb.connect(":memory:")

    awards_csv = str(csv_dir / "awards_2025.csv")
    releases_csv = str(csv_dir / "releases_2025.csv")
    suppliers_csv = str(csv_dir / "suppliers_2025.csv")

    con.execute(f"CREATE VIEW awards_src AS SELECT * FROM read_csv_auto('{awards_csv}', ALL_VARCHAR=1)")
    con.execute(f"CREATE VIEW releases_src AS SELECT * FROM read_csv_auto('{releases_csv}', ALL_VARCHAR=1)")
    con.execute(f"CREATE VIEW suppliers_src AS SELECT * FROM read_csv_auto('{suppliers_csv}', ALL_VARCHAR=1)")

    return con


def clean_amount(val: str | None) -> Decimal | None:
    """Limpia y convierte monto a Decimal."""
    if val is None or val == "":
        return None
    try:
        return Decimal(val).quantize(Decimal("0.01"))
    except Exception:
        return None


def clean_date(val: str | None) -> str | None:
    """Extrae YYYY-MM-DD de string."""
    if val is None or val == "":
        return None
    if "T" in val:
        val = val.split("T")[0]
    return val[:10] if len(val) >= 10 else None


def extract_year(val: str | None) -> int | None:
    """Extrae año de string ISO (con/sin T, con/sin timezone)."""
    if val is None or val == "":
        return None
    if "T" in val:
        val = val.split("T")[0]
    if len(val) >= 4:
        try:
            return int(val[:4])
        except ValueError:
            return None
    return None


def load_csv_source_with_cohort(csv_dir: Path, cohort_year: int | None = None):
    """Carga CSVs de origen en DuckDB como vistas, opcionalmente filtrando por año de cohorte."""
    con = duckdb.connect(":memory:")

    awards_csv = str(csv_dir / "awards_2025.csv")
    releases_csv = str(csv_dir / "releases_2025.csv")
    suppliers_csv = str(csv_dir / "suppliers_2025.csv")

    con.execute(f"CREATE VIEW awards_src AS SELECT * FROM read_csv_auto('{awards_csv}', ALL_VARCHAR=1)")
    con.execute(f"CREATE VIEW releases_src AS SELECT * FROM read_csv_auto('{releases_csv}', ALL_VARCHAR=1)")
    con.execute(f"CREATE VIEW suppliers_src AS SELECT * FROM read_csv_auto('{suppliers_csv}', ALL_VARCHAR=1)")

    if cohort_year is not None:
        # Filtrar awards por release.date año = cohort_year
        # Join awards con releases en ocid (y release_id si disponible)
        con.execute(f"""
            CREATE VIEW awards_cohort AS
            SELECT a.*
            FROM awards_src a
            JOIN releases_src r ON a.ocid = r.ocid AND a.release_id = r.id
            WHERE CAST(SUBSTRING(r.date, 1, 4) AS INTEGER) = {cohort_year}
        """)
        print(f"Filtro cohorte aplicado: release.date año = {cohort_year}")
        return con, "awards_cohort"
    else:
        return con, "awards_src"


def main():
    parser = argparse.ArgumentParser(description="Reconciliación cohorte 2025 CSV vs DW")
    parser.add_argument("--csv-dir", type=Path, required=True, help="Directorio con CSVs de la cohorte 2025")
    parser.add_argument("--snapshot-id", required=True, help="ID del snapshot a reconciliar")
    parser.add_argument("--db-path", type=Path, default=Path("dw_sercop.duckdb"), help="Ruta a base DuckDB DW")
    parser.add_argument("--mode", choices=["summary", "detail", "cohort"], default="summary")
    parser.add_argument("--max-exceptions", type=int, default=100)
    parser.add_argument("--cohort-year", type=int, default=2025, help="Año de publicación para filtro cohorte (release.date)")
    args = parser.parse_args()

    # Conectar DW
    dw = duckdb.connect(str(args.db_path), read_only=False)

    # Verificar snapshot
    snap = dw.execute("SELECT 1 FROM snapshot WHERE snapshot_id = ?", [args.snapshot_id]).fetchone()
    if not snap:
        print(f"ERROR: Snapshot {args.snapshot_id} no existe en DW", file=sys.stderr)
        return 1

    # Cargar fuente CSV en memoria (con filtro cohorte si se especifica)
    print("Cargando CSVs de origen...")
    cohort_year = args.cohort_year if args.mode == "cohort" else None
    src, awards_view = load_csv_source_with_cohort(args.csv_dir, cohort_year)

    # Para modo cohorte, también crear la vista en el DW para poder filtrar
    if args.mode == "cohort":
        print("Creando vista de cohorte en DW...")
        awards_csv = str(args.csv_dir / "awards_2025.csv")
        releases_csv = str(args.csv_dir / "releases_2025.csv")
        dw.execute(f"CREATE VIEW awards_src AS SELECT * FROM read_csv_auto('{awards_csv}', ALL_VARCHAR=1)")
        dw.execute(f"CREATE VIEW releases_src AS SELECT * FROM read_csv_auto('{releases_csv}', ALL_VARCHAR=1)")
        dw.execute(f"""
            CREATE VIEW awards_cohort AS
            SELECT a.*
            FROM awards_src a
            JOIN releases_src r ON a.ocid = r.ocid AND a.release_id = r.id
            WHERE CAST(SUBSTRING(r.date, 1, 4) AS INTEGER) = {cohort_year}
        """)

    # ───── Estadísticas globales ─────
    print("\n" + "=" * 60)
    if args.mode == "cohort":
        print("ESTADÍSTICAS GLOBALES (COHORTE: release.date año = {})".format(cohort_year))
    else:
        print("ESTADÍSTICAS GLOBALES (ANUAL: todos los datos)")
    print("=" * 60)

    # Conteo origen
    src_awards = src.execute(f"SELECT COUNT(*) FROM {awards_view}").fetchone()[0]
    src_releases = src.execute("SELECT COUNT(*) FROM releases_src").fetchone()[0]
    src_suppliers = src.execute("SELECT COUNT(*) FROM suppliers_src").fetchone()[0]
    print(f"Origen CSV - Awards: {src_awards:,}, Releases: {src_releases:,}, Suppliers: {src_suppliers:,}")

    # Conteo DW
    dw_awards = dw.execute("SELECT COUNT(*) FROM fact_adjudicacion WHERE snapshot_id = ?", [args.snapshot_id]).fetchone()[0]
    dw_entidades = dw.execute("SELECT COUNT(*) FROM dim_entidad").fetchone()[0]
    dw_proveedores = dw.execute("SELECT COUNT(*) FROM dim_proveedor").fetchone()[0]
    dw_bridge = dw.execute("""
        SELECT COUNT(*) FROM adjudicacion_proveedor ap
        JOIN fact_adjudicacion f ON ap.fact_id = f.fact_id
        WHERE f.snapshot_id = ?
    """, [args.snapshot_id]).fetchone()[0]
    print(f"DW - Awards: {dw_awards:,}, Entidades: {dw_entidades:,}, Proveedores: {dw_proveedores:,}, Bridge: {dw_bridge:,}")

    if args.mode == "cohort":
        # Para modo cohorte, también mostrar diferencia esperada
        print(f"\nDiferencia Awards (Origen Cohorte vs DW Anual): {src_awards - dw_awards:+,}")
        print(f"  Nota: DW contiene datos anuales completos ({dw_awards:,})")
        print(f"  Cohorte filtra por release.date año = {cohort_year} ({src_awards:,})")

    # ───── Comparación por moneda ─────
    print("\n" + "=" * 60)
    print("COMPARACIÓN POR MONEDA")
    print("=" * 60)

    src_moneda = src.execute(f"""
        SELECT
            COALESCE(NULLIF(currency, ''), 'NULL') as moneda,
            COUNT(*) as cnt,
            SUM(CASE WHEN amount = '' THEN 0 ELSE CAST(amount AS DECIMAL(18,2)) END) as total
        FROM {awards_view}
        GROUP BY 1
        ORDER BY 2 DESC
    """).fetchall()

    dw_moneda = dw.execute("""
        SELECT
            COALESCE(moneda, 'NULL') as moneda,
            COUNT(*) as cnt,
            SUM(monto) as total
        FROM fact_adjudicacion
        WHERE snapshot_id = ?
        GROUP BY 1
        ORDER BY 2 DESC
    """, [args.snapshot_id]).fetchall()

    print(f"{'Moneda':<8} {'Origen_Cnt':>12} {'DW_Cnt':>10} {'Diff_Cnt':>10} {'Origen_Total':>20} {'DW_Total':>20} {'Diff_Total':>20}")
    print("-" * 100)

    src_by_moneda = {r[0]: (r[1], r[2] or Decimal('0')) for r in src_moneda}
    dw_by_moneda = {r[0]: (r[1], r[2] or Decimal('0')) for r in dw_moneda}
    all_monedas = set(src_by_moneda.keys()) | set(dw_by_moneda.keys())

    for mon in sorted(all_monedas):
        s_cnt, s_tot = src_by_moneda.get(mon, (0, Decimal('0')))
        d_cnt, d_tot = dw_by_moneda.get(mon, (0, Decimal('0')))
        diff_cnt = s_cnt - d_cnt
        diff_tot = s_tot - d_tot
        print(f"{mon:<8} {s_cnt:>12,} {d_cnt:>10,} {diff_cnt:>10,} {s_tot:>20,.2f} {d_tot:>20,.2f} {diff_tot:>20,.2f}")

    # ───── Comparación por estado ─────
    print("\n" + "=" * 60)
    print("COMPARACIÓN POR ESTADO")
    print("=" * 60)

    src_estado = src.execute(f"""
        SELECT
            COALESCE(NULLIF(status, ''), 'NULL') as estado,
            COUNT(*) as cnt
        FROM {awards_view}
        GROUP BY 1
        ORDER BY 2 DESC
    """).fetchall()

    dw_estado = dw.execute("""
        SELECT
            COALESCE(estado, 'NULL') as estado,
            COUNT(*) as cnt
        FROM fact_adjudicacion
        WHERE snapshot_id = ?
        GROUP BY 1
        ORDER BY 2 DESC
    """, [args.snapshot_id]).fetchall()

    print(f"{'Estado':<20} {'Origen':>12} {'DW':>10} {'Diff':>10}")
    print("-" * 52)

    src_by_est = {r[0]: r[1] for r in src_estado}
    dw_by_est = {r[0]: r[1] for r in dw_estado}
    all_est = set(src_by_est.keys()) | set(dw_by_est.keys())

    for est in sorted(all_est):
        s = src_by_est.get(est, 0)
        d = dw_by_est.get(est, 0)
        print(f"{est:<20} {s:>12,} {d:>10,} {s-d:>10,}")

    # ───── Comparación por entidad (top 20) ─────
    print("\n" + "=" * 60)
    print("COMPARACIÓN POR ENTIDAD (Top 20 por volumen origen)")
    print("=" * 60)

    src_ent = src.execute(f"""
        SELECT
            r.buyer_id,
            r.buyer_name,
            COUNT(*) as cnt,
            SUM(CASE WHEN a.amount = '' THEN 0 ELSE CAST(a.amount AS DECIMAL(18,2)) END) as total
        FROM {awards_view} a
        JOIN releases_src r ON a.ocid = r.ocid AND a.release_id = r.id
        GROUP BY 1, 2
        ORDER BY 3 DESC
        LIMIT 20
    """).fetchall()

    dw_ent = dw.execute("""
        SELECT
            e.entidad_id,
            e.entidad_nombre,
            COUNT(*) as cnt,
            SUM(f.monto) as total
        FROM fact_adjudicacion f
        JOIN dim_entidad e ON f.entidad_surrogate_key = e.entidad_surrogate_key
        WHERE f.snapshot_id = ?
        GROUP BY 1, 2
        ORDER BY 3 DESC
        LIMIT 20
    """, [args.snapshot_id]).fetchall()

    print(f"{'Entidad_ID':<25} {'Nombre':<30} {'Origen_Cnt':>12} {'DW_Cnt':>10} {'Origen_Total':>18} {'DW_Total':>18}")
    print("-" * 113)

    src_ent_map = {r[0]: (r[1], r[2], r[3] or Decimal('0')) for r in src_ent}
    dw_ent_map = {r[0]: (r[1], r[2], r[3] or Decimal('0')) for r in dw_ent}
    all_ent = set(src_ent_map.keys()) | set(dw_ent_map.keys())

    for eid in sorted(all_ent, key=lambda x: src_ent_map.get(x, ("", 0, Decimal('0')))[1], reverse=True)[:20]:
        s_name, s_cnt, s_tot = src_ent_map.get(eid, ("", 0, Decimal('0')))
        d_name, d_cnt, d_tot = dw_ent_map.get(eid, ("", 0, Decimal('0')))
        name = s_name or d_name or ""
        print(f"{eid:<25} {name[:28]:<30} {s_cnt:>12,} {d_cnt:>10,} {s_tot:>18,.2f} {d_tot:>18,.2f}")

    # ───── Validación Bridge Table ─────
    print("\n" + "=" * 60)
    print("VALIDACIÓN BRIDGE TABLE adjudicacion_proveedor")
    print("=" * 60)

    # Todos los awards en origen (con y sin proveedores) - usando vista filtrada
    src_all_awards = src.execute(f"""
        SELECT ocid, id as award_id
        FROM {awards_view}
    """).fetchall()

    # Proveedores por award en origen - FILTRAR por awards en cohorte
    src_sup_award = src.execute(f"""
        SELECT
            s.ocid, s.award_id,
            COUNT(*) as num_suppliers
        FROM suppliers_src s
        JOIN {awards_view} a ON s.ocid = a.ocid AND s.award_id = a.id
        GROUP BY 1, 2
    """).fetchall()

    # Proveedores por award en DW (via bridge) - LEFT JOIN para incluir awards sin proveedores
    # Para modo cohorte, filtrar DW por awards que están en la cohorte
    if args.mode == "cohort":
        dw_sup_award = dw.execute(f"""
            SELECT
                f.ocid, f.award_id,
                COUNT(ap.proveedor_surrogate_key) as num_suppliers
            FROM fact_adjudicacion f
            LEFT JOIN adjudicacion_proveedor ap ON f.fact_id = ap.fact_id
            WHERE f.snapshot_id = ?
              AND EXISTS (
                  SELECT 1 FROM {awards_view} a
                  WHERE a.ocid = f.ocid AND a.id = f.award_id
              )
            GROUP BY 1, 2
        """, [args.snapshot_id]).fetchall()
    else:
        dw_sup_award = dw.execute("""
            SELECT
                f.ocid, f.award_id,
                COUNT(ap.proveedor_surrogate_key) as num_suppliers
            FROM fact_adjudicacion f
            LEFT JOIN adjudicacion_proveedor ap ON f.fact_id = ap.fact_id
            WHERE f.snapshot_id = ?
            GROUP BY 1, 2
        """, [args.snapshot_id]).fetchall()

    src_sup_map = {(r[0], r[1]): r[2] for r in src_sup_award}
    dw_sup_map = {(r[0], r[1]): r[2] for r in dw_sup_award}
    all_award_keys = {(r[0], r[1]) for r in src_all_awards}

    mismatch = 0
    missing_in_dw = 0
    extra_in_dw = 0
    awards_sin_proveedor_origen = 0
    awards_sin_proveedor_dw = 0

    for k in all_award_keys:
        s = src_sup_map.get(k, 0)
        d = dw_sup_map.get(k, 0)
        if s != d:
            mismatch += 1
            if s > 0 and d == 0:
                missing_in_dw += 1
            elif s == 0 and d > 0:
                extra_in_dw += 1
        if s == 0:
            awards_sin_proveedor_origen += 1
        if d == 0:
            awards_sin_proveedor_dw += 1

    print(f"Total awards en origen:           {len(all_award_keys):,}")
    print(f"Awards CON proveedores en origen: {len(src_sup_map):,}")
    print(f"Awards SIN proveedor en origen:   {awards_sin_proveedor_origen:,}")
    print(f"Awards CON proveedores en DW:     {sum(1 for v in dw_sup_map.values() if v > 0):,}")
    print(f"Awards SIN proveedor en DW:       {awards_sin_proveedor_dw:,}")
    print(f"Discrepancias en conteo:          {mismatch:,}")
    print(f"  Faltantes en DW:                 {missing_in_dw:,}")
    print(f"  Extra en DW:                     {extra_in_dw:,}")

    if args.mode == "detail" and mismatch > 0:
        print("\nPrimeras 20 discrepancias:")
        for i, k in enumerate(sorted(all_award_keys)[:20]):
            s = src_sup_map.get(k, 0)
            d = dw_sup_map.get(k, 0)
            if s != d:
                print(f"  {k[0]} | {k[1]}: origen={s} dw={d}")

    # ───── Reconciliación a nivel de registro (muestreo) ─────
    print("\n" + "=" * 60)
    print("RECONCILIACIÓN DETALLADA (muestra 1000 awards)")
    print("=" * 60)

    # Tomar muestra de awards para comparar campo a campo
    sample = src.execute(f"""
        SELECT ocid, id as award_id, amount, currency, status, date,
               contractPeriod_startDate
        FROM {awards_view}
        WHERE amount != ''
        ORDER BY RANDOM()
        LIMIT 1000
    """).fetchall()

    exceptions = []
    for ocid, award_id, amount, currency, status, date, proc_date in sample:
        # Buscar en DW
        dw_rec = dw.execute("""
            SELECT monto, moneda, estado, fecha_adjudicacion, fecha_procedimiento
            FROM fact_adjudicacion
            WHERE snapshot_id = ? AND ocid = ? AND award_id = ?
        """, [args.snapshot_id, ocid, award_id]).fetchone()

        if not dw_rec:
            exceptions.append({
                'ocid': ocid, 'award_id': award_id,
                'campo': 'RECORD_EXISTENCE', 'descripcion': 'Ausente en DW'
            })
            continue

        dw_monto, dw_moneda, dw_estado, dw_f_adj, dw_f_proc = dw_rec

        # Comparar monto
        src_monto = clean_amount(amount)
        if src_monto != dw_monto:
            exceptions.append({
                'ocid': ocid, 'award_id': award_id,
                'campo': 'MONTO',
                'valor_origen': str(src_monto), 'valor_destino': str(dw_monto),
                'diferencia': float(src_monto - dw_monto) if src_monto and dw_monto else None,
                'descripcion': 'Discrepancia en monto'
            })

        # Comparar moneda
        src_mon = currency_code(currency)
        if src_mon != dw_moneda:
            exceptions.append({
                'ocid': ocid, 'award_id': award_id,
                'campo': 'MONEDA', 'valor_origen': src_mon, 'valor_destino': dw_moneda,
                'descripcion': 'Discrepancia en moneda'
            })

        # Comparar estado
        src_est = status if status else None
        if src_est != dw_estado:
            exceptions.append({
                'ocid': ocid, 'award_id': award_id,
                'campo': 'ESTADO', 'valor_origen': src_est, 'valor_destino': dw_estado,
                'descripcion': 'Discrepancia en estado'
            })

        # Comparar fecha adjudicación
        src_f_adj = clean_date(date)
        if src_f_adj != (str(dw_f_adj) if dw_f_adj else None):
            exceptions.append({
                'ocid': ocid, 'award_id': award_id,
                'campo': 'FECHA_ADJUDICACION', 'valor_origen': src_f_adj, 'valor_destino': str(dw_f_adj) if dw_f_adj else None,
                'descripcion': 'Discrepancia en fecha adjudicación'
            })

    print(f"Registros muestreados: {len(sample):,}")
    print(f"Excepciones encontradas: {len(exceptions):,}")

    if exceptions and args.mode == "detail":
        print(f"\nPrimeras {min(args.max_exceptions, len(exceptions))} excepciones:")
        for i, exc in enumerate(exceptions[:args.max_exceptions]):
            print(f"  {i+1}. [{exc['award_id']}] {exc['campo']}: origen='{exc.get('valor_origen')}' vs destino='{exc.get('valor_destino')}' - {exc['descripcion']}")

    # ───── Insertar excepciones en recon_excepciones ─────
    if exceptions:
        print(f"\nInsertando {len(exceptions)} excepciones en recon_excepciones...")
        max_exc_id = dw.execute("SELECT COALESCE(MAX(excepción_id), 0) FROM recon_excepciones").fetchone()[0] or 0
        for i, exc in enumerate(exceptions):
            max_exc_id += 1
            dw.execute("""
                INSERT INTO recon_excepciones
                (excepción_id, snapshot_id, ocid, award_id, campo, valor_origen, valor_destino, diferencia, descripción)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, [
                max_exc_id, args.snapshot_id,
                exc.get('ocid'), exc.get('award_id'),
                exc.get('campo'), exc.get('valor_origen'), exc.get('valor_destino'),
                exc.get('diferencia'), exc.get('descripcion')
            ])

    # ───── Resumen final ─────
    print("\n" + "=" * 60)
    print("RESUMEN FINAL")
    print("=" * 60)
    print(f"Snapshot:           {args.snapshot_id}")
    print(f"Origen Awards:      {src_awards:,}")
    print(f"DW Awards:          {dw_awards:,}")
    print(f"Diferencia Awards:  {src_awards - dw_awards:+,}")
    print(f"Monedas OK:         {sum(1 for m in all_monedas if src_by_moneda.get(m, (0,0))[0] == dw_by_moneda.get(m, (0,0))[0])}/{len(all_monedas)}")
    print(f"Estados OK:         {sum(1 for e in all_est if src_by_est.get(e,0) == dw_by_est.get(e,0))}/{len(all_est)}")
    print(f"Bridge mismatches:  {mismatch:,}")
    print(f"Excepciones insertadas: {len(exceptions):,}")

    dw.close()
    src.close()
    return 0


def currency_code(val: str | None) -> str | None:
    if val is None or val == "":
        return None
    if len(val) == 3 and val.isalpha() and val.isupper():
        return val
    return val  # devolver tal cual para comparación


if __name__ == "__main__":
    sys.exit(main())