# Cohorte 2025 SERCOP - Guía de Carga y Validación

## Resumen de Cambios

### 1. Schema DW Actualizado (`dw_schema.sql`)
- **Nueva tabla bridge**: `adjudicacion_proveedor` para soportar múltiples proveedores por adjudicación sin duplicar montos
- **fact_adjudicacion**: Eliminado `proveedor_surrogate_key` (ahora en bridge)
- **Índices nuevos**: `idx_bridge_fact`, `idx_bridge_proveedor`

### 2. Scripts Creados/Actualizados

| Script | Propósito |
|--------|-----------|
| `dw_schema.sql` | Schema estrella con tabla bridge |
| `etl_load_ocds.py` | ETL OCDS JSON actualizado: soporta múltiples proveedores/items via bridge, quita límite `single_collection` |
| `load_2025_cohort.py` | **Nuevo**: Carga directa CSV 2025 → DuckDB (Polars + DuckDB SQL) |
| `reconcile_2025_cohort.py` | **Nuevo**: Reconciliación CSV vs DW (moneda, estado, entidad, bridge) |
| `run_equiframe_comparisons.py` | **Nuevo**: 3 comparaciones EquiFrame (nulls_types, joins, aggregations) |

---

## Estructura de Datos 2025 (CSV)

```
entrega-20261012-v1/
├── LEEME.txt
├── dataset/
│   └── anual/
│       └── csv/
│           ├── awards_2025.csv      (183,891 filas, 36.7 MB)
│           ├── releases_2025.csv    (190,619 filas, 48.0 MB)
│           ├── suppliers_2025.csv   (34.0 MB)
│           ├── contracts_2025.csv   (35.3 MB)
│           ├── planning_2025.csv    (10.8 MB)
│           └── metadata_2025.csv    (491 B)
├── originales/                      (39 ZIPs con JSON originales)
└── metadata/
    ├── tablas-y-diccionario.json
    └── fuentes.json
```

### Columnas Clave

**awards_2025.csv**: `ocid`, `release_id`, `id`(award_id), `amount`, `currency`, `date`, `status`, `correctedValue_*`, `enteredValue_*`, `contractPeriod_*`

**releases_2025.csv**: `ocid`, `id`(release_id), `buyer_id`, `buyer_name`, `initiationType`, `date`, `tag`

**suppliers_2025.csv**: `ocid`, `release_id`, `award_id`, `id`(supplier_id), `name`

---

## Ejecución en VM (Linux)

### Prerrequisitos
```bash
# En la VM, instalar dependencias
pip install duckdb polars pyarrow pandas equiframe equiframe-benchmark
```

### 1. Cargar Cohorte 2025
```bash
cd /var/tmp/equiframe-public-sercop-2025/entrega-20261012-v1

python load_2025_cohort.py \
    --csv-dir dataset/anual/csv \
    --snapshot-id 20251012 \
    --db-path /home/ubuntu/datos/dw_sercop.duckdb \
    --snapshot-timestamp "2026-10-12T00:00:00Z" \
    --source "SERCOP-2025-CSV" \
    --version "1.0"
```

**Salida esperada**:
```
✅ Carga completada:
  snapshot_id: 20251012
  entidades: ~X,XXX
  proveedores: ~XX,XXX
  adjudicaciones: 183,891
  bridge_relaciones: ~XXX,XXX
  fechas: ~XXX
```

### 2. Reconciliación CSV vs DW
```bash
python reconcile_2025_cohort.py \
    --csv-dir dataset/anual/csv \
    --snapshot-id 20251012 \
    --db-path /home/ubuntu/datos/dw_sercop.duckdb \
    --mode summary
```

**Verifica**:
- Conteos por moneda (USD, etc.)
- Conteos por estado (active, cancelled, etc.)
- Conteos por entidad (top 20)
- Bridge table: proveedores por award
- Muestra 1000 registros campo a campo

### 3. Comparaciones EquiFrame 0.12.4
```bash
python run_equiframe_comparisons.py \
    --db-path /home/ubuntu/datos/dw_sercop.duckdb \
    --snapshot-id 20251012 \
    --output /home/ubuntu/datos/equiframe_results_2025
```

**Ejecuta 3 familias**:
| Familia | Qué verifica |
|---------|--------------|
| `nulls_types` | Preservación de nulos y tipos exactos (DECIMAL(18,2)) |
| `joins` | Correctitud de left joins (awards ↔ releases) |
| `aggregations` | Correctitud de agregaciones (COUNT por moneda) |

**Motores comparados**: pandas, polars, duckdb
**Comparaciones**: engine vs expected + peer-to-peer (3 pares)

**Salida**: `equiframe_results_2025/summary.json` con estado PASS/FAIL por familia/motor

---

## Ejecución Local (Windows)

```powershell
# Desde C:\Users\JHAIR\Desktop\equiframe\packages\equiframe-sercop

# 1. Cargar cohorte (apuntando a CSVs copiados localmente o ruta de red)
python load_2025_cohort.py --csv-dir .\data\2025\csv --snapshot-id 20251012 --db-path dw_sercop.duckdb

# 2. Reconciliación
python reconcile_2025_cohort.py --csv-dir .\data\2025\csv --snapshot-id 20251012 --db-path dw_sercop.duckdb

# 3. EquiFrame
python run_equiframe_comparisons.py --db-path dw_sercop.duckdb --snapshot-id 20251012 --output equiframe_results
```

---

## Verificaciones de Entrega (Thesis Checklist)

- [ ] **Cohorte real 2025 cargada** desde `/var/tmp/equiframe-public-sercop-2025/entrega-20261012-v1/dataset/anual/csv/`
- [ ] **Grano único** mantenido: `(snapshot_id, ocid, award_id)` en `fact_adjudicacion`
- [ ] **Bridge table** `adjudicacion_proveedor` poblada: múltiples proveedores sin duplicar montos
- [ ] **Ausencias, decimales, fechas originales** conservadas (NULLs, DECIMAL(18,2), DATE)
- [ ] **Reconciliación** completa: claves, conteos, montos por moneda/estado/entidad
- [ ] **3 Comparaciones EquiFrame** ejecutadas: nulls_types, joins, aggregations
- [ ] **Evidencia reproducible** en Windows y Linux (scripts + resultados JSON)
- [ ] **API actualizada** de 2023 test load → 2025 real data
- [ ] **PR creado** con revisión manual, sin datos/credenciales en GitHub

---

## Archivos para Commit/PR

```
packages/equiframe-sercop/
├── dw_schema.sql                    # Schema actualizado con bridge
├── etl_load_ocds.py                 # ETL JSON actualizado (bridge support)
├── load_2025_cohort.py              # NUEVO: Cargador CSV 2025
├── reconcile_2025_cohort.py         # NUEVO: Reconciliación CSV vs DW
├── run_equiframe_comparisons.py     # NUEVO: 3 comparaciones EquiFrame
└── README_COHORTE_2025.md           # Este archivo
```

**NO incluir en Git**:
- `dw_sercop.duckdb` (base de datos)
- CSVs de 1.2 GB
- Resultados de EquiFrame (`equiframe_results/`)
- Credenciales/claves SSH

---

## Coordinación con José

1. **Acceso VM**: Confirmar que `ubuntu` puede leer `/home/ubuntu/datos/` y `/var/tmp/equiframe-public-sercop-2025/`
2. **Data Gateway**: Validar conexión API al DW con snapshot 20251012
3. **Revisión manual**: José revisa PR antes de merge a main

---

## Comandos de Verificación Rápida

```bash
# Verificar conteos en DW
duckdb -c "
SELECT 'snapshot' t, COUNT(*) FROM snapshot
UNION ALL SELECT 'dim_entidad', COUNT(*) FROM dim_entidad
UNION ALL SELECT 'dim_proveedor', COUNT(*) FROM dim_proveedor
UNION ALL SELECT 'fact_adjudicacion', COUNT(*) FROM fact_adjudicacion
UNION ALL SELECT 'adjudicacion_proveedor', COUNT(*) FROM adjudicacion_proveedor
UNION ALL SELECT 'dim_fecha', COUNT(*) FROM dim_fecha
UNION ALL SELECT 'recon_excepciones', COUNT(*) FROM recon_excepciones;
" dw_sercop.duckdb

# Verificar unicidad de grano
duckdb -c "
SELECT snapshot_id, ocid, award_id, COUNT(*) c
FROM fact_adjudicacion
GROUP BY 1,2,3
HAVING COUNT(*) > 1;
" dw_sercop.duckdb

# Verificar bridge (proveedores por award)
duckdb -c "
SELECT f.award_id, COUNT(*) as num_proveedores
FROM fact_adjudicacion f
JOIN adjudicacion_proveedor ap ON f.fact_id = ap.fact_id
WHERE f.snapshot_id = '20251012'
GROUP BY f.award_id
ORDER BY num_proveedores DESC
LIMIT 20;
" dw_sercop.duckdb
```

---

## Troubleshooting

| Error | Solución |
|-------|----------|
| `ON CONFLICT` syntax error | Usar `INSERT OR IGNORE` (ya corregido en script) |
| Fecha parsing falla | Verificar formato en CSV: `SUBSTRING(date, 1, 10)` para ISO con T |
| Memoria insuficiente | Ejecutar en chunks o aumentar RAM VM |
| EquiFrame import error | `pip install equiframe equiframe-benchmark --upgrade` |
| DuckDB threads | Script usa `threads=1` para reproducibilidad |

---

## Referencias

- **LEEME.txt**: Documentación oficial de la entrega SERCOP 2025
- **EquiFrame 0.12.4**: `packages/equiframe/src/equiframe/` - Framework de comparación
- **Test referencia**: `tests/test_sercop_native_batch.py` - Pruebas de las 3 familias
- **Preparación experimento**: `tools/prepare_sercop_experiment.py` - Pipeline completo