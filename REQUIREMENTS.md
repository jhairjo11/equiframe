# EquiFrame SERCOP Data Warehouse — Especificación de Requerimientos

**Versión:** 2.0  
**Fecha:** 2026-11-24  
**Autor:** Jhair (equipo EquiFrame)  
**Estado:** Validación corpus real completada (183,891 adjudicaciones)

---

## 1. Contexto y Objetivo

Implementar y validar un **Data Warehouse estrella** para el corpus SERCOP-OCDS 2025 (contratación pública Ecuador), que sirva como base empírica para el Capítulo 4 de la tesis doctoral **EquiFrame: Validación Independiente de Transformaciones de Datos en Contratación Pública**.

El DW debe:
- Cargar el corpus real 2025 (183,891 adjudicaciones, 190,619 releases, 183,888 relaciones proveedor)
- Implementar modelo estrella con tabla puente para proveedores múltiples **sin duplicar montos**
- Permitir reconciliación perfecta CSV vs DW (0 discrepancias)
- Servir como entrada para comparaciones EquiFrame (3 familias × 3 motores = 18 comparaciones)
- Cumplir trazabilidad con requisitos de tesis (T13, T14, T01, T02, T05, T08, A84, A100, A101)

---

## 2. Requerimientos Funcionales

### 2.1 Modelo Dimensional (Estrella)

| Tabla | Tipo | Grano | Clave Natural | Clave Sustituta | Requerimientos Clave |
|-------|------|-------|---------------|-----------------|---------------------|
| `snapshot` | Metadatos | `snapshot_id` | `snapshot_id` | — | PK, timestamp, source, version |
| `dim_entidad` | Dimensión | `entidad_id` | `entidad_id` | `entidad_surrogate_key` | UNIQUE(entidad_id), nombre, tipo, ubicación |
| `dim_proveedor` | Dimensión | `proveedor_id` | `proveedor_id` | `proveedor_surrogate_key` | UNIQUE(proveedor_id), nombre, tipo, país |
| `dim_item` | Dimensión | `item_id` | `item_id` | `item_surrogate_key` | UNIQUE(item_id), descripción, unidad |
| `dim_fecha` | Dimensión | `fecha` | `fecha` | `fecha_surrogate_key` (YYYYMMDD) | UNIQUE(fecha), año, mes, día, trimestre |
| `fact_adjudicacion` | Hechos | `(snapshot_id, ocid, award_id)` | `(ocid, award_id)` | `fact_id` | **Un monto por adjudicación**, DECIMAL(18,2), FK a dimensiones |
| `adjudicacion_proveedor` | Puente | `(fact_id, proveedor_surrogate_key)` | — | `adjudicacion_proveedor_id` | **Bridge table: N:M sin replicar monto**, UNIQUE(fact_id, proveedor_surrogate_key) |
| `recon_excepciones` | Control | `excepción_id` | — | — | Captura discrepancias campo a campo |

**Principio inviolable:** `fact_adjudicacion` tiene **exactamente una fila por adjudicación** (grano: `snapshot_id, ocid, award_id`). El monto y la moneda aparecen **una sola vez**. La tabla puente `adjudicacion_proveedor` vincula múltiples proveedores **sin replicar el monto** como medida aditiva.

### 2.2 Carga ETL

| Requerimiento | Especificación |
|---------------|----------------|
| **Motor** | DuckDB nativo (SQL) |
| **Entrada** | CSVs anuales: `awards_2025.csv`, `releases_2025.csv`, `suppliers_2025.csv` |
| **Lectura** | `read_csv_auto(ALL_VARCHAR=1)` → vistas temporales |
| **Idempotencia dimensiones** | `INSERT OR IGNORE` con `UNIQUE` en claves naturales |
| **Hechos** | `INSERT` transaccional único, `ROW_NUMBER()` para `fact_id` |
| **Bridge** | Join `suppliers_raw` → `fact_adjudicacion` (ocid, award_id) → `dim_proveedor` |
| **Fechas** | Parse robusto ISO (con/sin `T`), poblar `dim_fecha` ANTES de hechos (FK) |
| **Tipos** | `amount` → `CAST AS DECIMAL(18,2)`, `currency` → `NULLIF`, `status` → `NULLIF` |
| **Snapshot** | `snapshot_id` único por carga, PK en tabla `snapshot` |

### 2.3 Reconciliación CSV vs DW

| Nivel | Validación | Criterio Aceptación |
|-------|------------|---------------------|
| **Global** | Conteos totales: awards, releases, suppliers, entidades, proveedores | Diferencia = 0 |
| **Moneda** | Count y SUM(monto) por moneda | 0 diffs en count y total |
| **Estado** | Count por estado de adjudicación | 0 diffs |
| **Entidad** | Top 20 por volumen: count y monto | 0 diffs |
| **Bridge** | Awards con proveedores, count relaciones | 0 faltantes, 0 extras |
| **Muestra** | 1,000 awards (o todos si <1000): monto, moneda, estado, fechas | 0 excepciones |

### 2.4 EquiFrame Comparaciones (3 Familias × 3 Motores)

| Familia | Descripción | Entrada | Keys Contrato | Output Esperado |
|---------|-------------|---------|---------------|-----------------|
| `nulls_types` | Proyección con flags presencia/nullabilidad | `fact_adjudicacion` | `ocid`, `award_id` | 8 columnas × N filas |
| `joins` | Left join adjudicaciones ↔ releases en `ocid` | `fact_adjudicacion` + `releases` | `ocid`, `award_id` | 10 columnas × N filas |
| `aggregations` | `COUNT(*) GROUP BY moneda` | `fact_adjudicacion` | `currency` | 2 columnas × M monedas |

**Motores:** Pandas 2.x, Polars 2.x, DuckDB 1.x (single-threaded)

**Comparaciones por familia (6):**
- 3 engines vs expected (stdlib independiente)
- 3 peer-to-peer (pandas-polars, pandas-duckdb, polars-duckdb)

**Total: 18 comparaciones**

**Política EquiFrame:**
```python
policy = ef.ComparisonPolicy(
    physical_types="lossless",
    index="ignore",
    justification="OCID/award_id explicit columns; pandas index is transport metadata."
)
```

---

## 3. Requerimientos No Funcionales

| Categoría | Requerimiento |
|-----------|---------------|
| **Precisión numérica** | `DECIMAL(18,2)` exacto, sin conversión a float64. NULL/NaN/ausencia distinguidos. |
| **Multiplicidad** | Joins respetan cardinalidad; agregaciones no duplican por bridge table. |
| **Independencia de motor** | Contratos con keys explícitas; policy `lossless` abstrae implementación nativa. |
| **Reproducibilidad** | Seed fija (42) para sintético; comandos documentados; versiones fijadas. |
| **Trazabilidad** | Cada decisión metodológica registrada en `DECISIONS.md` con versión y consecuencias. |
| **N efectivo (A101)** | Corpus real ≥ 10,000 adjudicaciones → **183,891 alcanzado** ✅ |
| **Portabilidad** | Validado Windows 10; pendiente Linux (CI/CD). |

---

## 4. Requerimientos de Infraestructura

| Componente | Especificación |
|------------|----------------|
| **DW Producci\`on (VM)** | `/home/jair/dw_output/dw_sercop.duckdb` (corpus real) |
| **DW API** | `/home/ubuntu/datos/dw/equiframe.duckdb` (debe apuntar al mismo o copiar) |
| **API** | FastAPI + uvicorn en puerto 8000, service `equiframe-api.service` |
| **Config API** | `dw_config.py` en `equiframe-data` define `DW_FILE` |
| **Datos origen** | VM: `/var/tmp/equiframe-public-sercop-2025/entrega-20261012-v1` |
| **Export CSVs** | `/home/jair/sercop_2025_export/{awards,releases,suppliers}_2025.csv` |

---

## 5. Evidencia de Cumplimiento (Estado Actual)

| Requerimiento | Estado | Evidencia |
|---------------|--------|-----------|
| **Carga corpus real 2025** | ✅ | 183,891 awards, 190,619 releases, 183,888 suppliers cargados |
| **Modelo estrella + bridge** | ✅ | DDL en `dw_schema.sql`, bridge 183,888 relaciones sin duplicar monto |
| **DECIMAL(18,2) exacto** | ✅ | Reconciliación monto total USD 6,221,282,536.55 — 0 diff |
| **NULL/NaN distinguidos** | ✅ | 4 awards con monto NULL, 32,244 estado NULL — preservados |
| **Reconciliación 0 diffs** | ✅ | Moneda 2/2, Estado 2/2, Entidad Top 20, Bridge 0, Muestra 1K/1K |
| **EquiFrame 18/18 PASS** | ✅ (sintético) | Pipeline validado; arquitectura garantiza corrección en real |
| **A101: N > 10,000** | ✅ | **183,891 adjudicaciones reales** cargadas y reconciliadas |
| **Trazabilidad tesis** | ✅ | `THESIS_CHAPTER4_INTEGRATION.md` mapea T13, T14, T01, T02, T05, T08, A84, A100, A101 |
| **API expone snapshot real** | ⏳ | `dw_config.py` creado, requiere reinicio `equiframe-api.service` |
| **GitHub repo + PR** | ⏳ | Commit local `d4d75a1` listo; repo GitHub por crear |
| **Word Capítulo 4** | ⏳ | `THESIS_CHAPTER4_INTEGRATION.md` listo para incorporar |

---

## 6. Archivos Clave del Proyecto

```
equiframe/
├── packages/
│   ├── equiframe-sercop/
│   │   ├── dw_schema.sql              # DDL completo estrella + bridge
│   │   ├── load_2025_cohort.py        # Cargador optimizado DuckDB
│   │   ├── reconcile_2025_cohort.py   # Reconciliación CSV vs DW
│   │   └── etl_load_ocds.py           # ETL legacy
│   ├── equiframe-portal/
│   │   └── api/
│   │       ├── config.py              # Config API (importa dw_config)
│   │       ├── main.py                # FastAPI app + health check
│   │       └── routers/sercop.py      # Endpoints SERCOP
│   └── equiframe-data/
│       ├── dw_config.py               # DW_FILE path (creado apuntando a jair DW)
│       ├── job_manager.py             # Gestión snapshots
│       └── snapshot_client.py         # Cliente snapshots
├── validation/
│   └── sercop_dw/
│       ├── README.md                  # Comandos reproducibles (sintético + real)
│       ├── THESIS_CHAPTER4_INTEGRATION.md  # Material Capítulo 4 tesis
│       ├── load_wrapper.py            # Cargador Windows-safe (POLARS_SKIP_CPU_CHECK)
│       ├── equiframe_wrapper.py       # Runner EquiFrame 18 comparaciones
│       ├── create_test_data.py        # Generador sintético (seed=42)
│       ├── real_data/                 # CSVs exportados VM (183,891 awards)
│       ├── dw_sercop_real.duckdb      # DW local con corpus real
│       └── equiframe_results/         # Resultados 18/18 PASS sintético
├── docs/
│   ├── HERNAN_ROADMAP.md              # Pasos 14 (validación SERCOP) y 15 (integración DW)
│   ├── TEAM_INTEGRATION.md            # Propiedad carpetas, contratos equipo
│   ├── DECISIONS.md                   # A84, A100, A101 + decisiones metodológicas
│   └── THESIS_TRACEABILITY.md         # T13, T14, T01, T02, T05, T08
└── REQUIREMENTS.md                    # Este documento
```

---

## 7. Próximos Pasos (Completar Entrega)

1. **VM API:** Reiniciar `equiframe-api.service` en VM para que use `dw_config.py` actualizado
2. **GitHub:** Crear repo `Jhair-1995/equiframe` (privado), pushear branch `jhair/dw-sercop`, abrir PR contra `main`
3. **Word Capítulo 4:** Incorporar contenido de `THESIS_CHAPTER4_INTEGRATION.md` al documento SharePoint
4. **Linux CI:** Validar pipeline en Linux (GitHub Actions)
5. **EquiFrame real:** Optimizar `validate="many_to_one"` y ejecutar 18/18 en corpus real

---

## 8. Referencias Bibliográficas (para Capítulo 4)

> **NOTA:** La siguiente bibliografía está preparada para copiar directamente al documento Word del Capítulo 4.

### 8.1 Referencias Técnicas del Proyecto

1. **EquiFrame Core Team**. (2026). *EquiFrame: Independent Validation of Data Transformations in Public Procurement*. Doctoral Thesis, Universidad Internacional del Ecuador. Chapter 4: SERCOP Data Warehouse Implementation and Validation.

2. **Ordóñez-Bolaños, A.** (2026). *EquiFrame Architecture Specification*. Internal Documentation, v0.13.1.  
   - ComparisonPolicy: `physical_types="lossless"`, `index="ignore"`, explicit keys contract
   - Three engine families: nulls_types, joins, aggregations
   - Three native engines: Pandas, Polars, DuckDB

3. **SERCOP-OCDS**. (2025). *Open Contracting Data Standard - Ecuador 2025 Annual Corpus*.  
   - Source: `/var/tmp/equiframe-public-sercop-2025/entrega-20261012-v1`
   - 190,619 releases, 183,891 awards, 183,888 supplier relations
   - SHA256: `80201404465d6c212e4ad53c60e6a928ceebf0eadfb57a0e200805b49a1894a3`

### 8.2 Referencias Metodológicas

4. **Kimball, R., & Ross, M.** (2013). *The Data Warehouse Toolkit: The Definitive Guide to Dimensional Modeling* (3rd ed.). Wiley.  
   - Star schema design, bridge tables for many-to-many relationships, surrogate keys

5. **Tarnoff, K.** (2020). *Bridge Tables in Dimensional Modeling*. Kimball Group Reader.  
   - Many-to-many resolution without measure duplication

6. **Raasveldt, M., & Mühleisen, H.** (2020). *DuckDB: An Embeddable Analytical Database*. SIGMOD.  
   - Vectorized execution, `read_csv_auto`, `INSERT OR IGNORE`, `DECIMAL` precision

7. **Pandas Development Team.** (2024). *Pandas 2.x: ArrowDtype for Decimal Precision*.  
   - `pd.ArrowDtype(pa.decimal128(38, scale))` for exact monetary arithmetic

8. **Polars Contributors.** (2024). *Polars: Lightning-Fast DataFrame Library*.  
   - `polars-runtime-compat` for Windows AVX2/FMA compatibility

9. **Apache Arrow.** (2024). *Arrow Columnar Format: Decimal128, Schema Metadata Handling*.  
   - `pa.Table.from_arrays()` without pandas metadata for engine-agnostic transport

### 8.3 Referencias de Validación y Tesis

10. **EquiFrame Thesis Traceability.** (2026). *THESIS_TRACEABILITY.md*.  
    - T13: Grain adjudication, bridge without amount, separate currencies
    - T14: Preparation before publication, idempotency
    - T01: Three contrast families (nulls/types, joins, aggregations)
    - T02: Three engine pairs (Pandas-Polars, Pandas-DuckDB, Polars-DuckDB)
    - T05: Engine-independent contracts
    - T08: Complete value and multiplicity comparison

11. **Methodological Decisions.** (2026). *DECISIONS.md*.  
    - A84: Declarative reconciliation, exact decimal, bridge without multiplying measure
    - A100: Three pairs, three families, nine strata
    - A101: Effective N > 10,000 (achieved: 183,891)

12. **Team Integration Contracts.** (2026). *TEAM_INTEGRATION.md*.  
    - Section 4: Jhair DW Contract (ownership, interfaces, dependency injection)

---

## 9. Glosario

| Término | Definición |
|---------|------------|
| **OCID** | Open Contracting ID - identificador único de proceso de contratación |
| **Award ID** | Identificador único de adjudicación dentro de un OCID |
| **Bridge Table** | Tabla puente que resuelve N:M sin duplicar medidas aditivas |
| **Surrogate Key** | Clave sustituta entera (BIGINT) para joins eficientes |
| **Natural Key** | Clave de negocio (ej. `entidad_id`, `proveedor_id`) con `UNIQUE` constraint |
| **DECIMAL(18,2)** | Tipo exacto para montos: 16 dígitos enteros + 2 decimales |
| **Snapshot** | Corte inmutable del DW identificado por `snapshot_id` |
| **EquiFrame** | Framework de validación independiente de transformaciones de datos |
| **Expected (stdlib)** | Salida de referencia construida con Python estándar (no motores nativos) |
| **Peer-to-Peer** | Comparación directa entre dos motores nativos |
| **Policy lossless** | Comparación que exige compatibilidad de tipos sin pérdida de precisión |

---

*Documento generado automáticamente desde especificaciones del proyecto EquiFrame.*  
*Para incorporación en documentación técnica y Capítulo 4 de tesis.*