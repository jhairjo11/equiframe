#!/usr/bin/env python3
"""
Crea datos de prueba mínimos para validar el pipeline SERCOP 2025 localmente.
Estructura basada en README_COHORTE_2025.md
"""

import csv
from pathlib import Path
from decimal import Decimal
import random

random.seed(42)

output_dir = Path("C:/Users/JHAIR/Desktop/equiframe/validation/sercop_dw/test_data")
output_dir.mkdir(parents=True, exist_ok=True)

# 1. releases_2025.csv
releases = []
for i in range(100):
    ocid = f"ocds-test-{i:05d}"
    releases.append({
        "ocid": ocid,
        "id": f"release-{i:05d}",
        "buyer_id": f"BUYER-{random.randint(1, 20):03d}",
        "buyer_name": f"Entidad Pública {random.randint(1, 20)}",
        "initiationType": random.choice(["open", "selective", "direct"]),
        "date": f"2025-{random.randint(1, 12):02d}-{random.randint(1, 28):02d}T{random.randint(0, 23):02d}:{random.randint(0, 59):02d}:{random.randint(0, 59):02d}Z",
        "tag": random.choice(["tender", "award", "contract"]),
    })

with open(output_dir / "releases_2025.csv", "w", newline="", encoding="utf-8") as f:
    writer = csv.DictWriter(f, fieldnames=releases[0].keys())
    writer.writeheader()
    writer.writerows(releases)

# 2. awards_2025.csv
awards = []
for i in range(180):  # Some releases have multiple awards
    release = random.choice(releases)
    ocid = release["ocid"]
    release_id = release["id"]
    award_id = f"award-{i:05d}"
    currency = random.choice(["USD", "EUR"])
    # Amount with 2 decimal places
    amount = round(random.uniform(1000, 1000000), 2)
    status = random.choice(["active", "cancelled", "pending", "unsuccessful"])
    date = f"2025-{random.randint(1, 12):02d}-{random.randint(1, 28):02d}"

    awards.append({
        "ocid": ocid,
        "release_id": release_id,
        "id": award_id,
        "title": f"Adjudicación {award_id}",
        "description": f"Descripción para {award_id}",
        "amount": str(amount),
        "currency": currency,
        "date": date,
        "status": status,
        "correctedValue_amount": str(round(amount * random.uniform(0.95, 1.05), 2)),
        "correctedValue_currency": currency,
        "enteredValue_amount": str(amount),
        "enteredValue_currency": currency,
        "contractPeriod_startDate": f"2025-{random.randint(1, 12):02d}-{random.randint(1, 28):02d}",
        "contractPeriod_endDate": f"2026-{random.randint(1, 12):02d}-{random.randint(1, 28):02d}",
        "contractPeriod_maxExtentDate": f"2026-{random.randint(1, 12):02d}-{random.randint(1, 28):02d}",
        "contractPeriod_durationInDays": str(random.randint(30, 720)),
    })

awards_fieldnames = ["ocid", "release_id", "id", "title", "description", "amount", "currency", "date", "status",
                        "correctedValue_amount", "correctedValue_currency", "enteredValue_amount", "enteredValue_currency",
                        "contractPeriod_startDate", "contractPeriod_endDate", "contractPeriod_maxExtentDate", "contractPeriod_durationInDays"]

with open(output_dir / "awards_2025.csv", "w", newline="", encoding="utf-8") as f:
    writer = csv.DictWriter(f, fieldnames=awards_fieldnames)
    writer.writeheader()
    writer.writerows(awards)

# 3. suppliers_2025.csv (multiple suppliers per award for bridge table test)
suppliers = []
supplier_names = [
    "CONSTRUCTORA ECUADOR SA", "SERVICIOS INTEGRALES CIA LTDA", "TECNOLOGIA AVANZADA SA",
    "CONSULTORES ASOCIADOS EC", "INFRAESTRUCTURA Y OBRAS SA", "SOLUCIONES CORPORATIVAS CIA LTDA",
    "GRUPO EMPRESARIAL ECUADOR", "PROYECTOS Y MONTAJES SA", "INNOVACION TECNOLOGICA CIA LTDA",
    "COMERCIAL INDUSTRIAL ECUADOR", "SERVICIOS PROFESIONALES SA", "EQUIPOS Y MAQUINARIA CIA LTDA"
]

for award in awards:
    # Some awards have multiple suppliers (for bridge table testing)
    num_suppliers = random.choices([1, 2, 3], weights=[0.7, 0.2, 0.1])[0]
    for j in range(num_suppliers):
        suppliers.append({
            "ocid": award["ocid"],
            "release_id": award["release_id"],
            "award_id": award["id"],
            "id": f"supplier-{random.randint(1000, 9999)}",
            "name": random.choice(supplier_names),
        })

with open(output_dir / "suppliers_2025.csv", "w", newline="", encoding="utf-8") as f:
    writer = csv.DictWriter(f, fieldnames=suppliers[0].keys())
    writer.writeheader()
    writer.writerows(suppliers)

# 4. contracts_2025.csv (optional but good to have)
contracts = []
for award in awards[:150]:  # Not all awards have contracts
    contracts.append({
        "ocid": award["ocid"],
        "release_id": award["release_id"],
        "award_id": award["id"],
        "id": f"contract-{award['id'].split('-')[1]}",
        "amount": award["amount"],
        "currency": award["currency"],
        "dateSigned": f"2025-{random.randint(1, 12):02d}-{random.randint(1, 28):02d}",
        "period_startDate": award["contractPeriod_startDate"],
        "period_endDate": award["contractPeriod_endDate"],
    })

with open(output_dir / "contracts_2025.csv", "w", newline="", encoding="utf-8") as f:
    writer = csv.DictWriter(f, fieldnames=contracts[0].keys())
    writer.writeheader()
    writer.writerows(contracts)

# 5. planning_2025.csv
planning = []
for release in releases[:80]:
    planning.append({
        "ocid": release["ocid"],
        "release_id": release["id"],
        "budget_amount": str(round(random.uniform(5000, 2000000), 2)),
        "budget_currency": release["buyer_id"][-1] == "0" and "EUR" or "USD",
        "plan_id": f"plan-{release['id'].split('-')[1]}",
    })

with open(output_dir / "planning_2025.csv", "w", newline="", encoding="utf-8") as f:
    writer = csv.DictWriter(f, fieldnames=planning[0].keys())
    writer.writeheader()
    writer.writerows(planning)

# 6. metadata_2025.csv
with open(output_dir / "metadata_2025.csv", "w", newline="", encoding="utf-8") as f:
    f.write("key,value\n")
    f.write("version,1.0\n")
    f.write("cohort_year,2025\n")
    f.write("snapshot_date,2026-10-12\n")
    f.write("source,SERCOP-CSV-ANNUAL\n")

print(f"Test data created in {output_dir}")
print(f"  releases: {len(releases)}")
print(f"  awards: {len(awards)}")
print(f"  suppliers: {len(suppliers)}")
print(f"  contracts: {len(contracts)}")
print(f"  planning: {len(planning)}")