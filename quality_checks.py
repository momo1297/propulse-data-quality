"""
Data Quality Checks — Propulse Analytics Pipeline
==================================================
Ces checks reproduisent les contrôles qu'une équipe data doit automatiser
avant toute mise en production d'un pipeline. En prod, ils tourneraient
quotidiennement (ex. Airflow/dbt tests) et bloqueraient la promotion
silver→gold si un seuil critique est dépassé.
"""

import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import duckdb

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
DATA_DIR = Path("../propulse-analytics-portfolio/data/silver")
REPORTS_DIR = Path("reports")
REPORTS_DIR.mkdir(exist_ok=True)

SUBSCRIBERS  = str(DATA_DIR / "subscribers.parquet")
TRANSACTIONS = str(DATA_DIR / "transactions.parquet")
EMAIL_EVENTS = str(DATA_DIR / "email_events.parquet")

con = duckdb.connect()

results: list[dict] = []


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def _fmt(passed: bool, label: str, count: int, explanation: str) -> dict:
    """Construit un résultat structuré et l'affiche en console."""
    status = "PASS" if passed else "FAIL"
    icon   = "✓" if passed else "✗"
    print(f"  [{status}] {icon}  {label}")
    if count > 0 or not passed:
        print(f"         → {count} ligne(s) concernée(s)")
    print(f"         {explanation}\n")
    return {
        "check": label,
        "status": status,
        "rows_affected": count,
        "explanation": explanation,
    }


# ---------------------------------------------------------------------------
# CHECK 1 — Completeness
# ---------------------------------------------------------------------------
# En production, des nulls sur les champs clés brisent les jointures
# downstream et faussent les métriques (taux de conversion, MRR).
# Un seuil de 1 % est typique pour des données transactionnelles :
# au-delà on soupçonne une régression dans le pipeline d'ingestion.
# ---------------------------------------------------------------------------
print("=" * 60)
print("CHECK 1 — Completeness")
print("=" * 60)

critical_cols = ["subscriber_id", "partner_id", "acquisition_date", "monthly_amount"]

total = con.execute(f"SELECT COUNT(*) FROM read_parquet('{SUBSCRIBERS}')").fetchone()[0]

for col in critical_cols:
    null_count = con.execute(f"""
        SELECT COUNT(*)
        FROM read_parquet('{SUBSCRIBERS}')
        WHERE {col} IS NULL
    """).fetchone()[0]

    pct = (null_count / total * 100) if total > 0 else 0
    passed = pct < 1.0
    expl = (
        f"{pct:.2f}% de nulls ({null_count}/{total}) — "
        + ("en dessous du seuil critique de 1 %." if passed
           else f"DÉPASSE le seuil de 1 % : jointures et agrégats compromis.")
    )
    results.append(_fmt(passed, f"Completeness · subscribers.{col}", null_count, expl))


# ---------------------------------------------------------------------------
# CHECK 2 — Duplicates
# ---------------------------------------------------------------------------
# Des doublons sur une PK signalent généralement une ingestion rejouée sans
# déduplication (ex. retry Kafka, double-load S3). En production, un
# subscriber_id dupliqué double-compte les revenus ; un transaction_id
# dupliqué peut déclencher un double-débit côté paiement.
# ---------------------------------------------------------------------------
print("=" * 60)
print("CHECK 2 — Duplicates")
print("=" * 60)

dup_sub = con.execute(f"""
    SELECT COUNT(*) FROM (
        SELECT subscriber_id
        FROM read_parquet('{SUBSCRIBERS}')
        GROUP BY subscriber_id
        HAVING COUNT(*) > 1
    )
""").fetchone()[0]

results.append(_fmt(
    dup_sub == 0,
    "Duplicates · subscribers.subscriber_id",
    dup_sub,
    (f"{dup_sub} subscriber_id(s) apparaissent plus d'une fois — "
     + ("aucun doublon détecté." if dup_sub == 0
        else "risque de double-comptage du MRR et des conversions.")),
))

dup_tx = con.execute(f"""
    SELECT COUNT(*) FROM (
        SELECT transaction_id
        FROM read_parquet('{TRANSACTIONS}')
        GROUP BY transaction_id
        HAVING COUNT(*) > 1
    )
""").fetchone()[0]

results.append(_fmt(
    dup_tx == 0,
    "Duplicates · transactions.transaction_id",
    dup_tx,
    (f"{dup_tx} transaction_id(s) en doublon — "
     + ("PK transactions propre." if dup_tx == 0
        else "doublon de paiement potentiel, à investiguer en urgence.")),
))


# ---------------------------------------------------------------------------
# CHECK 3 — Referential Integrity
# ---------------------------------------------------------------------------
# Un subscriber_id orphelin dans email_events ou transactions révèle soit
# une suppression GDPR mal propagée, soit un bug d'ingestion cross-sources.
# Ces orphelins faussent les calculs de LTV et les modèles de churn car on
# comptabilise de l'activité pour des profils inexistants.
# ---------------------------------------------------------------------------
print("=" * 60)
print("CHECK 3 — Referential Integrity")
print("=" * 60)

orphan_emails = con.execute(f"""
    SELECT COUNT(DISTINCT e.subscriber_id)
    FROM read_parquet('{EMAIL_EVENTS}') e
    LEFT JOIN read_parquet('{SUBSCRIBERS}') s
           ON e.subscriber_id = s.subscriber_id
    WHERE s.subscriber_id IS NULL
""").fetchone()[0]

results.append(_fmt(
    orphan_emails == 0,
    "Referential Integrity · email_events → subscribers",
    orphan_emails,
    (f"{orphan_emails} subscriber_id(s) dans email_events sans profil correspondant — "
     + ("intégrité référentielle OK." if orphan_emails == 0
        else "activité email orpheline : biais dans les métriques d'engagement.")),
))

orphan_tx = con.execute(f"""
    SELECT COUNT(DISTINCT t.subscriber_id)
    FROM read_parquet('{TRANSACTIONS}') t
    LEFT JOIN read_parquet('{SUBSCRIBERS}') s
           ON t.subscriber_id = s.subscriber_id
    WHERE s.subscriber_id IS NULL
""").fetchone()[0]

results.append(_fmt(
    orphan_tx == 0,
    "Referential Integrity · transactions → subscribers",
    orphan_tx,
    (f"{orphan_tx} subscriber_id(s) dans transactions sans profil correspondant — "
     + ("intégrité référentielle OK." if orphan_tx == 0
        else "revenus non attribuables : LTV et MRR faussés.")),
))


# ---------------------------------------------------------------------------
# CHECK 4 — Business Rules
# ---------------------------------------------------------------------------
# Ces règles encodent des invariants métier qu'aucune contrainte SQL ne peut
# exprimer sur des données parquet. Elles détectent des bugs de transformation
# (ex. date swappée) ou des cas impossibles dans la réalité (montant nul pour
# un abonné actif payant). Un modèle de churn entraîné sur ces données
# produirait des features corrompues sans ce filet de sécurité.
# ---------------------------------------------------------------------------
print("=" * 60)
print("CHECK 4 — Business Rules")
print("=" * 60)

# 4a — monthly_amount > 0 pour les abonnés convertis
bad_amount = con.execute(f"""
    SELECT COUNT(*)
    FROM read_parquet('{SUBSCRIBERS}')
    WHERE is_converted = TRUE
      AND (monthly_amount IS NULL OR monthly_amount <= 0)
""").fetchone()[0]

results.append(_fmt(
    bad_amount == 0,
    "Business Rule · monthly_amount > 0 pour convertis",
    bad_amount,
    (f"{bad_amount} converti(s) avec montant nul ou négatif — "
     + ("règle respectée." if bad_amount == 0
        else "MRR sous-estimé, ces lignes doivent être retraitées.")),
))

# 4b — churn_date > conversion_date (ordre temporel logique)
bad_churn_date = con.execute(f"""
    SELECT COUNT(*)
    FROM read_parquet('{SUBSCRIBERS}')
    WHERE churn_date IS NOT NULL
      AND conversion_date IS NOT NULL
      AND churn_date <= conversion_date
""").fetchone()[0]

results.append(_fmt(
    bad_churn_date == 0,
    "Business Rule · churn_date > conversion_date",
    bad_churn_date,
    (f"{bad_churn_date} enregistrement(s) où churn_date ≤ conversion_date — "
     + ("cohérence temporelle OK." if bad_churn_date == 0
        else "incohérence de timeline : durée d'abonnement négative, feature 'tenure' corrompue.")),
))

# 4c — engagement_score ∈ {0, 1, 2}
bad_score = con.execute(f"""
    SELECT COUNT(*)
    FROM read_parquet('{EMAIL_EVENTS}')
    WHERE engagement_score NOT BETWEEN 0 AND 2
""").fetchone()[0]

results.append(_fmt(
    bad_score == 0,
    "Business Rule · engagement_score ∈ [0, 2]",
    bad_score,
    (f"{bad_score} événement(s) avec score hors plage — "
     + ("plage de scores valide." if bad_score == 0
        else "valeurs aberrantes qui biaiseraient un modèle de scoring d'engagement.")),
))


# ---------------------------------------------------------------------------
# CHECK 5 — Anomaly Detection (volume mensuel des transactions)
# ---------------------------------------------------------------------------
# Une chute ou un pic soudain du volume de transactions indique souvent
# un incident de pipeline (perte de données, double-ingestion) plutôt
# qu'un vrai signal métier. Ce check z-score permet de distinguer les
# variations normales de saisonnalité des ruptures anormales, évitant
# d'alerter les équipes Finance sur de faux chiffres.
# ---------------------------------------------------------------------------
print("=" * 60)
print("CHECK 5 — Anomaly Detection (volume transactions / mois)")
print("=" * 60)

monthly_df = con.execute(f"""
    SELECT
        DATE_TRUNC('month', transaction_date) AS month,
        COUNT(*) AS tx_count
    FROM read_parquet('{TRANSACTIONS}')
    GROUP BY 1
    ORDER BY 1
""").fetchdf()

mean_tx = monthly_df["tx_count"].mean()
std_tx  = monthly_df["tx_count"].std()

# Évite la division par zéro si std = 0 (données parfaitement homogènes)
if std_tx and std_tx > 0:
    monthly_df["z_score"] = (monthly_df["tx_count"] - mean_tx) / std_tx
    anomalies = monthly_df[monthly_df["z_score"].abs() > 2.0]
else:
    monthly_df["z_score"] = 0.0
    anomalies = monthly_df.iloc[0:0]  # DataFrame vide

anomaly_count = len(anomalies)
passed_anomaly = anomaly_count == 0

if anomaly_count > 0:
    print("  Mois anormaux détectés :")
    for _, row in anomalies.iterrows():
        direction = "SPIKE" if row["z_score"] > 0 else "DROP"
        print(f"    {row['month'].strftime('%Y-%m')}  {int(row['tx_count'])} tx  "
              f"z={row['z_score']:+.2f}  [{direction}]")
    print()

expl = (
    f"Moyenne mensuelle : {mean_tx:.0f} tx, σ = {std_tx:.0f}. "
    + (f"{anomaly_count} mois dépassent ±2σ — potentiel incident pipeline."
       if anomaly_count > 0
       else "Aucun mois hors de ±2σ — volume transactionnel stable.")
)
results.append(_fmt(
    passed_anomaly,
    "Anomaly Detection · volume transactions mensuel",
    anomaly_count,
    expl,
))

# Enregistrer le détail des anomalies dans le rapport
anomaly_detail = []
for _, row in anomalies.iterrows():
    anomaly_detail.append({
        "month": row["month"].strftime("%Y-%m"),
        "tx_count": int(row["tx_count"]),
        "z_score": round(float(row["z_score"]), 4),
        "direction": "SPIKE" if row["z_score"] > 0 else "DROP",
    })


# ---------------------------------------------------------------------------
# Score global + rapport JSON
# ---------------------------------------------------------------------------
print("=" * 60)
print("SCORE GLOBAL")
print("=" * 60)

passed_checks = sum(1 for r in results if r["status"] == "PASS")
total_checks  = len(results)
score_pct     = round(passed_checks / total_checks * 100, 1)

print(f"  {passed_checks}/{total_checks} checks réussis  →  Score : {score_pct}%\n")

report = {
    "generated_at": datetime.now(timezone.utc).isoformat(),
    "data_dir": str(DATA_DIR.resolve()),
    "global_score_pct": score_pct,
    "checks_passed": passed_checks,
    "checks_total": total_checks,
    "results": results,
    "anomaly_detail": anomaly_detail,
}

report_path = REPORTS_DIR / "quality_report.json"
with open(report_path, "w", encoding="utf-8") as f:
    json.dump(report, f, ensure_ascii=False, indent=2)

print(f"  Rapport sauvegardé → {report_path}")

# Exit code non-zéro si au moins un check échoue (utile en CI/CD)
sys.exit(0 if score_pct == 100.0 else 1)
