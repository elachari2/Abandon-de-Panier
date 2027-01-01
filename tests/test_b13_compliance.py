"""Automated non-destructive compliance audit verification suite for Ticket B13 (Phase 9).

Verifies all 12 acceptance test criteria without modifying any data, table, file,
checkpoint, secret, or running service:
 1. Presence of all 7 documents under `docs/compliance/`.
 2. Presence of verified legal references and official sources (Law 09-08 / CNDP & GDPR / EUR-Lex / EDPB).
 3. Coverage of all 15 known processing activities (`T-01`..`T-15`) with `À CONFIRMER` transparency.
 4. Coverage of all personal data categories (`user_id`, `user_session`, HMAC hashes, events, ML vars).
 5. Explicit distinction between pseudonymization (Art. 4(5)) and anonymization + HMAC limits.
 6. Identification of all 4 historical legacy Parquet files with raw PII (and confirmation they remain untouched).
 7. Coverage of all 8 data subject rights and cross-layer technical limitations (Delta VACUUM, Kafka, backups).
 8. Coverage of external services & international transfers (0 LLM API keys in `.env`, telemetry, registries).
 9. Coverage of 12 privacy risks (`R-01`..`R-12`), AIPD/DPIA distinction, and P0/P1/P2 action plan (`Planifiée`).
10. Zero real secrets or API keys exposed across all compliance documents.
11. Strict coherence with Ticket B12 governance documents (`docs/governance/*`).
12. Absence of any unjustified affirmative legal compliance certification claim.
"""

from __future__ import annotations

import re
from pathlib import Path

from dotenv import dotenv_values

PROJECT_ROOT = Path(__file__).resolve().parents[1]
COMP_DIR = PROJECT_ROOT / "docs" / "compliance"
GOV_DIR = PROJECT_ROOT / "docs" / "governance"
ENV_VALUES = {k: v for k, v in dotenv_values(PROJECT_ROOT / ".env").items() if v is not None}

REQUIRED_COMPLIANCE_DOCS = (
    "legal_scope_analysis.md",
    "processing_register.md",
    "data_subject_rights.md",
    "privacy_risk_assessment.md",
    "international_data_transfers.md",
    "compliance_action_plan.md",
    "b13_compliance_audit_report.md",
)


def _read(doc_name: str) -> str:
    return (COMP_DIR / doc_name).read_text(encoding="utf-8")


def test_01_all_seven_compliance_documents_exist() -> None:
    for name in REQUIRED_COMPLIANCE_DOCS:
        p = COMP_DIR / name
        assert p.is_file(), f"Missing required compliance document: {p}"
        assert len(p.read_text(encoding="utf-8")) > 2500, f"Document unexpectedly short: {name}"


def test_02_legal_references_and_official_sources_present() -> None:
    legal = _read("legal_scope_analysis.md")
    report = _read("b13_compliance_audit_report.md")
    combined = legal + "\n" + report

    # Moroccan Law 09-08 & CNDP official references
    for ref in (
        "09-08",
        "1-09-15",
        "5714",
        "cndp.ma",
        "236-2015",
        "F118",
        "Article 1",
        "Article 2",
        "Article 3",
        "Article 4",
        "Article 5",
        "Article 10",
        "Article 11",
        "Article 12",
        "Articles 23 et 24",
        "Articles 43 et 44",
    ):
        assert ref in combined, f"Missing Moroccan Law 09-08 / CNDP reference: {ref}"

    # EU GDPR official references
    for ref in (
        "2016/679",
        "eur-lex.europa.eu",
        "edpb.europa.eu",
        "Art. 3(1)",
        "Art. 3(2)",
        "Art. 4(5)",
        "Art. 5",
        "Art. 6",
        "Art. 12 à 22",
        "Art. 25",
        "Art. 28",
        "Art. 30",
        "Art. 32",
        "Art. 33",
        "Art. 35",
        "Art. 44 à 49",
    ):
        assert ref in combined, f"Missing GDPR / EDPB reference: {ref}"

    # Must NOT assume GDPR applies automatically; must contain explicit À CONFIRMER
    assert "pas automatiquement" in legal.lower()
    assert "À CONFIRMER" in legal


def test_03_all_fifteen_processing_activities_mapped() -> None:
    reg = _read("processing_register.md")
    for idx in range(1, 16):
        tid = f"T-{idx:02d}"
        assert f"### {tid} —" in reg, f"Missing detailed processing section: {tid}"
    for mandatory_field in (
        "**Finalité :**",
        "**Catégories de données :**",
        "**Personnes concernées :**",
        "**Source des données :**",
        "**Destinataires :**",
        "**Systèmes utilisés :**",
        "**Localisation connue des données :**",
        "**Durée de conservation :**",
        "**Mesures de sécurité :**",
        "**Base juridique éventuelle à examiner :**",
        "**Obligations réglementaires potentielles :**",
        "**Risques et écarts :**",
        "**Preuves techniques :**",
    ):
        assert reg.count(mandatory_field) >= 15, (
            f"Field '{mandatory_field}' appears fewer than 15 times ({reg.count(mandatory_field)})"
        )
    assert "À CONFIRMER" in reg


def test_04_personal_data_categories_documented() -> None:
    risk = _read("privacy_risk_assessment.md")
    reg = _read("processing_register.md")
    combined = risk + "\n" + reg
    for token in (
        "`user_id`",
        "`user_session`",
        "`user_id_hash`",
        "`user_session_hash`",
        "`session_id_hash`",
        "`event_time`",
        "`t0_first_cart_time`",
        "`product_id`",
        "`target_purchased`",
        "PERSONAL_DATA",
        "PSEUDONYMIZED_PERSONAL_DATA",
    ):
        assert token in combined, f"Missing personal data category token: {token}"


def test_05_explicit_distinction_pseudonymization_vs_anonymization_and_hmac_limits() -> None:
    risk = _read("privacy_risk_assessment.md")
    # Explicit non-anonymization statement
    assert "JAMAIS anonyme" in risk or "non anonymes" in risk.lower()
    assert "Art. 4(5)" in risk
    assert "Considérant 26" in risk
    # All 6 HMAC limits explicitly analyzed
    for concept in (
        "Protection et colocalisation de la clé",
        "corrélation",
        "informations auxiliaires",
        "données brutes",
        "fuite de la clé",
        "compromission de `HMAC_SECRET_KEY`",
    ):
        assert concept.lower() in risk.lower(), f"Missing HMAC limitation analysis: {concept}"


def test_06_historical_files_with_raw_identifiers_identified_and_untouched() -> None:
    reg = _read("processing_register.md")
    risk = _read("privacy_risk_assessment.md")
    plan = _read("compliance_action_plan.md")
    combined = reg + "\n" + risk + "\n" + plan

    legacy_paths = [
        "analytics/data/processed/session_features_oct2019.parquet",
        "lakehouse/data/bronze/events.parquet",
        "lakehouse/data/silver/events.parquet",
        "lakehouse/data/gold/session_kpis.parquet",
    ]
    for rel in legacy_paths:
        assert rel in combined or rel.split("/")[0] in combined, f"Legacy file not documented: {rel}"
        # Strict B13 constraint: zero historical file deleted!
        assert (PROJECT_ROOT / rel).is_file(), f"Historical file unexpectedly removed: {rel}"
    assert "analytics/data/processed/session_features_oct2019.parquet" in reg
    assert "lakehouse/data/silver/events.parquet" in reg
    assert "lakehouse/data/gold/session_kpis.parquet" in reg


def test_07_all_eight_data_subject_rights_and_technical_limits_covered() -> None:
    rights = _read("data_subject_rights.md")
    for right_label in (
        "Droit d'accès",
        "Droit de rectification",
        "Droit d'opposition",
        "Droit à l'effacement",
        "Droit à la limitation",
        "Droit à la portabilité",
        "Retrait du consentement",
        "Décisions individuelles automatisées",
    ):
        assert right_label in rights, f"Missing data subject right: {right_label}"

    for tech_limit in ("VACUUM", "Time Travel", "Kafka", "gold_bi.sqlite", "Parquet", "backups", "user_id"):
        assert tech_limit in rights, f"Missing technical storage/limit coverage in data_subject_rights.md: {tech_limit}"


def test_08_external_services_and_international_transfers_covered() -> None:
    transfers = _read("international_data_transfers.md")
    for service_token in (
        "Gemini",
        "docker.io",
        "quay.io",
        "pypi.org",
        "repo1.maven.org",
        "Grafana",
        "Superset",
        "SCARF_ANALYTICS",
        "GF_ANALYTICS_REPORTING_ENABLED",
        "236-2015",
        "F118",
        "Art. 43",
        "Art. 44 à 49",
    ):
        assert service_token in transfers, f"Missing transfer/service item: {service_token}"

    # Verify live `.env` indeed has NO LLM API keys configured
    llm_env_keys = [
        k for k in ENV_VALUES
        if any(p in k.upper() for p in ("GEMINI", "OPENAI", "ANTHROPIC", "COHERE", "MISTRAL", "HUGGINGFACE"))
    ]
    assert llm_env_keys == [], f"Unexpected LLM API key found in .env: {llm_env_keys}"


def test_09_privacy_risks_dpia_boundary_and_p0_p1_p2_action_plan() -> None:
    risk = _read("privacy_risk_assessment.md")
    plan = _read("compliance_action_plan.md")

    for idx in range(1, 13):
        assert f"**R-{idx:02d}**" in risk, f"Missing risk entry R-{idx:02d}"
    assert "n'est pas une AIPD/DPIA complète" in risk or "ne constitue pas une AIPD / DPIA" in risk
    assert "Article 35" in risk

    for aid in (
        "ACT-P0-01", "ACT-P0-02", "ACT-P0-03", "ACT-P0-04",
        "ACT-P1-01", "ACT-P1-02", "ACT-P1-03", "ACT-P1-04",
        "ACT-P2-01", "ACT-P2-02", "ACT-P2-03", "ACT-P2-04",
    ):
        assert f"**{aid}**" in plan, f"Missing action plan item: {aid}"
    # No planned action may falsely claim to be already completed in B13
    assert "| Réalisée |" not in plan
    assert "| Terminée |" not in plan


def test_10_zero_secrets_or_api_keys_exposed_in_compliance_docs() -> None:
    sensitive_vals = [
        v for k, v in ENV_VALUES.items()
        if len(v) >= 12 and any(tok in k.upper() for tok in ("PASS", "SECRET", "KEY", "TOKEN"))
    ]
    assert len(sensitive_vals) >= 10
    for name in REQUIRED_COMPLIANCE_DOCS:
        txt = _read(name)
        for sec in sensitive_vals:
            assert sec not in txt, f"Real secret value leaked in docs/compliance/{name}!"
        assert "BEGIN PRIVATE KEY" not in txt
        assert "BEGIN RSA PRIVATE KEY" not in txt


def test_11_coherence_with_b12_governance_documents() -> None:
    b12_docs = (
        "data_governance_policy.md",
        "data_catalog.md",
        "data_classification.md",
        "data_lineage.md",
        "access_control_matrix.md",
        "data_retention_policy.md",
    )
    for d in b12_docs:
        assert (GOV_DIR / d).is_file(), f"B12 governance doc missing: {d}"

    b12_cls = (GOV_DIR / "data_classification.md").read_text(encoding="utf-8")
    b13_all = "\n".join(_read(n) for n in REQUIRED_COMPLIANCE_DOCS)
    for shared_concept in (
        "PERSONAL_DATA",
        "PSEUDONYMIZED_PERSONAL_DATA",
        "INTERNAL",
        "CONFIDENTIAL",
        "bronze_events",
        "silver_events",
        "silver_sessions",
        "gold_session_features",
        "gold_bi.sqlite",
        "HMAC_SECRET_KEY",
    ):
        assert shared_concept in b12_cls or shared_concept in (GOV_DIR / "data_catalog.md").read_text(encoding="utf-8")
        assert shared_concept in b13_all, f"B12/B13 coherence gap on '{shared_concept}'"


def test_12_no_unjustified_claim_of_legal_compliance() -> None:
    report = _read("b13_compliance_audit_report.md")
    legal = _read("legal_scope_analysis.md")
    all_text = "\n".join(_read(n) for n in REQUIRED_COMPLIANCE_DOCS).lower()

    # Must explicitly disclaim legal compliance certification
    assert "ne constitue en aucun cas une certification juridique de conformité" in report.lower()
    assert "ne constitue pas un avis juridique" in legal.lower()

    # Must NEVER make unjustified affirmative compliance assertions
    forbidden_claims = [
        r"\ble projet est juridiquement conforme\b",
        r"\bpleinement conforme au rgpd\b",
        r"\bpleinement conforme à la loi 09-08\b",
        r"\b100\s*%\s*conforme au rgpd\b",
        r"\bconformité juridique certifiée\b",
    ]
    for pat in forbidden_claims:
        assert not re.search(pat, all_text), f"Unjustified legal compliance claim matched: {pat}"
