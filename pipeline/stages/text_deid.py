import logging
import os
import re
import string
import sys
from abc import ABC
from typing import Any, cast

import pandas as pd
from presidio_analyzer import (
    AnalyzerEngine,
    Pattern,
    PatternRecognizer,
)
from presidio_analyzer.nlp_engine import NlpEngine, NlpEngineProvider
from presidio_anonymizer import AnonymizerEngine
from presidio_anonymizer.entities import OperatorConfig, RecognizerResult

from pipeline.base import PipelineStage
from pipeline.context import PipelineContext
from pipeline.date_shift import shift_date
from pipeline.text_linker import (
    LinkerLookup,
    build_lookup,
    link_reports,
    replacement_spans,
)

logging.getLogger("presidio-analyzer").setLevel(logging.ERROR)
logging.getLogger("presidio-anonymizer").setLevel(logging.ERROR)


NLM_PRESERVE_MEDICAL = {
    "mediastinum",
    "ventricles",
    "paraspinal",
    "pleural",
    "calvarium",
    "conus",
    "medullaris",
    "schmorl",
    "multiplanar",
    "parenchyma",
    "md",
    "er",
    "copd",
    "ap",
    "lateral",
    "icu",
    "npo",
    "iv",
    "pneumonia",
    "pneumothorax",
    "effusion",
    "opacity",
    "consolidation",
    "mother",
    "father",
    "son",
    "daughter",
    "wife",
    "husband",
    "degrees",
    "cm",
    "mm",
    "ml",
    "mg",
    "dl",
    "kg",
    "ct",
    "mri",
    "xray",
    "x-ray",
    "pet",
    "ultrasound",
    "doppler",
    "head",
    "brain",
    "spine",
    "lumbar",
    "thoracic",
    "cervical",
    "chest",
    "abdomen",
    "pelvis",
    "cardiac",
    "heart",
    "liver",
    "kidney",
    "spleen",
    "gray",
    "grey",
    "white",
    "matter",
    "axial",
    "sagittal",
    "coronal",
    "vertex",
    "orbits",
    "globes",
    "extraocular",
    "paranasal",
    "sinuses",
    "maxillary",
    "frontal",
    "csf",
    "hydrocephalus",
    "intracranial",
    "hemorrhage",
    "infarction",
    "mass",
    "lesion",
    "fracture",
    "edema",
    "herniation",
    "stenosis",
    "disc",
    "vertebral",
    "spinal",
    "cord",
    "canal",
    "foramina",
    "pedicles",
    "sacrum",
    "coccyx",
    "iliac",
    "femur",
    "tibia",
    "fibula",
    "humerus",
    "radius",
    "ulna",
    "scaphoid",
    "aortic",
    "mitral",
    "tricuspid",
    "ventricular",
    "atrial",
    "myocardium",
    "pericardium",
    "endocardium",
    "septum",
    "chamber",
    "gallbladder",
    "bowel",
    "stomach",
    "duodenum",
    "colon",
    "appendix",
    "bladder",
    "prostate",
    "uterus",
    "ovary",
    "adnexa",
    "retroperitoneum",
    "breast",
    "mammogram",
    "angiogram",
    "venogram",
    "arthrogram",
    "myelogram",
    "cholangiogram",
    "intra-articular",
    "extra-axial",
    "patient",
    "male",
    "female",
    "year",
    "years",
    "old",
    "age",
    "exam",
    "examination",
    "study",
    "report",
    "findings",
    "impression",
    "history",
    "indication",
    "comparison",
    "technique",
    "protocol",
    "electronically",
    "signed",
    "dictated",
    "transcribed",
    "radiologist",
    "headaches",
    "headache",
    "dizziness",
    "pain",
    "symptoms",
    "soft",
    "bones",
    "joints",
    "tissues",
    "muscles",
    "tendons",
    "ligaments",
    "gray-white",
    "grey-white",
    "ethmoid",
}

NLM_REDACT_NAMES = {"pine"}

US_STATE_ABBREVIATIONS = (
    "AL|AK|AZ|AR|CA|CO|CT|DE|DC|FL|GA|HI|ID|IL|IN|IA|KS|KY|LA|ME|MD|MA|MI|MN|MS|"
    "MO|MT|NE|NV|NH|NJ|NM|NY|NC|ND|OH|OK|OR|PA|RI|SC|SD|TN|TX|UT|VT|VA|WA|WV|WI|WY|PR"
)

US_STATES_TO_KEEP = {
    "alabama",
    "alaska",
    "arizona",
    "arkansas",
    "california",
    "colorado",
    "connecticut",
    "delaware",
    "florida",
    "georgia",
    "hawaii",
    "idaho",
    "illinois",
    "indiana",
    "iowa",
    "kansas",
    "kentucky",
    "louisiana",
    "maine",
    "maryland",
    "massachusetts",
    "michigan",
    "minnesota",
    "mississippi",
    "missouri",
    "montana",
    "nebraska",
    "nevada",
    "new hampshire",
    "new jersey",
    "new mexico",
    "north carolina",
    "north dakota",
    "ohio",
    "oklahoma",
    "oregon",
    "pennsylvania",
    "rhode island",
    "south carolina",
    "south dakota",
    "tennessee",
    "texas",
    "utah",
    "vermont",
    "virginia",
    "west virginia",
    "wisconsin",
    "wyoming",
} | {s.lower() for s in US_STATE_ABBREVIATIONS.split("|")} - {"dc", "pr"}


def _subtract(start, end, spans):
    pieces = [(start, end)]
    for s, e, _ in spans: 
        pieces = [
            (left, right)
            for left, right in pieces
            for left, right in ((left, min(right, s)), (max(left, e), right))
            if left < right
        ]
    return pieces

def create_nlp_engine() -> NlpEngine:
    if getattr(sys, "frozen", False):
        bundle_dir = os.path.abspath(os.path.dirname(sys.executable))
        models_base_dir = os.path.join(bundle_dir, "_internal", "en_core_web_sm")
        model_subdir = None
        if os.path.isdir(models_base_dir):
            for entry in os.listdir(models_base_dir):
                full_path = os.path.join(models_base_dir, entry)
                if entry.startswith("en_core_web_sm-") and os.path.isdir(full_path):
                    model_subdir = full_path
                    break
        if model_subdir is None:
            raise FileNotFoundError(
                f"en_core_web_sm model not found in {models_base_dir}"
            )
        model_path = model_subdir
        from presidio_analyzer.nlp_engine import SpacyNlpEngine

        nlp_engine = SpacyNlpEngine(
            models=[{"lang_code": "en", "model_name": model_path}]
        )
    else:
        configuration = {
            "nlp_engine_name": "spacy",
            "models": [{"lang_code": "en", "model_name": "en_core_web_sm"}],
        }
        provider = NlpEngineProvider(nlp_configuration=configuration)
        nlp_engine = provider.create_engine()
    return nlp_engine


def create_analyzer_engine() -> AnalyzerEngine:
    nlp_engine = create_nlp_engine()
    analyzer = AnalyzerEngine(nlp_engine=nlp_engine, supported_languages=["en"])

    age_90 = PatternRecognizer(
        supported_entity="AGE90PLUS",
        name="age90",
        patterns=[
            Pattern(
                name="a1", regex=r"(9[0-9]|[1-9]\d{2,})(?=\s*years?\s*old)", score=1.0
            ),
            Pattern(
                name="a2", regex=r"(9[0-9]|[1-9]\d{2,})(?=\s*year\s*old)", score=1.0
            ),
            Pattern(name="a3", regex=r"(9[0-9]|[1-9]\d{2,})(?=\-year\-old)", score=1.0),
            Pattern(name="a4", regex=r"(?<=age:\s)(9[0-9]|[1-9]\d{2,})\b", score=1.0),
            Pattern(name="a5", regex=r"(?<=Age:\s)(9[0-9]|[1-9]\d{2,})\b", score=1.0),
            Pattern(
                name="a6",
                regex=r"(?<=is\s)(9[0-9]|[1-9]\d{2,})(?=\s*years?\s*old)",
                score=1.0,
            ),
            Pattern(name="a7", regex=r"(9[0-9]|[1-9]\d{2,})(?=\s*y/o\b)", score=1.0),
            Pattern(name="a8", regex=r"(9[0-9]|[1-9]\d{2,})(?=\s*y\.o\.)", score=1.0),
            Pattern(name="a9", regex=r"(9[0-9]|[1-9]\d{2,})(?=\s*yo\b)", score=1.0),
        ],
    )

    date_patterns = PatternRecognizer(
        supported_entity="DATEPATTERN",
        name="dates",
        patterns=[
            Pattern(name="d1", regex=r"\b\d{1,2}/\d{1,2}/\d{2,4}\b", score=0.95),
            Pattern(name="d2", regex=r"\b\d{1,2}-\d{1,2}-\d{4}\b", score=0.94),
            Pattern(
                name="d3",
                regex=r"\b(January|February|March|April|May|June|July|August|September|October|November|December)\s+\d{1,2},?\s+\d{4}\b",
                score=0.98,
            ),
            Pattern(
                name="d4",
                regex=r"\b(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)\.?\s+\d{1,2},?\s+\d{4}\b",
                score=0.96,
            ),
        ],
    )

    name_extras_recognizer = PatternRecognizer(
        supported_entity="NAMEPERSON",
        name="names",
        # Disables Presidio's default IGNORECASE flag.
        global_regex_flags=re.DOTALL | re.MULTILINE,
        patterns=[
            Pattern(name="n1", regex=r"\b[A-Z]\.[A-Z]\.\b", score=0.85),
            Pattern(name="n2", regex=r"\b[A-Z]\.\s[A-Z]\.\s[A-Z][a-z]+\b", score=0.9),
            Pattern(
                name="n3",
                regex=r"\b(?!\d+\-year)(?!\d+\-day)(?!follow\-)(?!year\-old)[A-Z][a-z]{2,}\-[A-Z][a-z]{2,}\b",
                score=0.85,
            ),
            Pattern(name="n4", regex=r"\bPine\b", score=0.8),
            Pattern(name="n5", regex=r"\bPatient\s+[A-Z]\.[A-Z]\.", score=0.9),
            Pattern(name="n6", regex=r"\bThe(?=\s+MD\b)", score=0.75),
            Pattern(
                name="n7",
                regex=r"(?<=(?i:\bdr\.)[ \t])[A-Z][A-Z'-]{2,}(?:[ \t]+[A-Z][A-Z'-]{2,})?\b",
                score=0.85,
            ),
        ],
    )

    medical_record_number_recognizer = PatternRecognizer(
        supported_entity="ALPHANUMERICID",
        name="mrn",
        patterns=[
            Pattern(name="m1", regex=r"\b\d{7}(?!\d)\b", score=0.97),
            Pattern(name="m2", regex=r"\b\d{8}(?!\d)\b", score=0.97),
            Pattern(name="m3", regex=r"\b\d{9}\b", score=0.97),
            Pattern(name="m4", regex=r"\b\d{10}\b", score=0.97),
            Pattern(name="m5", regex=r"\b[A-Z]{1,6}-\d{6,10}\b", score=0.98),
            Pattern(name="m6", regex=r"\b[A-Z]\d{7,9}\b", score=0.97),
            Pattern(name="m7", regex=r"\b[A-Z]{2,3}\d{4,8}\b", score=0.97),
            Pattern(name="m8", regex=r"\b[A-Z0-9]+-\d+-[A-Z0-9]+-\d+\b", score=0.98),
            Pattern(name="m9", regex=r"\b\d{2}-\d{2}-\d{4}\b", score=0.98),
        ],
    )

    phone_number_recognizer = PatternRecognizer(
        supported_entity="PHONENUMBER",
        name="phone",
        patterns=[
            Pattern(name="p1", regex=r"\(\d{3}\)\s*\d{3}-\d{4}", score=0.99),
            Pattern(name="p2", regex=r"\b\d{3}-\d{3}-\d{4}\b", score=0.98),
            Pattern(name="p3", regex=r"\b\d{3}\.\d{3}\.\d{4}\b", score=0.98),
        ],
    )

    address_recognizer = PatternRecognizer(
        supported_entity="LOCATION",
        name="address",
        patterns=[
            Pattern(
                name="addr1",
                regex=r"\b\d+\s+[A-Z][a-z]+\s+(?:Ave|St|Street|Road|Rd|Drive|Dr|Lane|Ln|Boulevard|Blvd|Court|Ct|Way|Circle|Cir),?\s+[A-Z][a-z]+,?\s+[A-Z]{2}(?:\s+\d{5})?\b",
                score=0.95,
            ),
            Pattern(
                name="addr2",
                regex=r"Address:\s+\d+\s+[A-Z][a-z]+\s+(?:Ave|St|Street|Road|Rd|Drive|Dr|Lane|Ln|Boulevard|Blvd),?\s+[A-Z][a-z]+,?\s+[A-Z]{2}\b",
                score=0.96,
            ),
        ],
    )

    zip_recognizer = PatternRecognizer(
        supported_entity="ZIPCODE",
        name="zip",
        # Disables Presidio's default IGNORECASE flag.
        global_regex_flags=re.DOTALL | re.MULTILINE,
        patterns=[
            ## detects 5 digit zip code, following a state abb
            Pattern(
                name="z1",
                regex=rf"(?<=,\s*(?:{US_STATE_ABBREVIATIONS}),?\s+)\d{{5}}(?:-\d{{4}})?\b",
                score=1.0,
            ),
            Pattern(
                ## detects a zip code following a label, such as: ZIP: 02193 ZIP CODE: 80011
                name="z2",
                regex=r"(?<=(?i:\bzip(?:\s*code)?(?:\s+prefix)?|\bpostal\s+code)\s*:?\s*)\d{3}(?:\d{2})?(?:-\d{4})?\b",
                score=1.0,
            ),
        ],
    )

    street_suffix = r"(?:Avenue|Ave|Street|St|Road|Rd|Drive|Dr|Lane|Ln|Boulevard|Blvd|Court|Ct|Way|Circle|Cir|Place|Pl|Terrace|Ter|Parkway|Pkwy|Highway|Hwy)\.?"
    unit = r"(?:Apt|Apartment|Unit|Suite|Ste|#)\.? ?[A-Z0-9-]+"
    city_state_zip = rf"(?:, [A-Z][a-z]+(?: [A-Z][a-z]+)*)?(?:,? (?:{US_STATE_ABBREVIATIONS}))?(?:,? \d{{5}}(?:-\d{{4}})?)?\b"
    geography_recognizer = PatternRecognizer(
        supported_entity="LOCATION",
        name="geography",
        global_regex_flags=re.DOTALL | re.MULTILINE,
        patterns=[
            Pattern(
                name="g1",
                regex=rf"\b(?:{unit},? )?\d+ (?:[A-Z][a-z]+ ){{1,3}}{street_suffix}(?:,? {unit})?{city_state_zip}",
                score=1.0,
            ),
            Pattern(
                name="g2",
                regex=rf"\bP\.? ?O\.? ?Box \d+{city_state_zip}",
                score=1.0,
            ),
            Pattern(
                name="g3",
                regex=r"(?<![\d.])-?\d{1,2}\.\d{4,},\s*-?\d{1,3}\.\d{4,}\b(?!\s*(?:mm|cm|ml|mg|kg|%))",
                score=1.0,
            ),
            Pattern(
                name="g4",
                regex=r"\b(?:the )?(?:(?:[A-Z][a-z]+ ){2,3}neighborhood|[A-Z][a-z]+ neighborhood(?= of [A-Z]))(?: of [A-Z][a-z]+(?: [A-Z][a-z]+)*)?",
                score=1.0,
            ),
        ],
    )

    ssn = PatternRecognizer(
        supported_entity="SSNUMBER",
        name="ssn",
        patterns=[
            Pattern(name="s1", regex=r"\b\d{3}-\d{2}-\d{4}\b", score=0.98),
        ],
    )

    email = PatternRecognizer(
        supported_entity="EMAILADDR",
        name="email",
        patterns=[
            Pattern(
                name="e1",
                regex=r"\b[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}\b",
                score=0.98,
            ),
        ],
    )

    ip_addr = PatternRecognizer(
        supported_entity="IPADDR",
        name="ip",
        patterns=[
            Pattern(
                name="i1", regex=r"\b\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}\b", score=0.9
            ),
        ],
    )

    analyzer.registry.add_recognizer(age_90)
    analyzer.registry.add_recognizer(date_patterns)
    analyzer.registry.add_recognizer(name_extras_recognizer)
    analyzer.registry.add_recognizer(medical_record_number_recognizer)
    analyzer.registry.add_recognizer(phone_number_recognizer)
    analyzer.registry.add_recognizer(address_recognizer)
    analyzer.registry.add_recognizer(zip_recognizer)
    analyzer.registry.add_recognizer(geography_recognizer)
    analyzer.registry.add_recognizer(ssn)
    analyzer.registry.add_recognizer(email)
    analyzer.registry.add_recognizer(ip_addr)

    return analyzer


def _build_medical_preserve(whitelist: list[str]) -> set[str]:
    medical_preserve = NLM_PRESERVE_MEDICAL.copy()
    if whitelist:
        medical_preserve.update(w.lower() for w in whitelist)
    return medical_preserve


def _register_blacklist_recognizers(
    analyzer: AnalyzerEngine, blacklist: list[str]
) -> None:
    for item in blacklist:
        rec = PatternRecognizer(
            supported_entity="BLACKLIST",
            name=f"bl_{hash(item)}",
            patterns=[Pattern(name="bl", regex=re.escape(item), score=1.0)],
        )
        analyzer.registry.add_recognizer(rec)


def scrub(
    data: list[Any],
    analyzer: AnalyzerEngine,
    anonymizer: AnonymizerEngine,
    medical_preserve: set[str],
    progress_callback=None,
    linker_lookup: LinkerLookup | None = None,
    date_shift_days: int | None = None,
) -> list[str]:
    entities = [
        "PERSON",
        "DATE_TIME",
        "LOCATION",
        "PHONE_NUMBER",
        "EMAIL_ADDRESS",
        "US_SSN",
        "AGE90PLUS",
        "DATEPATTERN",
        "NAMEPERSON",
        "ALPHANUMERICID",
        "PHONENUMBER",
        "SSNUMBER",
        "EMAILADDR",
        "IPADDR",
        "BLACKLIST",
        "ZIPCODE",
        "URL",
    ]

    operators = {
        "PERSON": OperatorConfig("replace", {"new_value": "[PERSONALNAME]"}),
        "NAMEPERSON": OperatorConfig("replace", {"new_value": "[PERSONALNAME]"}),
        "DATE_TIME": OperatorConfig("replace", {"new_value": "[DATE]"}),
        "DATEPATTERN": OperatorConfig("replace", {"new_value": "[DATE]"}),
        "LOCATION": OperatorConfig("replace", {"new_value": "[ADDRESS]"}),
        "PHONE_NUMBER": OperatorConfig("replace", {"new_value": "[ALPHANUMERICID]"}),
        "EMAIL_ADDRESS": OperatorConfig("replace", {"new_value": "[ALPHANUMERICID]"}),
        "US_SSN": OperatorConfig("replace", {"new_value": "[ALPHANUMERICID]"}),
        "AGE90PLUS": OperatorConfig("replace", {"new_value": "[AGE90+]"}),
        "ALPHANUMERICID": OperatorConfig("replace", {"new_value": "[ALPHANUMERICID]"}),
        "PHONENUMBER": OperatorConfig("replace", {"new_value": "[ALPHANUMERICID]"}),
        "SSNUMBER": OperatorConfig("replace", {"new_value": "[ALPHANUMERICID]"}),
        "EMAILADDR": OperatorConfig("replace", {"new_value": "[ALPHANUMERICID]"}),
        "IPADDR": OperatorConfig("replace", {"new_value": "[ALPHANUMERICID]"}),
        "BLACKLIST": OperatorConfig("replace", {"new_value": "[REDACTED]"}),
        "ZIPCODE": OperatorConfig("replace", {"new_value": "[ADDRESS]"}),
        "URL": OperatorConfig("replace", {"new_value": "[ALPHANUMERICID]"}),
    }
    if date_shift_days is not None:
        def shift(detected: str) -> str:
            return shift_date(detected, date_shift_days) or "[DATE]"

        shift_operator = OperatorConfig("custom", {"lambda": shift})
        operators["DATE_TIME"] = shift_operator
        operators["DATEPATTERN"] = shift_operator

    age_under_90 = re.compile(
        r"\b([1-8]?\d)\s*[-\s]*(year|yr)s?[-\s]*old\b", re.IGNORECASE
    )
    duration = re.compile(
        r"\b\d+\s+(weeks?|months?|days?|hours?|minutes?|seconds?)\b", re.IGNORECASE
    )
    time_12h = re.compile(r"\b\d{1,2}(am|pm)\b", re.IGNORECASE)
    time_colon = re.compile(r"\b\d{1,2}:\d{2}(\s*[AP]M)?\b", re.IGNORECASE)
    gestational = re.compile(r"\b\d{1,2}\s*weeks?\s*\d*\s*days?\b", re.IGNORECASE)
    measurement = re.compile(
        r"\b\d+(?:\.\d+)?\s*(cm|mm|ml|mg|kg|lb|oz|degrees?|dl|percent|%)\b",
        re.IGNORECASE,
    )
    blood_pressure = re.compile(r"\b\d{2,3}/\d{2,3}\b")
    year_only = re.compile(r"\b(19|20)\d{2}\b")
    relative_date = re.compile(r"\b(yesterday|today|tomorrow)\b", re.IGNORECASE)
    date_adjective = re.compile(
        r"\b(daily|weekly|monthly|annually|annual|nightly|biweekly|overnight)\b",
        re.IGNORECASE,
    )
    all_zeros = re.compile(r"\b0{7,}\b")
    hospital = re.compile(
        r"\b(Hospital|Medical Center|Clinic|Healthcare|Health System)\b", re.IGNORECASE
    )

    results = []
    for text_item in data:
        if progress_callback:
            progress_callback()
        text = str(text_item) if text_item is not None else ""
        text = "".join(c for c in text if c in string.printable)

        results_analysis = analyzer.analyze(
            text=text, entities=entities, language="en", score_threshold=0.5
        )

        filtered = []
        for result in results_analysis:
            if result.entity_type == "URL":
                # Redact every detected URL, preserving sentence punctuation.
                while result.end > result.start and text[result.end - 1] in ".,;!":
                    result.end -= 1
            detected = text[result.start : result.end]
            lower = detected.lower()

            if lower in NLM_REDACT_NAMES and result.entity_type == "PERSON":
                filtered.append(result)
                continue

            if lower in medical_preserve:
                continue

            if result.entity_type == "PERSON":
                detected_lower = detected.lower()
                if any(
                    term in detected_lower
                    for term in [
                        "parenchyma",
                        "gray-white",
                        "grey-white",
                        "paranasal",
                        "sinuses",
                        "brain",
                        "ct head",
                        "mri brain",
                    ]
                ):
                    continue
                if detected_lower in [
                    "ct",
                    "mri",
                    "x-ray",
                    "xray",
                    "head",
                    "brain",
                    "spine",
                    "chest",
                ]:
                    continue

            if re.match(
                r"\d+-year-old", text[max(0, result.start - 10) : result.end + 1]
            ):
                continue

            detected_words_list = detected.split()
            if result.entity_type == "PERSON":
                if any(
                    word.lower() in ["record", "chart", "visit", "case"]
                    for word in detected_words_list
                ):
                    if len(detected_words_list) == 1:
                        continue

            if all_zeros.match(detected):
                continue

            if result.entity_type == "ALPHANUMERICID":
                if re.match(r"^(\d)\1{6,}$", detected):
                    continue
                if re.search(r"(\d)\1{3,}$", detected) and len(detected) == 7:
                    continue

            if result.entity_type == "LOCATION" and hospital.search(detected):
                continue
            if (
                result.entity_type == "LOCATION"
                and detected.strip(" .,").lower() in US_STATES_TO_KEEP
            ):
                continue

            if result.entity_type == "DATE_TIME":
                if re.search(r"\b(9[0-9]|[1-9]\d{2,})\s*years?\s*old", detected):
                    continue
                if age_under_90.search(detected):
                    continue
                if duration.search(detected):
                    continue
                if time_12h.match(detected):
                    continue
                if time_colon.match(detected):
                    continue
                if year_only.fullmatch(detected):
                    continue
                if relative_date.search(detected):
                    continue
                if gestational.match(detected):
                    continue
                if date_adjective.search(detected):
                    continue

            if blood_pressure.fullmatch(detected):
                continue

            if measurement.search(detected):
                continue

            if re.match(r"^\d{1,2}\s+years?$", detected):
                continue

            if result.entity_type in ["ALPHANUMERICID", "IPADDR"] and re.match(
                r"^\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}$", detected
            ):
                parts = [int(p) for p in detected.split(".")]
                if all(p < 20 for p in parts):
                    continue

            filtered.append(result)

        spans = replacement_spans(text, linker_lookup) if linker_lookup else []
        cell_operators = dict(operators)
        protected_results = []
        for result in filtered:
            for start, end in _subtract(result.start, result.end, spans):
                if re.search(r"\w", text[start:end]): #skip bare whitespace gaps
                    protected_results.append(
                        RecognizerResult(result.entity_type, start, end, result.score)
                    )
        for i, (start, end, replacement) in enumerate(spans):
            entity = f"LINKER_{i}"
            cell_operators[entity] = OperatorConfig(
                "replace", {"new_value": replacement}
            )
            protected_results.append(RecognizerResult(entity, start, end, 1.0))
        filtered = sorted(protected_results, key=lambda x: x.start)
        anonymized = anonymizer.anonymize(
            text=text,
            analyzer_results=cast(list[RecognizerResult], filtered),
            operators=cell_operators,
        )
        results.append(anonymized.text)

    return results


class TextDeidStage(PipelineStage, ABC):
    """Stage 3: scrub an Excel file of PHI."""


class PresidioTextDeid(TextDeidStage):
    """Concrete text-deid stage backed by Presidio + custom recognizers."""

    progress_marker = ("text_deid", "De-identifying reports")

    def __init__(
        self,
        to_keep_list: list[str] | None = None,
        to_remove_list: list[str] | None = None,
        columns_to_drop: list[str] | None = None,
        columns_to_deid: list[str] | None = None,
    ) -> None:
        self.to_keep_list = to_keep_list
        self.to_remove_list = to_remove_list
        self.columns_to_drop = columns_to_drop
        self.columns_to_deid = columns_to_deid
        self.linker_data: pd.DataFrame | None = None

    def execute(self, ctx: PipelineContext) -> None:
        input_file = ctx.text_input_file
        if input_file is None:
            raise RuntimeError(
                "PresidioTextDeid requires ctx.text_input_file to be set before "
                "the stage runs."
            )

        logging.info(f"NLM-Matched Deidentification: {input_file}")

        self.linker_data = None
        if ctx.linker_file is not None:
            linker_data = pd.read_excel(
                ctx.linker_file, dtype=str, keep_default_na=False
            )
            required_columns = {
                "Original PatientName",
                "Deidentified PatientName",
                "Original AccessionNumber",
                "Deidentified AccessionNumber",
            }
            missing_columns = required_columns.difference(linker_data.columns)
            for prefix in ("Original", "Deidentified"):
                alternatives = {f"{prefix} PatientID", f"{prefix} MRN"}
                if not alternatives.intersection(linker_data.columns):
                    missing_columns.add(f"{prefix} PatientID or {prefix} MRN")
            if missing_columns:
                raise ValueError(
                    "Linker is missing required columns: "
                    + ", ".join(sorted(missing_columns))
                )
            self.linker_data = linker_data

        df = pd.read_excel(
            input_file, header=0, dtype=str, keep_default_na=False)
        linked_reports = None
        lookup = None
        if self.linker_data is not None:
            lookup = build_lookup(self.linker_data)
            linked_reports = link_reports(df, lookup)
            os.makedirs(ctx.appdata_dir, exist_ok=True)
            pd.DataFrame(
                {
                    # report_excel_row assumes the header is on Excel row 1 (data starts on row 2)
                    "report_excel_row": range(2, len(df) + 2),
                    "status": [report.status for report in linked_reports],
                }
            ).to_csv(
                os.path.join(ctx.appdata_dir, "report_link_status.csv"), index=False
            )

        if self.columns_to_drop:
            df = df.drop(columns=self.columns_to_drop, errors="ignore")

        # An explicit list (including an empty one) is authoritative; only a
        # None columns_to_deid falls back to deidentifying every column.
        columns_to_process = (
            self.columns_to_deid
            if self.columns_to_deid is not None
            else list(df.columns)
        )
        columns_to_process = [c for c in columns_to_process if c in df.columns]

        analyzer = create_analyzer_engine()
        anonymizer = AnonymizerEngine()
        _register_blacklist_recognizers(analyzer, self.to_remove_list or [])
        medical_preserve = _build_medical_preserve(self.to_keep_list or [])

        # Processing is column-major (all rows of a column, then the next), so
        # we report the running cell count across rows × columns. With a single
        # text column this is exactly "report N of total".
        total_cells = len(df) * len(columns_to_process)
        cells_done = 0

        def on_cell() -> None:
            nonlocal cells_done
            cells_done += 1
            if ctx.progress and total_cells:
                ctx.progress.update(
                    "text_deid",
                    cells_done / total_cells,
                    f"Processing {cells_done} of {total_cells} reports",
                )

        result_df = df.copy()
        for column in columns_to_process:
            logging.info(f"Processing: {column}")
            result_df[column] = scrub(
                df[column].tolist(),
                analyzer,
                anonymizer,
                medical_preserve,
                progress_callback=on_cell,
                linker_lookup=lookup,
                date_shift_days=ctx.date_shift_days,
            )

        if linked_reports is not None:
            for column in result_df.columns:
                values = result_df[column].tolist()
                changed = False
                for i, report in enumerate(linked_reports):
                    if column in report.columns:
                        values[i] = report.columns[column]
                        changed = True
                if changed:
                    result_df[column] = values

        os.makedirs(ctx.output_dir, exist_ok=True)
        output_file = os.path.join(ctx.output_dir, "output.xlsx")
        result_df.to_excel(output_file, index=False, header=True)

        logging.info(f"Complete: {output_file}")
        ctx.text_output_file = output_file
        ctx.text_rows_processed = len(result_df)
