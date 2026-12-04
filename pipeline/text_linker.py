"""Make text de-id consistent with the DICOM de-id by using the linker as a dictionary."""

import re
from dataclasses import dataclass, field

import pandas as pd


FIELDS = {
    "PatientName": {"patientname"},
    "PatientID": {"patientid", "mrn"},
    "AccessionNumber": {"accessionnumber"},
}

# Used when the DICOM name was blanked, so text is redacted rather than gapped.
BLANK_NAME_PLACEHOLDER = "[PERSONALNAME]"

# Shorter literals are too likely to collide with doses, counts or years.
MIN_TEXT_LENGTH = 4


def report_field(column: str) -> str | None:
    normalized = re.sub(r"[^a-z0-9]", "", column.lower())
    return next(
        (name for name, aliases in FIELDS.items() if normalized in aliases), None
    )


def _name_parts(original: str) -> list[tuple[str, str, str]]:
    if "^" in original:
        parts = [p.strip() for p in original.split("=")[0].split("^")]
        parts += [""] * (3 - len(parts))
        return [(parts[0], parts[1], parts[2])]
    if "," in original:
        family, _, rest = original.partition(",")
        given, _, middle = rest.strip().partition(" ")
        return [(family.strip(), given.strip(), middle.strip())]
    words = original.split()
    if len(words) == 2:
        return [(words[0], words[1], ""), (words[1], words[0], "")]
    return []


def _hyphen_forms(part: str) -> set[str]:
    return {part, part.replace("-", " "), part.replace(" ", "-")}


def _name_variants(original: str) -> set[str]:
    variants = {original}
    for family, given, middle in _name_parts(original):
        if not (family and given):
            continue
        for family_form in _hyphen_forms(family):
            for given_base in _hyphen_forms(given):
                given_forms = {given_base}
                if middle:
                    given_forms |= {
                        f"{given_base} {middle}",
                        f"{given_base} {middle[0]}",
                        f"{given_base} {middle[0]}.",
                    }
                for form in given_forms:
                    variants.update(
                        {
                            f"{form} {family_form}",
                            f"{family_form}, {form}",
                            f"{family_form} {form}",
                        }
                    )
    return variants


@dataclass
class LinkerLookup:
    by_field: dict[str, dict[str, set[str]]] = field(default_factory=dict)
    name_by_id: dict[str, set[tuple[str, str]]] = field(default_factory=dict)
    text_keys: dict[str, str] = field(default_factory=dict)

    def resolve(self, field_name: str, value: str) -> str | None:
        targets = self.by_field.get(field_name, {}).get(value.strip().casefold())
        return next(iter(targets)) if targets and len(targets) == 1 else None


def _linker_value(row: pd.Series, linker: pd.DataFrame, prefix: str, name: str) -> str:
    columns = [f"{prefix} {name}"]
    if name == "PatientID":
        columns.append(f"{prefix} MRN")
    present = {
        str(row[c]).strip() for c in columns if c in linker and str(row[c]).strip()
    }
    if len(present) > 1:
        raise ValueError(f"Linker has conflicting {prefix} PatientID/MRN values.")
    return next(iter(present), "")


def build_lookup(linker: pd.DataFrame) -> LinkerLookup:
    lookup = LinkerLookup(by_field={name: {} for name in FIELDS})
    all_targets: dict[str, set[str]] = {}
    for _, row in linker.iterrows():
        pairs = {
            name: (
                _linker_value(row, linker, "Original", name),
                _linker_value(row, linker, "Deidentified", name),
            )
            for name in FIELDS
        }
        if pairs["PatientName"][0] and not pairs["PatientName"][1]:
            pairs["PatientName"] = (pairs["PatientName"][0], BLANK_NAME_PLACEHOLDER)
        for name, (original, replacement) in pairs.items():
            if not original:
                continue
            variants = _name_variants(original) if name == "PatientName" else {original}
            for variant in variants:
                key = variant.casefold()
                lookup.by_field[name].setdefault(key, set()).add(replacement)
                if len(variant) >= MIN_TEXT_LENGTH:
                    all_targets.setdefault(key, set()).add(replacement)
        patient_id, patient_name = pairs["PatientID"][0], pairs["PatientName"]
        if patient_id and patient_name[0]:
            lookup.name_by_id.setdefault(patient_id.casefold(), set()).add(patient_name)
    # A literal shared by several fields/patients with different targets is unsafe.
    lookup.text_keys = {
        key: next(iter(targets))
        for key, targets in all_targets.items()
        if len(targets) == 1
    }
    return lookup


@dataclass
class LinkedReport:
    status: str
    # report column -> exact DICOM replacement for that cell
    columns: dict[str, str]


def link_reports(reports: pd.DataFrame, lookup: LinkerLookup) -> list[LinkedReport]:
    """
    Status: matched (every identifier resolved), partially_matched (some),
    unmatched (none), missing_identifier (no identifier values in the row).
    Unresolved cells are never guessed; generic redaction handles them.
    """
    id_columns = [(c, report_field(str(c))) for c in reports.columns]
    id_columns = [(c, f) for c, f in id_columns if f]
    results = []
    for _, row in reports.iterrows():
        resolved: dict[str, str] = {}
        total = 0
        # Resolve IDs/accessions first so a name column can use the patient's name.
        for column, name in sorted(
            id_columns, key=lambda item: item[1] == "PatientName"
        ):
            value = str(row[column]).strip()
            if not value:
                continue
            total += 1
            replacement = lookup.resolve(name, value)
            if replacement is None and name == "PatientName":
                for column_id, id_name in id_columns:
                    if id_name != "PatientID" or column_id not in resolved:
                        continue
                    names = lookup.name_by_id.get(
                        str(row[column_id]).strip().casefold()
                    )
                    if names and len(names) == 1:
                        replacement = next(iter(names))[1]
                        break
            if replacement is not None:
                resolved[column] = replacement
        if total == 0:
            status = "missing_identifier"
        elif len(resolved) == total:
            status = "matched"
        elif resolved:
            status = "partially_matched"
        else:
            status = "unmatched"
        results.append(LinkedReport(status, resolved))
    return results


def replacement_spans(text: str, lookup: LinkerLookup) -> list[tuple[int, int, str]]:
    folded = text.casefold()
    present = [key for key in lookup.text_keys if key in folded]
    if not present:
        return []
    pattern = re.compile(
        r"(?<!\w)(?:"
        + "|".join(re.escape(key) for key in sorted(present, key=len, reverse=True))
        + r")(?!\w)",
        re.IGNORECASE,
    )
    return [
        (m.start(), m.end(), lookup.text_keys[m.group().casefold()])
        for m in pattern.finditer(text)
    ]
