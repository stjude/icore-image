import csv
import io
import logging
import os
import re
import sys
import time
import xml.etree.ElementTree as ET
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import TypedDict

import pandas as pd
import pydicom
from openpyxl import Workbook

from dcmtk import echo_pacs, find_studies, move_study, start_storescp, stop_storescp


@dataclass
class PacsConfiguration:
    host: str
    port: int
    aet: str


@dataclass
class Spreadsheet:
    dataframe: pd.DataFrame
    acc_col: str | None = None
    mrn_col: str | None = None
    date_col: str | None = None

    @classmethod
    def from_file(cls, path, acc_col=None, mrn_col=None, date_col=None):
        if path.endswith(".xlsx"):
            df = pd.read_excel(path)
        elif path.endswith(".csv"):
            df = pd.read_csv(path)
        else:
            raise ValueError(f"Unsupported file format: {path}")

        # Convert the date column from DICOM format (YYYYMMDD), which pandas
        # would otherwise read as an integer. Already-parsed date cells (e.g.
        # real Excel dates) pass through untouched.
        if date_col:
            df[date_col] = pd.to_datetime(df[date_col], format="%Y%m%d")

        return cls(dataframe=df, acc_col=acc_col, mrn_col=mrn_col, date_col=date_col)


class RunDirs(TypedDict):
    log_dir: str
    run_log_path: str
    appdata_dir: str


class HeaderExtractResult(TypedDict):
    num_files_processed: int
    num_studies: int


class ImageDeidLocalResult(TypedDict):
    num_images_saved: int
    num_images_quarantined: int


class PacsQueryResult(TypedDict):
    num_studies_found: int
    num_images_saved: int
    num_images_quarantined: int
    failed_query_indices: list[int]


class DeidExportResult(TypedDict):
    num_studies_found: int
    num_images_exported: int
    num_images_quarantined: int
    failed_query_indices: list[int]


class TextDeidResult(TypedDict):
    num_rows_processed: int
    output_file: str


class ImagineWorkflowResult(TypedDict):
    num_studies_found: int
    num_images_exported: int
    num_images_quarantined: int
    failed_query_indices: list[int]
    num_rows_processed: int
    output_file: str
    export_performed: bool
    num_header_files_processed: int
    num_studies_with_headers: int


def _build_mrn_date_query_and_filter(mrn, study_date, date_window_days):
    start_date = study_date - timedelta(days=date_window_days)
    end_date = study_date + timedelta(days=date_window_days)
    start_date_str = start_date.strftime("%Y%m%d")
    end_date_str = end_date.strftime("%Y%m%d")

    query_params = {"PatientID": mrn, "StudyDate": f"{start_date_str}-{end_date_str}"}

    start_minus_one = (start_date - timedelta(days=1)).strftime("%Y%m%d")
    end_plus_one = (end_date + timedelta(days=1)).strftime("%Y%m%d")
    filter_condition = (
        f'(PatientID.contains("{mrn}") * '
        f'StudyDate.isGreaterThan("{start_minus_one}") * '
        f'StudyDate.isLessThan("{end_plus_one}"))'
    )

    return query_params, filter_condition


def generate_queries_and_filter(
    spreadsheet, date_window_days=0, use_fallback_query=False
):
    query_params_list = []
    expected_values_list = []
    filter_conditions = []

    for i, row in spreadsheet.dataframe.iterrows():
        if spreadsheet.acc_col and pd.notna(row.get(spreadsheet.acc_col)):
            acc = str(row[spreadsheet.acc_col]).strip()
            query_params = {"AccessionNumber": f"*{acc}*"}
            query_params_list.append(query_params)
            expected_values_list.append((acc, len(query_params_list) - 1))
            filter_conditions.append(f'AccessionNumber.contains("{acc}")')

            if use_fallback_query and spreadsheet.mrn_col and spreadsheet.date_col:
                mrn = row.get(spreadsheet.mrn_col)
                study_date = row.get(spreadsheet.date_col)
                if (
                    pd.notna(mrn)
                    and pd.notna(study_date)
                    and isinstance(study_date, pd.Timestamp)
                ):
                    _, filter_condition = _build_mrn_date_query_and_filter(
                        str(mrn), study_date, date_window_days
                    )
                    filter_conditions.append(filter_condition)
        elif (
            spreadsheet.mrn_col
            and spreadsheet.date_col
            and pd.notna(row.get(spreadsheet.mrn_col))
            and pd.notna(row.get(spreadsheet.date_col))
        ):
            mrn = str(row[spreadsheet.mrn_col])
            study_date = row[spreadsheet.date_col]
            if not isinstance(study_date, pd.Timestamp):
                raise ValueError(
                    f"StudyDate must be in Excel date format (pd.Timestamp), got {type(study_date).__name__}: {study_date}"
                )

            query_params, filter_condition = _build_mrn_date_query_and_filter(
                mrn, study_date, date_window_days
            )
            query_params_list.append(query_params)
            filter_conditions.append(filter_condition)
        else:
            raise ValueError(
                "Row must have either acc_col or both mrn_col and date_col with valid values"
            )

    generated_filter = " + ".join(filter_conditions) if filter_conditions else None

    return query_params_list, expected_values_list, generated_filter


def combine_filters(user_filter, generated_filter):
    combined_filter = None
    if user_filter and generated_filter:
        combined_filter = f"({user_filter}) * ({generated_filter})"
    elif user_filter or generated_filter:
        combined_filter = user_filter or generated_filter
    return combined_filter


def validate_date_window_days(date_window_days):
    if date_window_days < 0 or date_window_days > 10:
        raise ValueError(
            f"date_window_days must be between 0 and 10, got {date_window_days}"
        )


def save_failed_queries_csv(
    failed_query_indices,
    query_spreadsheet,
    appdata_dir,
    failure_reasons,
    use_fallback_query=False,
):
    csv_path = os.path.join(appdata_dir, "failed_queries.csv")

    has_accession = query_spreadsheet.acc_col is not None
    has_mrn = query_spreadsheet.mrn_col is not None
    has_date = query_spreadsheet.date_col is not None

    if use_fallback_query and has_accession and has_mrn and has_date:
        headers = ["Accession Number", "MRN", "Date", "Failure Reason"]
    elif has_accession and has_mrn:
        headers = ["Accession Number", "MRN", "Failure Reason"]
    elif has_accession:
        headers = ["Accession Number", "Failure Reason"]
    elif has_mrn and has_date:
        headers = ["MRN", "Date", "Failure Reason"]
    else:
        raise ValueError(
            "Spreadsheet must have either acc_col or both mrn_col and date_col"
        )

    rows = []
    for index in failed_query_indices:
        if index < 0 or index >= len(query_spreadsheet.dataframe):
            logging.warning(f"Invalid query index {index}, skipping")
            continue

        row_data = query_spreadsheet.dataframe.iloc[index]
        csv_row = []

        if has_accession:
            acc = row_data.get(query_spreadsheet.acc_col)
            csv_row.append(str(acc) if pd.notna(acc) else "")

        if has_mrn:
            mrn = row_data.get(query_spreadsheet.mrn_col)
            csv_row.append(str(mrn) if pd.notna(mrn) else "")

        if has_date:
            date_val = row_data.get(query_spreadsheet.date_col)
            if pd.notna(date_val):
                if isinstance(date_val, pd.Timestamp):
                    csv_row.append(date_val.strftime("%Y-%m-%d"))
                else:
                    csv_row.append(str(date_val))
            else:
                csv_row.append("")

        failure_reason = failure_reasons.get(index, "Unknown failure")
        csv_row.append(failure_reason)

        rows.append(csv_row)

    with open(csv_path, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(headers)
        writer.writerows(rows)


def find_valid_pacs_list(pacs_list, application_aet):
    valid_pacs_list = []
    for pacs in pacs_list:
        try:
            result = echo_pacs(pacs.host, pacs.port, application_aet, pacs.aet)
            if result["success"]:
                valid_pacs_list.append(pacs)
            else:
                logging.warning(
                    f"Failed to ping PACS {pacs.host}:{pacs.port} (AE: {pacs.aet}): {result['message']}"
                )
                continue
        except Exception as e:
            logging.warning(
                f"Failed to ping PACS {pacs.host}:{pacs.port} (AE: {pacs.aet}): {e}"
            )
            continue
    return valid_pacs_list


def find_studies_from_pacs_list(
    pacs_list,
    query_params_list,
    application_aet,
    expected_values_list=None,
    fallback_spreadsheet=None,
    fallback_date_window_days=0,
    progress_callback=None,
):
    study_pacs_map = {}
    failed_query_indices = []
    failure_details = {}
    total_queries = len(query_params_list)

    expected_accessions_map = {}
    if expected_values_list:
        for expected_acc, query_index in expected_values_list:
            expected_accessions_map[query_index] = expected_acc

    if len(pacs_list) == 0:
        logging.warning("No valid PACS found")
        failed_query_indices = list(range(total_queries))
        for i in failed_query_indices:
            failure_details[i] = "Failed to find images"
        return study_pacs_map, failed_query_indices, failure_details

    total_queries_for_all_pacs = total_queries * len(pacs_list)
    overall_query_idx = 0
    for pacs in pacs_list:
        logging.info(f"Querying PACS: {pacs.host}:{pacs.port} (AE: {pacs.aet})")

        for i, query_params in enumerate(query_params_list):
            logging.info(f"Queried {i} / {total_queries} rows")
            logging.debug(f"Processing Excel row {i + 1}")
            if progress_callback:
                progress_callback(overall_query_idx, total_queries_for_all_pacs)
            overall_query_idx += 1

            try:
                return_tags = ["StudyInstanceUID", "StudyDate"]
                if i in expected_accessions_map:
                    return_tags.append("AccessionNumber")

                results = find_studies(
                    host=pacs.host,
                    port=pacs.port,
                    calling_aet=application_aet,
                    called_aet=pacs.aet,
                    query_params=query_params,
                    return_tags=return_tags,
                )

                for result in results:
                    study_uid = result.get("StudyInstanceUID")
                    if not study_uid or study_uid in study_pacs_map:
                        continue

                    if i in expected_accessions_map:
                        result_acc = result.get("AccessionNumber", "").strip()
                        expected_acc = expected_accessions_map[i]
                        if result_acc.casefold() != expected_acc.casefold():
                            logging.debug(
                                f"Rejecting study {study_uid}: AccessionNumber '{result_acc}' does not match expected '{expected_acc}'"
                            )
                            continue

                    study_pacs_map[study_uid] = (pacs, i)
                    logging.debug(
                        f"Found study {study_uid} on PACS {pacs.host}:{pacs.port}"
                    )

                    # Clear any prior failure for this query index since we found a study
                    if i in failed_query_indices:
                        failed_query_indices.remove(i)
                        failure_details.pop(i, None)

                if not results:
                    logging.warning(
                        f"No studies found for query {i + 1}: {query_params}"
                    )
            except Exception as e:
                logging.exception(
                    f"Failed to find studies for query {i + 1}: {e!s}. Moving on."
                )
                if i not in failed_query_indices:
                    failed_query_indices.append(i)
                    failure_details[i] = f"Failed to find images: {e!s}"

        logging.info(
            f"Queried {total_queries} / {total_queries} rows for PACS {pacs.host}:{pacs.port}"
        )

    query_indices_with_studies = set(
        query_index for _, query_index in study_pacs_map.values()
    )
    for i in range(total_queries):
        if i not in query_indices_with_studies and i not in failed_query_indices:
            failed_query_indices.append(i)
            failure_details[i] = "Failed to find images"

    logging.info(f"Found {len(study_pacs_map)} unique studies total")

    if fallback_spreadsheet is None or not failed_query_indices:
        return study_pacs_map, failed_query_indices, failure_details

    return _attempt_fallback_queries(
        pacs_list,
        application_aet,
        study_pacs_map,
        failed_query_indices,
        failure_details,
        fallback_spreadsheet,
        fallback_date_window_days,
    )


def _attempt_fallback_queries(
    pacs_list,
    application_aet,
    study_pacs_map,
    failed_indices,
    failure_details,
    spreadsheet,
    date_window_days,
):
    logging.info(
        f"Fallback: {len(failed_indices)} accession queries failed, checking fallback data (mrn_col='{spreadsheet.mrn_col}', date_col='{spreadsheet.date_col}')"
    )

    if not (spreadsheet.mrn_col and spreadsheet.date_col):
        logging.warning(
            "Fallback: mrn_col or date_col is empty/None, cannot attempt fallback"
        )
        for i in failed_indices:
            failure_details[i] = (
                failure_details.get(i, "Failed to find images")
                + " (no fallback data available)"
            )
        return study_pacs_map, failed_indices, failure_details

    df_columns = list(spreadsheet.dataframe.columns)
    if spreadsheet.mrn_col not in df_columns:
        logging.warning(
            f"Fallback: mrn_col '{spreadsheet.mrn_col}' not found in spreadsheet columns: {df_columns}"
        )
    if spreadsheet.date_col not in df_columns:
        logging.warning(
            f"Fallback: date_col '{spreadsheet.date_col}' not found in spreadsheet columns: {df_columns}"
        )

    fallback_queries = []
    fallback_index_map = {}

    for original_index in failed_indices:
        if original_index >= len(spreadsheet.dataframe):
            continue
        row = spreadsheet.dataframe.iloc[original_index]
        mrn = row.get(spreadsheet.mrn_col)
        study_date = row.get(spreadsheet.date_col)

        if (
            pd.notna(mrn)
            and pd.notna(study_date)
            and isinstance(study_date, pd.Timestamp)
        ):
            mrn = str(mrn)
            fallback_query, _ = _build_mrn_date_query_and_filter(
                mrn, study_date, date_window_days
            )
            fallback_index = len(fallback_queries)
            fallback_queries.append(fallback_query)
            fallback_index_map[fallback_index] = original_index
            logging.debug(
                f"Fallback: row {original_index} → MRN={mrn}, DateRange={fallback_query['StudyDate']}"
            )
        else:
            logging.warning(
                f"Fallback: row {original_index} skipped - mrn={mrn} (notna={pd.notna(mrn)}), date={study_date} (notna={pd.notna(study_date)}, is_timestamp={isinstance(study_date, pd.Timestamp)})"
            )
            failure_details[original_index] = (
                failure_details.get(original_index, "Failed to find images")
                + " (no fallback data available)"
            )

    if not fallback_queries:
        logging.warning(
            "Fallback: no valid fallback queries could be generated from failed rows"
        )
        return study_pacs_map, failed_indices, failure_details

    logging.info(
        f"Attempting fallback MRN+date queries for {len(fallback_queries)} failed accession queries"
    )

    fallback_study_map, fallback_failed, fallback_details = find_studies_from_pacs_list(
        pacs_list, fallback_queries, application_aet
    )

    for study_uid, (pacs, fallback_idx) in fallback_study_map.items():
        original_index = fallback_index_map[fallback_idx]
        if study_uid not in study_pacs_map:
            study_pacs_map[study_uid] = (pacs, original_index)

    final_failed = []
    final_details = {}

    recovered_indices = set()
    for study_uid, (pacs, fallback_idx) in fallback_study_map.items():
        recovered_indices.add(fallback_index_map[fallback_idx])

    fallback_failed_original = {fallback_index_map[fi] for fi in fallback_failed}

    for original_index in failed_indices:
        if original_index in recovered_indices:
            continue
        final_failed.append(original_index)
        if original_index in fallback_failed_original:
            final_details[original_index] = (
                "Accession query failed, fallback MRN+date query also failed"
            )
        elif (
            original_index not in failure_details
            or "no fallback data" in failure_details.get(original_index, "")
        ):
            final_details[original_index] = failure_details.get(
                original_index, "Failed to find images"
            )
        else:
            final_details[original_index] = (
                "Accession query failed, fallback MRN+date query also failed"
            )

    return study_pacs_map, final_failed, final_details


# How long a deferred delivery may go without a new file, once files have
# started arriving, before the wait gives up on the studies still incomplete.
DEFERRED_DELIVERY_IDLE_TIMEOUT = 60 * 60


def _count_received_by_study(output_dir, received_files):
    """Count unique received instances per StudyInstanceUID.

    ``received_files`` maps each file path to ``(size, (study, series, sop))``,
    or ``(size, None)`` for files that did not parse as DICOM (e.g. the ``._``
    AppleDouble sidecars macOS writes on exFAT/FAT volumes). It persists across
    polls so each file is parsed once; a file that failed to parse is retried
    only if its size changes, since storescp may still have been writing it.
    """
    for root, _dirs, files in os.walk(output_dir):
        for name in files:
            path = os.path.join(root, name)
            try:
                size = os.path.getsize(path)
            except OSError:
                continue
            cached = received_files.get(path)
            if cached and (cached[1] is not None or cached[0] == size):
                continue
            try:
                ds = pydicom.dcmread(
                    path,
                    stop_before_pixels=True,
                    specific_tags=[
                        "StudyInstanceUID",
                        "SeriesInstanceUID",
                        "SOPInstanceUID",
                    ],
                )
                triplet = (ds.StudyInstanceUID, ds.SeriesInstanceUID, ds.SOPInstanceUID)
            except Exception:
                triplet = None
            received_files[path] = (size, triplet)

    instances_by_study = {}
    for _size, triplet in received_files.values():
        if triplet:
            instances_by_study.setdefault(triplet[0], set()).add(triplet)
    return {uid: len(instances) for uid, instances in instances_by_study.items()}


def _count_expected_instances(study_pacs_map, application_aet):
    """C-FIND each study's NumberOfStudyRelatedInstances. 0 means unknown."""
    expected = {}
    for study_uid, (pacs, _query_index) in study_pacs_map.items():
        expected[study_uid] = 0
        try:
            results = find_studies(
                host=pacs.host,
                port=pacs.port,
                calling_aet=application_aet,
                called_aet=pacs.aet,
                query_params={"StudyInstanceUID": study_uid},
                query_level="STUDY",
                return_tags=["NumberOfStudyRelatedInstances"],
            )
            for result in results:
                if instances := result.get("NumberOfStudyRelatedInstances", 0):
                    try:
                        expected[study_uid] += int(instances)
                    except ValueError:
                        logging.warning(
                            f"Encountered non-integer NumberOfStudyRelatedInstances '{instances}'. Skipping count for study."
                        )
        except Exception as e:
            logging.warning(f"Failed to count instances for study {study_uid}: {e}")
        logging.debug(
            f"Study {study_uid}: PACS reports {expected[study_uid] or 'unknown'} instances"
        )
    return expected


def _log_series_breakdown(study_uid, pacs, application_aet, received_files):
    """Log, per series, how many instances the PACS reports against how many
    arrived, to show which part of an incomplete study is missing."""
    received = {}
    for _size, triplet in received_files.values():
        if triplet and triplet[0] == study_uid:
            received.setdefault(triplet[1], set()).add(triplet[2])
    try:
        series_list = find_studies(
            host=pacs.host,
            port=pacs.port,
            calling_aet=application_aet,
            called_aet=pacs.aet,
            query_params={"StudyInstanceUID": study_uid},
            query_level="SERIES",
            return_tags=[
                "SeriesInstanceUID",
                "Modality",
                "SeriesDescription",
                "NumberOfSeriesRelatedInstances",
            ],
        )
    except Exception as e:
        logging.warning(f"Failed to list series for study {study_uid}: {e}")
        return
    for series in series_list:
        series_uid = series.get("SeriesInstanceUID", "")
        logging.warning(
            f"Study {study_uid} series {series_uid} "
            f"({series.get('Modality') or 'unknown modality'}, "
            f"{series.get('SeriesDescription') or 'no description'}): "
            f"{len(received.get(series_uid, ()))}/"
            f"{series.get('NumberOfSeriesRelatedInstances') or 'unknown'} files"
        )


def _wait_for_deferred_delivery(
    output_dir, expected_by_study, timeout, storescp_process, received_files
):
    """Poll storescp output until every study has its expected files.

    Gives up once ``timeout`` has elapsed, or once files have started arriving
    and none have arrived for DEFERRED_DELIVERY_IDLE_TIMEOUT. Studies whose
    expected count is unknown (0) are only ever finished by one of those.

    Returns the study UIDs still short of their expected count.
    """
    POLL_INTERVAL = 30
    LOG_INTERVAL = 300  # 5 minutes

    expected_count = sum(expected_by_study.values())
    has_unknown = any(n == 0 for n in expected_by_study.values())

    start_time = time.time()
    last_log_time = start_time
    last_total = 0
    last_new_file_time = start_time
    last_poll_time = start_time

    logging.info(
        f"Deferred delivery: waiting for {expected_count} files across "
        f"{len(expected_by_study)} studies (timeout: {timeout}s)"
    )

    while True:
        now = time.time()
        elapsed = now - start_time
        received = _count_received_by_study(output_dir, received_files)
        actual = sum(received.get(uid, 0) for uid in expected_by_study)
        incomplete = {
            uid: (received.get(uid, 0), n)
            for uid, n in expected_by_study.items()
            if received.get(uid, 0) < n
        }
        if actual != last_total:
            last_new_file_time = now
            last_total = actual
        if now - last_poll_time > 10 * POLL_INTERVAL:
            # Nothing could be received while suspended, so that time does
            # not count as the delivery going idle.
            logging.warning(
                f"Deferred delivery: polling paused for {now - last_poll_time:.0f}s; "
                f"the computer may have been asleep."
            )
            last_new_file_time = now
        last_poll_time = now
        idle_time = now - last_new_file_time

        if storescp_process.poll() is not None:
            logging.error(
                f"storescp process died during deferred delivery wait. "
                f"Received {actual}/{expected_count} files."
            )
            return []

        if not incomplete and not has_unknown:
            logging.info(
                f"Deferred delivery complete: received {actual}/{expected_count} "
                f"files in {elapsed:.0f}s."
            )
            return []

        stopped = None
        if elapsed >= timeout:
            stopped = f"timeout reached after {elapsed:.0f}s"
        elif actual > 0 and idle_time >= DEFERRED_DELIVERY_IDLE_TIMEOUT:
            stopped = f"no new files for {idle_time:.0f}s"
        if stopped:
            logging.warning(
                f"Deferred delivery stopped waiting: {stopped}. "
                f"Received {actual}/{expected_count} files; "
                f"{len(incomplete)} studies incomplete."
            )
            for uid, (got, want) in incomplete.items():
                logging.warning(f"Study {uid} incomplete: {got}/{want} files")
            return list(incomplete)

        if now - last_log_time >= LOG_INTERVAL:
            logging.info(
                f"Deferred delivery: {actual}/{expected_count} files received, "
                f"{len(incomplete)} studies incomplete ({elapsed:.0f}s elapsed)"
            )
            last_log_time = now

        time.sleep(POLL_INTERVAL)


def move_studies_from_study_pacs_map(
    study_pacs_map,
    application_aet,
    output_dir,
    storescp_port,
    cmove_batch_size: int,
    deferred_delivery=False,
    deferred_delivery_timeout=172800,
    progress_callback=None,
):
    """Retrieve multiple studies from PACS using C-MOVE based on a study-to-PACS mapping.

    Starts a storescp listener on the given port, issues C-MOVE requests for
    each study, then stops the listener.

    When deferred_delivery is True, waits after each batch for its expected
    files (per the PACS's NumberOfStudyRelatedInstances) to arrive on disk.
    A study still incomplete when its batch's wait gives up does not hold up
    later batches.
    """
    storescp_process = start_storescp(
        storescp_port, output_dir, calling_aet=application_aet
    )
    time.sleep(2)  # Allow storescp to start listening

    try:
        successful_moves = 0
        failed_query_indices = []
        failure_details = {}
        total_studies = len(study_pacs_map)
        total_batches = (total_studies + cmove_batch_size - 1) // cmove_batch_size
        processed = 0
        received_files = {}  # path -> (size, triplet), shared across waits

        studies = list(study_pacs_map.items())
        for batch_start in range(0, total_studies, cmove_batch_size):
            batch_num = batch_start // cmove_batch_size
            batch_end = min(batch_start + cmove_batch_size, total_studies)
            batch = studies[batch_start:batch_end]

            logging.info(f"Processing C-MOVE batch {batch_num + 1} / {total_batches}")

            for study_idx, (study_uid, (pacs, query_index)) in enumerate(batch):
                logging.info(f"Retrieved {processed} / {total_studies} studies")
                logging.debug(f"Processing study from Excel row {query_index + 1}")
                if progress_callback:
                    progress_callback(batch_num, total_batches, study_idx, len(batch))

                try:
                    result = move_study(
                        host=pacs.host,
                        port=pacs.port,
                        calling_aet=application_aet,
                        called_aet=pacs.aet,
                        move_dest_aet=application_aet,
                        study_uid=study_uid,
                    )

                    processed += 1

                    if result["success"]:
                        if result["num_completed"] == 0:
                            # Explicitly 0 sub-operations reported — treat as failure
                            num_failed = result.get("num_failed", 0)
                            num_warning = result.get("num_warning", 0)
                            logging.warning(
                                f"C-MOVE for query {query_index + 1} (study {study_uid}) reported success "
                                f"but retrieved 0 files from {pacs.host}:{pacs.port}. "
                                f"Failed: {num_failed}, Warning: {num_warning}. Moving on."
                            )
                            if query_index not in failed_query_indices:
                                failed_query_indices.append(query_index)
                                if num_failed > 0 or num_warning > 0:
                                    failure_details[query_index] = (
                                        f"C-MOVE succeeded but retrieved 0 files (failed: {num_failed}, warning: {num_warning})"
                                    )
                                else:
                                    failure_details[query_index] = (
                                        "C-MOVE succeeded but retrieved 0 files (no sub-operations)"
                                    )
                        else:
                            # num_completed > 0 or -1 (unknown, PACS didn't report counts)
                            successful_moves += 1
                            logging.debug(
                                f"Successfully retrieved study {study_uid} from {pacs.host}:{pacs.port} "
                                f"({result['num_completed']} files)"
                            )
                    else:
                        logging.error(
                            f"Failed to retrieve study for query {query_index + 1}: {result['message']}. Moving on."
                        )
                        if query_index not in failed_query_indices:
                            failed_query_indices.append(query_index)
                            failure_details[query_index] = (
                                f"Failed to retrieve images: {result['message']}"
                            )

                except Exception as e:
                    logging.exception(
                        f"Exception while retrieving study for query {query_index + 1} "
                        f"(study {study_uid}): {e!s}. Moving on."
                    )
                    processed += 1
                    if query_index not in failed_query_indices:
                        failed_query_indices.append(query_index)
                        failure_details[query_index] = (
                            f"Exception during retrieval: {e!s}"
                        )

            if deferred_delivery:
                expected = _count_expected_instances(dict(batch), application_aet)
                logging.info(
                    f"Deferred delivery: expecting {sum(expected.values())} instances "
                    f"for batch {batch_num + 1}"
                )
                incomplete = _wait_for_deferred_delivery(
                    output_dir,
                    expected,
                    deferred_delivery_timeout,
                    storescp_process,
                    received_files,
                )
                for study_uid in incomplete:
                    _log_series_breakdown(
                        study_uid,
                        study_pacs_map[study_uid][0],
                        application_aet,
                        received_files,
                    )
            else:
                # Allow time for final files to be received by storescp
                time.sleep(5)

            logging.info(f"Processed C-MOVE batch {batch_num} / {total_batches} ")
        logging.info(f"Retrieved {processed} / {total_studies} studies")
    finally:
        stop_storescp(storescp_process)

    return successful_moves, failed_query_indices, failure_details


def query_and_retrieve_studies(
    pacs_list,
    query_params_list,
    expected_values_list,
    application_aet,
    retrieval_dir,
    storescp_port,
    cmove_batch_size,
    fallback_spreadsheet=None,
    fallback_date_window_days=0,
    deferred_delivery=False,
    deferred_delivery_timeout=172800,
    progress=None,
):
    """Query PACS for studies, then C-MOVE them into ``retrieval_dir``.

    Shared by the PACS gather stage and the image-query module. When a
    ``progress`` reporter is supplied, reports gather progress under the
    ``"gather"`` stage: the query phase fills the first third, C-MOVE the
    remaining two thirds (advancing per study).

    Returns ``(study_pacs_map, failed_query_indices, failure_details)``.
    """

    def on_query(done, total):
        if progress and total:
            progress.update("gather", (done / total) / 3.0, "Querying for images")

    def on_retrieve(batch_num, total_batches, study_idx, batch_len):
        if progress and total_batches and batch_len:
            within = (batch_num + study_idx / batch_len) / total_batches
            progress.update(
                "gather",
                1.0 / 3.0 + (2.0 / 3.0) * within,
                f"Batch {batch_num + 1} of {total_batches} — "
                f"retrieving study {study_idx + 1} of {batch_len}",
            )

    valid_pacs_list = find_valid_pacs_list(pacs_list, application_aet)

    study_pacs_map, failed_find_indices, find_failure_details = (
        find_studies_from_pacs_list(
            valid_pacs_list,
            query_params_list,
            application_aet,
            expected_values_list,
            fallback_spreadsheet=fallback_spreadsheet,
            fallback_date_window_days=fallback_date_window_days,
            progress_callback=on_query,
        )
    )

    _, failed_move_indices, move_failure_details = move_studies_from_study_pacs_map(
        study_pacs_map,
        application_aet,
        retrieval_dir,
        storescp_port,
        cmove_batch_size=cmove_batch_size,
        deferred_delivery=deferred_delivery,
        deferred_delivery_timeout=deferred_delivery_timeout,
        progress_callback=on_retrieve,
    )

    failed_query_indices = list(set(failed_find_indices + failed_move_indices))
    failure_details = {**find_failure_details, **move_failure_details}
    return study_pacs_map, failed_query_indices, failure_details


def sanitize_filename(filename: str) -> str:
    """Sanitize a filename by replacing invalid characters with underscores."""
    valid_chars_re = re.compile(r"[A-Za-z0-9._-]")
    sanitized = "".join(c if valid_chars_re.match(c) else "_" for c in filename)
    return sanitized


def appdata_dir_path(project_name: str | None, timestamp: str) -> str:
    """Single source of truth for a run's appdata directory name.

    Named ``PHI_<name>_<timestamp>`` when a project name is given, and
    ``PHI_<timestamp>`` (name segment omitted) otherwise.
    """
    icore_base = os.path.expanduser("~/Documents/iCore")
    name = (
        f"PHI_{sanitize_filename(project_name)}_{timestamp}"
        if project_name
        else f"PHI_{timestamp}"
    )
    final_path = os.path.join(icore_base, "appdata", name)
    # assert final_path is within the iCore base directory
    if not os.path.commonpath([final_path, icore_base]) == icore_base:
        raise ValueError(
            f"Computed appdata path '{final_path}' is not within base '{icore_base}'"
        )
    return final_path


def setup_run_directories(
    project_name: str | None = None, timestamp: str | None = None
) -> RunDirs:
    log_timestamp = datetime.now().strftime("%Y-%m-%d_%H-%M-%S")

    icore_base = os.path.expanduser("~/Documents/iCore")
    log_dir = os.path.join(icore_base, "logs", log_timestamp)
    # Namespace appdata per run via appdata_dir_path. ``timestamp`` lets a
    # caller key the appdata name to a stable value (e.g. a project's creation
    # timestamp); CLI runs that pass neither name nor timestamp get a
    # PHI_<timestamp> dir. Not created here — whichever path is actually used is
    # made by the caller (_prepare_run) so an unused default never
    # leaves a stray empty dir.
    appdata_dir = appdata_dir_path(project_name, timestamp or log_timestamp)

    os.makedirs(log_dir, exist_ok=True)

    run_log_path = os.path.join(log_dir, "run.txt")

    return {
        "log_dir": log_dir,
        "run_log_path": run_log_path,
        "appdata_dir": appdata_dir,
    }


def configure_run_logging(log_file_path, log_level=logging.INFO):
    log_format = "%(asctime)s - %(levelname)s - %(message)s"
    date_format = "%Y-%m-%d %H:%M:%S"
    logging.basicConfig(
        level=log_level,
        format=log_format,
        datefmt=date_format,
        handlers=[
            logging.FileHandler(log_file_path, mode="a"),
            logging.StreamHandler(sys.stdout),
        ],
        force=True,
    )

    logging.info(
        f"iCore version {os.environ.get('ICORE_VERSION', 'unknown')}; "
        f"log times are UTC{time.strftime('%z')}"
    )

    # storescp logs a few lines per received file, so its output gets its own
    # file next to the run log.
    storescp_log = logging.getLogger("storescp")
    for handler in storescp_log.handlers[:]:
        storescp_log.removeHandler(handler)
        handler.close()
    handler = logging.FileHandler(
        os.path.join(os.path.dirname(log_file_path), "storescp.txt"), mode="a"
    )
    handler.setFormatter(logging.Formatter(log_format, date_format))
    storescp_log.addHandler(handler)
    storescp_log.setLevel(logging.DEBUG)
    storescp_log.propagate = False


def format_number_with_commas(num):
    return f"{num:,}"


def count_dicom_files(directory):
    count = 0
    for root, dirs, files in os.walk(directory):
        for file in files:
            file_path = os.path.join(root, file)
            try:
                with open(file_path, "rb") as f:
                    f.seek(128)
                    if f.read(4) == b"DICM":
                        count += 1
            except OSError as e:
                logging.warning(
                    "Failed to read file '%s' while counting DICOM files: %s",
                    file_path,
                    e,
                )
                continue
    return count


def csv_string_to_xlsx(csv_string, output_path):
    if not csv_string or csv_string.strip() == "":
        pd.DataFrame().to_excel(output_path, index=False, engine="openpyxl")
        return

    cleaned_csv = _clean_ctp_csv_format(csv_string)
    headers, data_rows = _parse_csv_to_rows(cleaned_csv)

    if not data_rows:
        pd.DataFrame(columns=headers).to_excel(
            output_path, index=False, engine="openpyxl"
        )
        return

    df = _create_dataframe_with_dates(headers, data_rows)
    _write_excel_with_text_format(df, output_path)


def _clean_ctp_csv_format(csv_string):
    csv_string = csv_string.replace('="', '"').replace('"', '"')
    csv_string = csv_string.replace('=("', '"').replace('")', '"')
    return csv_string


def _parse_csv_to_rows(csv_string):
    reader = csv.reader(io.StringIO(csv_string))
    rows = list(reader)

    if not rows:
        return [], []

    headers = rows[0]
    data_rows = rows[1:]

    normalized_rows = []
    for row in data_rows:
        normalized_row = [
            row[i].strip() if i < len(row) else "" for i in range(len(headers))
        ]
        normalized_rows.append(normalized_row)

    return headers, normalized_rows


def _create_dataframe_with_dates(headers, data_rows):
    df = pd.DataFrame(data_rows, columns=headers, dtype=str)

    for col in df.columns:
        if _is_date_column(col):
            df[col] = df[col].apply(_parse_date_value)

    return df


def _is_date_column(column_name):
    return "date" in column_name.lower()


def _parse_date_value(value):
    if pd.isna(value) or value == "" or value == "nan":
        return value

    value_str = str(value).strip()
    date_formats = [("%Y%m%d", 8), ("%Y-%m-%d", 10), ("%m/%d/%Y", 10)]

    for date_format, expected_length in date_formats:
        if len(value_str) == expected_length:
            try:
                parsed_date = datetime.strptime(value_str, date_format)
                return pd.Timestamp(parsed_date)
            except ValueError:
                continue

    return value_str


def _write_excel_with_text_format(df, output_path):
    wb = Workbook()
    ws = wb.active

    ws.append(list(df.columns))

    for row_idx, row_data in df.iterrows():
        for col_idx, col_name in enumerate(df.columns, start=1):
            cell = ws.cell(row=row_idx + 2, column=col_idx)
            cell.value = row_data[col_name]

            if not _is_date_column(col_name):
                cell.number_format = "@"

    wb.save(output_path)


def validate_dicom_tags(tag_names):
    dictionary_path = os.path.join(
        os.path.dirname(__file__), "resources", "dictionary.xml"
    )

    if not os.path.exists(dictionary_path):
        raise ValueError(f"DICOM dictionary not found at {dictionary_path}")

    tree = ET.parse(dictionary_path)
    root = tree.getroot()

    valid_keywords = set()
    for element in root.findall(".//element[@key]"):
        keyword = element.get("key")
        if keyword:
            valid_keywords.add(keyword)

    invalid_tags = []
    for tag_name in tag_names:
        if tag_name not in valid_keywords:
            invalid_tags.append(tag_name)

    if invalid_tags:
        raise ValueError(f"Invalid DICOM tag names: {', '.join(invalid_tags)}")


def detect_and_validate_dates(df, tag_name):
    if tag_name not in df.columns:
        return False

    sample_values = df[tag_name].dropna().head(5)
    if len(sample_values) == 0:
        return False

    is_date_column = False
    for value in sample_values:
        if isinstance(value, (pd.Timestamp, datetime)):
            is_date_column = True
            break

    if is_date_column:
        for idx, value in df[tag_name].items():
            if pd.notna(value) and not isinstance(value, (pd.Timestamp, datetime)):
                raise ValueError(
                    f"Column {tag_name} has inconsistent date types at row {idx}: expected datetime, got {type(value).__name__}"
                )

    return is_date_column


def format_dicom_date(date_value):
    if isinstance(date_value, pd.Timestamp) or isinstance(date_value, datetime):
        return date_value.strftime("%Y%m%d")
    else:
        raise ValueError(
            f"Cannot format non-date value: {date_value} (type: {type(date_value).__name__})"
        )
