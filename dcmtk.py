import logging
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import xml.etree.ElementTree as ET

from tenacity import (
    RetryCallState,
    retry,
    retry_if_exception_type,
    retry_if_result,
    stop_after_attempt,
    wait_chain,
    wait_fixed,
)


class DCMTKError(Exception):
    pass


class DCMTKCommandError(DCMTKError):
    pass


class DCMTKParseError(DCMTKError):
    pass


def _get_default_dcmtk_home():
    if getattr(sys, "frozen", False):
        bundle_dir = os.path.abspath(os.path.dirname(sys.executable))
        dcmtk_home = os.path.join(bundle_dir, "_internal", "dcmtk")
    else:
        dcmtk_home = os.path.join(os.path.dirname(__file__), "dcmtk")
    return dcmtk_home


def _build_dcmtk_env():
    env = os.environ.copy()
    dcmtk_home = _get_default_dcmtk_home()
    env["DCMDICTPATH"] = os.path.join(dcmtk_home, "share", "dcmtk-3.6.9", "dicom.dic")
    env["DCMICONVPATH"] = os.path.join(dcmtk_home, "share", "dcmtk-3.6.9")
    return env


def _parse_find_xml(xml_content):
    try:
        root = ET.fromstring(xml_content)
    except ET.ParseError as e:
        raise DCMTKParseError(f"Failed to parse XML response: {e}")

    results = []

    for dataset in root.findall("data-set"):
        study_data = {}
        for element in dataset.findall("element"):
            name = element.get("name")
            value = element.text
            if name and value:
                study_data[name] = value

        if study_data:
            results.append(study_data)

    return results


def _parse_move_output(stderr, returncode):
    result = {
        "success": False,
        "num_completed": 0,
        "num_failed": 0,
        "num_warning": 0,
        "message": "",
    }

    if "Received Final Move Response (Success)" in stderr:
        result["success"] = True

        completed_match = re.search(r"Sub-Operations Complete:\s*(\d+)", stderr)
        if not completed_match:
            completed_match = re.search(
                r"Number of Completed Subopera[^:]*:\s*(\d+)", stderr
            )
        if completed_match:
            result["num_completed"] = int(completed_match.group(1))

        failed_match = re.search(r"Complete:\s*\d+,\s*Failed:\s*(\d+)", stderr)
        if failed_match:
            result["num_failed"] = int(failed_match.group(1))

        warning_match = re.search(r"Failed:\s*\d+,\s*Warning:\s*(\d+)", stderr)
        if warning_match:
            result["num_warning"] = int(warning_match.group(1))

        has_sub_operation_counts = completed_match is not None
        if not has_sub_operation_counts:
            # PACS reported success but no sub-operation counts (common with some PACS)
            result[
                "num_completed"
            ] = -1  # unknown count; files may have been received by storescp
            result["message"] = (
                "Move completed successfully (sub-operation counts not reported)"
            )
        elif (
            result["num_completed"] == 0
            and result["num_failed"] == 0
            and result["num_warning"] == 0
        ):
            result["message"] = (
                "Move completed with no sub-operations (no files retrieved)"
            )
        elif result["num_failed"] > 0 or result["num_warning"] > 0:
            result["message"] = (
                f"Move completed: {result['num_completed']} succeeded, "
                f"{result['num_failed']} failed, {result['num_warning']} warnings"
            )
        else:
            result["message"] = "Move completed successfully"
    else:
        if "Failed: UnableToProcess" in stderr:
            result["message"] = "Move failed: UnableToProcess"
        elif "Failed" in stderr:
            result["message"] = "Move failed"
        else:
            result["message"] = f"Move failed with exit code {returncode}"

    return result


def _log_find_retry(retry_state: RetryCallState):
    logging.info("Query failed. Retrying")


@retry(
    stop=stop_after_attempt(4),
    wait=wait_chain(wait_fixed(4), wait_fixed(16), wait_fixed(32)),
    retry=(
        retry_if_exception_type(DCMTKCommandError)
        | retry_if_exception_type(DCMTKParseError)
    ),
    before_sleep=_log_find_retry,
    reraise=True,
)
def find_studies(
    host,
    port,
    calling_aet,
    called_aet,
    query_params,
    query_level="STUDY",
    return_tags=None,
):
    """
    Query PACS for studies using findscu.

    Args:
        host: PACS hostname or IP address
        port: PACS DICOM port
        calling_aet: AE title of the calling application
        called_aet: AE title of the PACS
        query_params: Dict of DICOM tags to query (e.g. {"AccessionNumber": "12345"})
        query_level: Query/retrieve level (default: "STUDY")
        return_tags: Optional list of DICOM tags to retrieve in results

    Returns:
        List of dicts, one per matching study, with DICOM tag names as keys

    Raises:
        DCMTKCommandError: If findscu command fails
        DCMTKParseError: If XML response cannot be parsed
    """
    dcmtk_home = _get_default_dcmtk_home()
    findscu_binary = os.path.join(dcmtk_home, "bin", "findscu")

    temp_dir = tempfile.mkdtemp()
    xml_path = os.path.join(temp_dir, "output.xml")

    try:
        cmd = [
            findscu_binary,
            "-od",
            temp_dir,
            "-Xs",
            xml_path,
            "-aet",
            calling_aet,
            "-aec",
            called_aet,
            "-S",
            "-k",
            f"QueryRetrieveLevel={query_level}",
        ]

        for tag, value in query_params.items():
            cmd.extend(["-k", f"{tag}={value}"])

        if return_tags:
            for tag in return_tags:
                # Prevent overriding query constraints for keys specified in the return tag list.
                # Overriding could cause runaway queries by removing the query constraints.
                if tag not in query_params:
                    cmd.extend(["-k", tag])

        cmd.extend([host, str(port)])

        logging.debug(f"Running findscu: {' '.join(cmd)}")

        env = _build_dcmtk_env()
        result = subprocess.run(cmd, capture_output=True, text=True, env=env)

        if result.returncode != 0:
            raise DCMTKCommandError(
                f"findscu command failed with exit code {result.returncode}: {result.stderr}"
            )

        try:
            with open(xml_path, "r") as f:
                xml_content = f.read()
        except FileNotFoundError:
            raise DCMTKCommandError("findscu did not produce XML output file")

        return _parse_find_xml(xml_content)

    finally:
        try:
            shutil.rmtree(temp_dir)
        except Exception:
            pass


def _return_last_result(retry_state: RetryCallState):
    assert retry_state.outcome is not None
    return retry_state.outcome.result()


def _log_move_retry(retry_state: RetryCallState):
    logging.info("Move failed. Retrying")


@retry(
    stop=stop_after_attempt(4),
    wait=wait_chain(wait_fixed(4), wait_fixed(16), wait_fixed(32)),
    retry=retry_if_result(lambda result: not result["success"]),
    before_sleep=_log_move_retry,
    retry_error_callback=_return_last_result,
)
def move_study(
    host, port, calling_aet, called_aet, move_dest_aet, study_uid, query_level="STUDY"
):
    """
    Retrieve a study from PACS using movescu (C-MOVE).

    The PACS will push files to the DICOM listener (storescp) registered
    under the move_dest_aet. The listener must be started separately
    before calling this function.

    Args:
        host: PACS hostname or IP address
        port: PACS DICOM port
        calling_aet: AE title of the calling application
        called_aet: AE title of the PACS
        move_dest_aet: AE title of the move destination (where PACS sends files)
        study_uid: StudyInstanceUID to retrieve
        query_level: Query/retrieve level (default: "STUDY")

    Returns:
        Dict with keys: success (bool), num_completed (int), num_failed (int),
        num_warning (int), message (str)
    """
    dcmtk_home = _get_default_dcmtk_home()
    movescu_binary = os.path.join(dcmtk_home, "bin", "movescu")

    cmd = [
        movescu_binary,
        "-v",
        "-aet",
        calling_aet,
        "-aem",
        move_dest_aet,
        "-aec",
        called_aet,
        "-S",
        "-k",
        f"QueryRetrieveLevel={query_level}",
        "-k",
        f"StudyInstanceUID={study_uid}",
        host,
        str(port),
    ]

    logging.debug(f"Running movescu: {' '.join(cmd)}")

    env = _build_dcmtk_env()
    result = subprocess.run(cmd, capture_output=True, text=True, env=env)
    logging.debug(f"movescu output for study {study_uid}:\n{result.stderr.rstrip()}")

    parsed_result = _parse_move_output(result.stderr, result.returncode)

    if parsed_result["success"]:
        if parsed_result["num_completed"] == 0:
            logging.warning(
                f"C-MOVE for study {study_uid} completed but retrieved 0 files. "
                f"Failed: {parsed_result['num_failed']}, Warning: {parsed_result['num_warning']}"
            )
        elif parsed_result["num_completed"] == -1:
            logging.info(
                f"C-MOVE for study {study_uid}: completed (sub-operation counts not reported by PACS)"
            )
        else:
            logging.info(
                f"C-MOVE for study {study_uid}: Retrieved {parsed_result['num_completed']} files. "
                f"Failed: {parsed_result['num_failed']}, Warning: {parsed_result['num_warning']}"
            )
    else:
        logging.error(
            f"C-MOVE for study {study_uid} failed: {parsed_result['message']}"
        )

    return parsed_result


def _log_storescp_output(stream):
    """Copy storescp's output to the ``storescp`` logger, which
    ``configure_run_logging`` writes to its own file. Warnings and errors also
    go to the run log.
    """
    levels = {"W:": logging.WARNING, "E:": logging.ERROR, "F:": logging.ERROR}
    storescp_log = logging.getLogger("storescp")
    for line in stream:
        line = line.rstrip()
        level = levels.get(line[:2], logging.DEBUG)
        storescp_log.log(level, line)
        if level > logging.DEBUG:
            logging.log(level, f"storescp: {line}")


def start_storescp(port, output_dir, calling_aet=None):
    """
    Start a DICOM Store SCP listener that writes received files to output_dir.

    Args:
        port: Port to listen on
        output_dir: Directory where received DICOM files will be written
        calling_aet: Optional AE title for the SCP

    On POSIX, storescp forks a child per association so concurrent PACS
    deliveries are not serialized, and runs in its own process group so
    :func:`stop_storescp` can stop those children too.

    Returns:
        subprocess.Popen process handle
    """
    os.makedirs(output_dir, exist_ok=True)
    posix = os.name == "posix"

    dcmtk_home = _get_default_dcmtk_home()
    storescp_binary = os.path.join(dcmtk_home, "bin", "storescp")

    cmd = [
        storescp_binary,
        "-v",
        "-od",
        output_dir,
        "--sort-on-study-uid",
        "",
    ]
    if posix:
        cmd.append("--fork")
    if calling_aet:
        cmd.extend(["-aet", calling_aet])
    cmd.append(str(port))

    logging.debug(f"Starting storescp: {' '.join(cmd)}")

    env = _build_dcmtk_env()
    process = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        errors="replace",
        env=env,
        start_new_session=posix,
    )
    threading.Thread(
        target=_log_storescp_output, args=(process.stdout,), daemon=True
    ).start()
    return process


def _signal_storescp(process, sig):
    try:
        if os.name == "posix":
            os.killpg(process.pid, sig)  # listener + per-association children
        else:
            process.send_signal(sig)
    except ProcessLookupError:
        pass


def stop_storescp(process):
    """Terminate storescp and any association children it forked.

    Signals the whole process group even if the listener already exited, since
    forked children outlive it and may still be writing files.
    """
    if not process:
        return
    _signal_storescp(process, signal.SIGTERM)
    try:
        process.wait(timeout=10)
    except subprocess.TimeoutExpired:
        pass
    _signal_storescp(process, getattr(signal, "SIGKILL", signal.SIGTERM))
    process.wait()


def echo_pacs(host, port, calling_aet, called_aet):
    """
    Ping a PACS to check if it is reachable.

    Args:
        host: PACS hostname or IP address
        port: PACS DICOM port
        calling_aet: AE title of the calling application
        called_aet: AE title of the PACS

    Returns:
        Dict with keys: success (bool), message (str)
    """
    dcmtk_home = _get_default_dcmtk_home()
    echo_binary = os.path.join(dcmtk_home, "bin", "echoscu")
    cmd = [echo_binary, "-v", "-aet", calling_aet, "-aec", called_aet, host, str(port)]
    logging.debug(f"Running echoscu: {' '.join(cmd)}")

    env = _build_dcmtk_env()
    result = subprocess.run(cmd, capture_output=True, text=True, env=env)

    return {"success": result.returncode == 0, "message": result.stderr}
