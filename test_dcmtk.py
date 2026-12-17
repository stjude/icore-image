import signal
from unittest import mock

import pytest

from dcmtk import (
    DCMTKCommandError,
    DCMTKParseError,
    _parse_move_output,
    echo_pacs,
    find_studies,
    move_study,
    start_storescp,
    stop_storescp,
)

FINDSCU_SINGLE_ACCESSION_XML = """<?xml version="1.0" encoding="UTF-8"?>
<responses type="C-FIND">
<data-set xfer="1.2.840.10008.1.2.1" name="Little Endian Explicit">
<element tag="0008,0005" vr="CS" vm="1" len="10" name="SpecificCharacterSet">ISO_IR 192</element>
<element tag="0008,0050" vr="SH" vm="1" len="8" name="AccessionNumber">ACC12345</element>
<element tag="0008,0052" vr="CS" vm="1" len="6" name="QueryRetrieveLevel">STUDY</element>
<element tag="0008,0054" vr="AE" vm="1" len="12" name="RetrieveAETitle">ORTHANC_TEST</element>
<element tag="0020,000d" vr="UI" vm="1" len="64" name="StudyInstanceUID">1.2.826.0.1.3680043.8.498.19219017759098709637263425563099910928</element>
</data-set>
</responses>"""

FINDSCU_NO_RESULTS_XML = """<?xml version="1.0" encoding="UTF-8"?>
<responses type="C-FIND">
</responses>"""

FINDSCU_MULTIPLE_PATIENT_DATE_XML = """<?xml version="1.0" encoding="UTF-8"?>
<responses type="C-FIND">
<data-set xfer="1.2.840.10008.1.2.1" name="Little Endian Explicit">
<element tag="0008,0005" vr="CS" vm="1" len="10" name="SpecificCharacterSet">ISO_IR 192</element>
<element tag="0008,0020" vr="DA" vm="1" len="8" name="StudyDate">20240120</element>
<element tag="0008,0052" vr="CS" vm="1" len="6" name="QueryRetrieveLevel">STUDY</element>
<element tag="0008,0054" vr="AE" vm="1" len="12" name="RetrieveAETitle">ORTHANC_TEST</element>
<element tag="0010,0020" vr="LO" vm="1" len="6" name="PatientID">PAT001</element>
<element tag="0020,000d" vr="UI" vm="1" len="64" name="StudyInstanceUID">1.2.826.0.1.3680043.8.498.69882352604142477905047235985890195048</element>
</data-set>
<data-set xfer="1.2.840.10008.1.2.1" name="Little Endian Explicit">
<element tag="0008,0005" vr="CS" vm="1" len="10" name="SpecificCharacterSet">ISO_IR 192</element>
<element tag="0008,0020" vr="DA" vm="1" len="8" name="StudyDate">20240115</element>
<element tag="0008,0052" vr="CS" vm="1" len="6" name="QueryRetrieveLevel">STUDY</element>
<element tag="0008,0054" vr="AE" vm="1" len="12" name="RetrieveAETitle">ORTHANC_TEST</element>
<element tag="0010,0020" vr="LO" vm="1" len="6" name="PatientID">PAT001</element>
<element tag="0020,000d" vr="UI" vm="1" len="64" name="StudyInstanceUID">1.2.826.0.1.3680043.8.498.19219017759098709637263425563099910928</element>
</data-set>
</responses>"""

FINDSCU_PATIENT_EXACT_DATE_XML = """<?xml version="1.0" encoding="UTF-8"?>
<responses type="C-FIND">
<data-set xfer="1.2.840.10008.1.2.1" name="Little Endian Explicit">
<element tag="0008,0005" vr="CS" vm="1" len="10" name="SpecificCharacterSet">ISO_IR 192</element>
<element tag="0008,0020" vr="DA" vm="1" len="8" name="StudyDate">20240115</element>
<element tag="0008,0052" vr="CS" vm="1" len="6" name="QueryRetrieveLevel">STUDY</element>
<element tag="0008,0054" vr="AE" vm="1" len="12" name="RetrieveAETitle">ORTHANC_TEST</element>
<element tag="0010,0020" vr="LO" vm="1" len="6" name="PatientID">PAT001</element>
<element tag="0020,000d" vr="UI" vm="1" len="64" name="StudyInstanceUID">1.2.826.0.1.3680043.8.498.19219017759098709637263425563099910928</element>
</data-set>
</responses>"""

FINDSCU_SERIES_LEVEL_XML = """<?xml version="1.0" encoding="UTF-8"?>
<responses type="C-FIND">
<data-set xfer="1.2.840.10008.1.2.1" name="Little Endian Explicit">
<element tag="0008,0005" vr="CS" vm="1" len="10" name="SpecificCharacterSet">ISO_IR 192</element>
<element tag="0008,0052" vr="CS" vm="1" len="6" name="QueryRetrieveLevel">SERIES</element>
<element tag="0008,0054" vr="AE" vm="1" len="12" name="RetrieveAETitle">ORTHANC_TEST</element>
<element tag="0020,000d" vr="UI" vm="1" len="64" name="StudyInstanceUID">1.2.826.0.1.3680043.8.498.19219017759098709637263425563099910928</element>
<element tag="0020,000e" vr="UI" vm="1" len="64" name="SeriesInstanceUID">1.2.826.0.1.3680043.8.498.38702350352998616920101262660579778889</element>
</data-set>
</responses>"""

MOVESCU_SUCCESS_STDERR = """I: Requesting Association
I: Association Accepted (Max Send PDV: 16372)
I: Sending Move Request (MsgID 1)
I: Request Identifiers:
I:
I: # Dicom-Data-Set
I: # Used TransferSyntax: Little Endian Explicit
I: (0008,0052) CS [STUDY]                                  #   6, 1 QueryRetrieveLevel
I: (0020,000d) UI [1.2.826.0.1.3680043.8.498.12345]       #  64, 1 StudyInstanceUID
I:
I: Move Response 1 (Pending)
I: Sub-Operations Remaining: 10, Completed: 0, Failed: 0, Warning: 0
I: Move Response 2 (Pending)
I: Sub-Operations Remaining: 5, Completed: 5, Failed: 0, Warning: 0
I: Received Final Move Response (Success)
I: Sub-Operations Complete: 10, Failed: 0, Warning: 0
I: Releasing Association"""

MOVESCU_FAILURE_STDERR = """I: Requesting Association
I: Association Accepted (Max Send PDV: 16372)
I: Sending Move Request (MsgID 1)
I: Request Identifiers:
I:
I: # Dicom-Data-Set
I: # Used TransferSyntax: Little Endian Explicit
I: (0008,0052) CS [STUDY]                                  #   6, 1 QueryRetrieveLevel
I: (0020,000d) UI [9.9.9.9.9.9.9.9]                        #  16, 1 StudyInstanceUID
I:
W: Move response with error status (Failed: UnableToProcess)
I: Received Final Move Response (Failed: UnableToProcess)
I: Releasing Association"""


def test_find_studies_single_result(tmp_path):
    def mock_run(*args, **kwargs):
        xml_path = None
        for i, arg in enumerate(args[0]):
            if arg == "-Xs":
                xml_path = args[0][i + 1]
                break
        assert xml_path is not None

        with open(xml_path, "w") as f:
            f.write(FINDSCU_SINGLE_ACCESSION_XML)

        return mock.Mock(returncode=0, stdout="", stderr="")

    with mock.patch("tempfile.NamedTemporaryFile") as mock_temp:
        mock_temp.return_value.__enter__.return_value.name = str(
            tmp_path / "response.xml"
        )
        with mock.patch("subprocess.run", side_effect=mock_run):
            with mock.patch("time.sleep"):
                results = find_studies(
                    host="localhost",
                    port=11112,
                    calling_aet="TEST_SCU",
                    called_aet="ORTHANC_TEST",
                    query_params={"AccessionNumber": "ACC12345"},
                    return_tags=["StudyInstanceUID"],
                )

    assert len(results) == 1
    assert results[0]["AccessionNumber"] == "ACC12345"
    assert (
        results[0]["StudyInstanceUID"]
        == "1.2.826.0.1.3680043.8.498.19219017759098709637263425563099910928"
    )
    assert results[0]["QueryRetrieveLevel"] == "STUDY"


def test_find_studies_multiple_results(tmp_path):
    def mock_run(*args, **kwargs):
        xml_path = None
        for i, arg in enumerate(args[0]):
            if arg == "-Xs":
                xml_path = args[0][i + 1]
                break
        assert xml_path is not None

        with open(xml_path, "w") as f:
            f.write(FINDSCU_MULTIPLE_PATIENT_DATE_XML)

        return mock.Mock(returncode=0, stdout="", stderr="")

    with mock.patch("tempfile.NamedTemporaryFile") as mock_temp:
        mock_temp.return_value.__enter__.return_value.name = str(
            tmp_path / "response.xml"
        )
        with mock.patch("subprocess.run", side_effect=mock_run):
            with mock.patch("time.sleep"):
                results = find_studies(
                    host="localhost",
                    port=11112,
                    calling_aet="TEST_SCU",
                    called_aet="ORTHANC_TEST",
                    query_params={
                        "PatientID": "PAT001",
                        "StudyDate": "20240101-20240131",
                    },
                    return_tags=["StudyInstanceUID"],
                )

    assert len(results) == 2
    assert results[0]["PatientID"] == "PAT001"
    assert results[0]["StudyDate"] == "20240120"
    assert results[1]["StudyDate"] == "20240115"


def test_find_studies_no_results(tmp_path):
    def mock_run(*args, **kwargs):
        xml_path = None
        for i, arg in enumerate(args[0]):
            if arg == "-Xs":
                xml_path = args[0][i + 1]
                break
        assert xml_path is not None

        with open(xml_path, "w") as f:
            f.write(FINDSCU_NO_RESULTS_XML)

        return mock.Mock(returncode=0, stdout="", stderr="")

    with mock.patch("tempfile.NamedTemporaryFile") as mock_temp:
        mock_temp.return_value.__enter__.return_value.name = str(
            tmp_path / "response.xml"
        )
        with mock.patch("subprocess.run", side_effect=mock_run):
            with mock.patch("time.sleep"):
                results = find_studies(
                    host="localhost",
                    port=11112,
                    calling_aet="TEST_SCU",
                    called_aet="ORTHANC_TEST",
                    query_params={"AccessionNumber": "NONEXISTENT"},
                    return_tags=["StudyInstanceUID"],
                )

    assert len(results) == 0


def test_find_studies_command_error(tmp_path):
    def mock_run(*args, **kwargs):
        return mock.Mock(returncode=1, stdout="", stderr="Error: command failed")

    with mock.patch("tempfile.NamedTemporaryFile") as mock_temp:
        mock_temp.return_value.__enter__.return_value.name = str(
            tmp_path / "response.xml"
        )
        with mock.patch("subprocess.run", side_effect=mock_run):
            with mock.patch("time.sleep"):
                with pytest.raises(DCMTKCommandError, match="findscu command failed"):
                    find_studies(
                        host="localhost",
                        port=11112,
                        calling_aet="TEST_SCU",
                        called_aet="ORTHANC_TEST",
                        query_params={"AccessionNumber": "TEST"},
                        return_tags=["StudyInstanceUID"],
                    )


def test_move_study_success(tmp_path):
    def mock_run(*args, **kwargs):
        return mock.Mock(returncode=0, stdout="", stderr=MOVESCU_SUCCESS_STDERR)

    with mock.patch("subprocess.run", side_effect=mock_run):
        with mock.patch("time.sleep"):
            result = move_study(
                host="localhost",
                port=11112,
                calling_aet="TEST_SCU",
                called_aet="ORTHANC_TEST",
                move_dest_aet="TEST_AET",
                study_uid="1.2.826.0.1.3680043.8.498.12345",
            )

    assert result["success"] is True
    assert result["num_completed"] == 10
    assert result["num_failed"] == 0
    assert result["num_warning"] == 0


def test_move_study_failure(tmp_path):
    def mock_run(*args, **kwargs):
        return mock.Mock(returncode=69, stdout="", stderr=MOVESCU_FAILURE_STDERR)

    with mock.patch("subprocess.run", side_effect=mock_run):
        with mock.patch("time.sleep"):
            result = move_study(
                host="localhost",
                port=11112,
                calling_aet="TEST_SCU",
                called_aet="ORTHANC_TEST",
                move_dest_aet="TEST_AET",
                study_uid="9.9.9.9.9.9.9.9",
            )

    assert result["success"] is False
    assert "UnableToProcess" in result["message"]


def test_invalid_xml_response(tmp_path):
    def mock_run(*args, **kwargs):
        xml_path = None
        for i, arg in enumerate(args[0]):
            if arg == "-Xs":
                xml_path = args[0][i + 1]
                break
        assert xml_path is not None

        with open(xml_path, "w") as f:
            f.write("<invalid>xml</that><is>broken")

        return mock.Mock(returncode=0, stdout="", stderr="")

    with mock.patch("tempfile.NamedTemporaryFile") as mock_temp:
        mock_temp.return_value.__enter__.return_value.name = str(
            tmp_path / "response.xml"
        )
        with mock.patch("subprocess.run", side_effect=mock_run):
            with mock.patch("time.sleep"):
                with pytest.raises(DCMTKParseError, match="Failed to parse"):
                    find_studies(
                        host="localhost",
                        port=11112,
                        calling_aet="TEST_SCU",
                        called_aet="ORTHANC_TEST",
                        query_params={"AccessionNumber": "TEST"},
                        return_tags=["StudyInstanceUID"],
                    )


def test_find_studies_retries_on_failure(tmp_path):
    attempt_count = {"count": 0}

    def mock_run(*args, **kwargs):
        attempt_count["count"] += 1
        xml_path = None
        for i, arg in enumerate(args[0]):
            if arg == "-Xs":
                xml_path = args[0][i + 1]
                break
        assert xml_path is not None

        if attempt_count["count"] == 1:
            return mock.Mock(returncode=1, stdout="", stderr="Network timeout")

        with open(xml_path, "w") as f:
            f.write(FINDSCU_SINGLE_ACCESSION_XML)

        return mock.Mock(returncode=0, stdout="", stderr="")

    with mock.patch("tempfile.NamedTemporaryFile") as mock_temp:
        mock_temp.return_value.__enter__.return_value.name = str(
            tmp_path / "response.xml"
        )
        with mock.patch("subprocess.run", side_effect=mock_run):
            with mock.patch("time.sleep"):
                results = find_studies(
                    host="localhost",
                    port=11112,
                    calling_aet="TEST_SCU",
                    called_aet="ORTHANC_TEST",
                    query_params={"AccessionNumber": "ACC12345"},
                    return_tags=["StudyInstanceUID"],
                )

    assert len(results) == 1
    assert attempt_count["count"] == 2


def test_move_study_retries_on_failure(tmp_path):
    attempt_count = {"count": 0}

    def mock_run(*args, **kwargs):
        attempt_count["count"] += 1

        if attempt_count["count"] == 1:
            return mock.Mock(returncode=69, stdout="", stderr=MOVESCU_FAILURE_STDERR)

        return mock.Mock(returncode=0, stdout="", stderr=MOVESCU_SUCCESS_STDERR)

    with mock.patch("subprocess.run", side_effect=mock_run):
        with mock.patch("time.sleep"):
            result = move_study(
                host="localhost",
                port=11112,
                calling_aet="TEST_SCU",
                called_aet="ORTHANC_TEST",
                move_dest_aet="TEST_AET",
                study_uid="1.2.826.0.1.3680043.8.498.12345",
            )

    assert result["success"] is True
    assert attempt_count["count"] == 2


def test_echo_pacs_success():
    def mock_run(*args, **kwargs):
        return mock.Mock(returncode=0, stdout="", stderr="")

    with mock.patch("subprocess.run", side_effect=mock_run):
        result = echo_pacs(
            host="localhost",
            port=11112,
            calling_aet="TEST_SCU",
            called_aet="ORTHANC_TEST",
        )
    assert result["success"] is True


def test_echo_pacs_failure():
    def mock_run(*args, **kwargs):
        return mock.Mock(returncode=1, stdout="", stderr="Association Rejected")

    with mock.patch("subprocess.run", side_effect=mock_run):
        result = echo_pacs(
            host="localhost",
            port=11112,
            calling_aet="TEST_SCU",
            called_aet="ORTHANC_TEST",
        )
    assert result["success"] is False
    assert "Association Rejected" in result["message"]


def test_parse_move_output_success():
    """Test that _parse_move_output correctly parses successful move output."""
    result = _parse_move_output(MOVESCU_SUCCESS_STDERR, 0)
    assert result["success"] is True
    assert result["num_completed"] == 10
    assert result["num_failed"] == 0
    assert result["num_warning"] == 0


def test_parse_move_output_failure():
    """Test that _parse_move_output correctly parses failed move output."""
    result = _parse_move_output(MOVESCU_FAILURE_STDERR, 69)
    assert result["success"] is False
    assert "UnableToProcess" in result["message"]


def test_parse_move_output_zero_files(caplog):
    """Test that zero completed moves are logged as warnings."""
    MOVESCU_ZERO_FILES_STDERR = """I: Requesting Association
I: Association Accepted (Max Send PDV: 16372)
I: Sending Move Request (MsgID 1)
I: Request Identifiers:
I:
I: # Dicom-Data-Set
I: # Used TransferSyntax: Little Endian Explicit
I: (0008,0052) CS [STUDY]                                  #   6, 1 QueryRetrieveLevel
I: (0020,000d) UI [1.2.826.0.1.3680043.8.498.12345]       #  64, 1 StudyInstanceUID
I:
I: Received Final Move Response (Success)
I: Sub-Operations Complete: 0, Failed: 0, Warning: 0
I: Releasing Association"""

    result = _parse_move_output(MOVESCU_ZERO_FILES_STDERR, 0)

    # Should still report success (PACS responded successfully)
    assert result["success"] is True
    assert result["num_completed"] == 0
    assert result["num_failed"] == 0
    assert result["num_warning"] == 0
    assert "no sub-operations" in result["message"].lower()


def test_parse_move_output_zero_files_with_failed(caplog):
    """Test that zero completed with failures are logged properly."""
    MOVESCU_ZERO_SUCCESS_WITH_FAILURES_STDERR = """I: Requesting Association
I: Association Accepted (Max Send PDV: 16372)
I: Sending Move Request (MsgID 1)
I: Move Response 1 (Pending)
I: Sub-Operations Remaining: 5, Completed: 0, Failed: 0, Warning: 0
I: Move Response 2 (Pending)
I: Sub-Operations Remaining: 0, Completed: 0, Failed: 5, Warning: 0
I: Received Final Move Response (Success)
I: Sub-Operations Complete: 0, Failed: 5, Warning: 0
I: Releasing Association"""

    result = _parse_move_output(MOVESCU_ZERO_SUCCESS_WITH_FAILURES_STDERR, 0)

    assert result["success"] is True
    assert result["num_completed"] == 0
    assert result["num_failed"] == 5
    assert result["num_warning"] == 0


def test_parse_move_output_no_sub_operation_counts():
    """Test that success without sub-operation count lines is handled gracefully.

    Some PACS (e.g. Orthanc) return 'Received Final Move Response (Success)'
    without any Sub-Operations count lines.
    """
    stderr = """I: Requesting Association
I: Association Accepted (Max Send PDV: 16372)
I: Sending Move Request (MsgID 1)
I: Request Identifiers:
I:
I: Received Final Move Response (Success)
I: Releasing Association"""

    result = _parse_move_output(stderr, 0)
    assert result["success"] is True
    assert result["num_completed"] == -1  # unknown count
    assert "not reported" in result["message"]


def test_start_stop_storescp():
    """Test storescp lifecycle: start and stop via mocked subprocess.Popen."""
    mock_process = mock.Mock(pid=4321)
    mock_process.poll.return_value = None

    with (
        mock.patch("subprocess.Popen", return_value=mock_process) as mock_popen,
        mock.patch("socket.create_connection") as mock_connect,
    ):
        process = start_storescp(50001, "/tmp/output", calling_aet="TEST_AET")

        assert process is mock_process
        mock_connect.assert_called_once()
        cmd = mock_popen.call_args[0][0]
        assert "storescp" in cmd[0] or "storescp" in str(cmd)
        assert "50001" in [str(a) for a in cmd]
        assert "--fork" in cmd
        assert mock_popen.call_args.kwargs["start_new_session"] is True

    with mock.patch("os.killpg") as mock_killpg:
        stop_storescp(mock_process)
    assert [c.args for c in mock_killpg.call_args_list] == [
        (4321, signal.SIGTERM),
        (4321, signal.SIGKILL),
    ]


def test_stop_storescp_tolerates_zombie_process_group():
    """macOS raises PermissionError when only zombies remain in the group."""
    mock_process = mock.Mock(pid=4321)
    with mock.patch("os.killpg", side_effect=[None, PermissionError]) as mock_killpg:
        stop_storescp(mock_process)
    assert mock_killpg.call_count == 2


def test_stop_storescp_stops_forked_association_children(tmp_path):
    """A forked child serving an open association must not outlive stop_storescp."""
    import socket
    import subprocess
    import time

    from pynetdicom import AE

    verification_sop_class = "1.2.840.10008.1.1"

    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]

    process = start_storescp(port, str(tmp_path), calling_aet="TEST_AET")
    ae = AE(ae_title="TEST_SCU")
    ae.add_requested_context(verification_sop_class)
    assoc = None
    try:
        for _ in range(50):
            assoc = ae.associate("127.0.0.1", port, ae_title="TEST_AET")
            if assoc.is_established:
                break
            time.sleep(0.1)
        assert assoc.is_established

        def group_members():
            out = subprocess.run(
                ["pgrep", "-g", str(process.pid)], capture_output=True, text=True
            ).stdout
            return out.split()

        for _ in range(50):
            if len(group_members()) >= 2:
                break
            time.sleep(0.1)
        assert len(group_members()) >= 2, "expected listener plus a forked child"

        stop_storescp(process)

        for _ in range(50):
            if not group_members():
                break
            time.sleep(0.1)
        assert group_members() == []
    finally:
        if assoc is not None:
            assoc.abort()
        stop_storescp(process)


def _findscu_run_capturing(captured, xml_to_write):
    """Build a subprocess.run side-effect that records the issued command and
    writes the given C-FIND XML to the path requested via the -Xs flag."""

    def mock_run(*args, **kwargs):
        cmd = list(args[0])
        captured["cmd"] = cmd
        for i, arg in enumerate(cmd):
            if arg == "-Xs":
                with open(cmd[i + 1], "w") as f:
                    f.write(xml_to_write)
                break
        return mock.Mock(returncode=0, stdout="", stderr="")

    return mock_run


def _query_keys(cmd):
    """Return the list of values passed after each '-k' flag in a command."""
    return [cmd[i + 1] for i, arg in enumerate(cmd) if arg == "-k"]


def test_return_tag_cannot_wipe_query_constraint():
    """A return tag duplicating a query_params key must NOT emit a valueless
    '-k StudyInstanceUID', which DCMTK would let override the matching key
    (last key wins) and turn the C-FIND into a whole-archive query."""
    captured = {}
    study_uid = "1.2.826.0.1.3680043.8.498.19219017759098709637263425563099910928"

    with (
        mock.patch(
            "subprocess.run",
            side_effect=_findscu_run_capturing(captured, FINDSCU_SINGLE_ACCESSION_XML),
        ),
        mock.patch("time.sleep"),
    ):
        find_studies(
            host="localhost",
            port=11112,
            calling_aet="TEST_SCU",
            called_aet="ORTHANC_TEST",
            query_params={"StudyInstanceUID": study_uid},
            # StudyInstanceUID also requested as a return tag -> must not duplicate
            return_tags=["StudyInstanceUID", "NumberOfStudyRelatedInstances"],
        )

    keys = _query_keys(captured["cmd"])

    # The valued matching key must be present...
    assert f"StudyInstanceUID={study_uid}" in keys
    # ...and there must be NO valueless StudyInstanceUID key that would wipe it.
    assert "StudyInstanceUID" not in keys
    # Exactly one StudyInstanceUID key total (the valued one).
    assert sum(k.startswith("StudyInstanceUID") for k in keys) == 1
    # The other (non-conflicting) return tag is still requested.
    assert "NumberOfStudyRelatedInstances" in keys


def test_return_tag_present_when_not_a_query_constraint():
    """A return tag that is NOT also a query key is still emitted as a
    valueless key so the field comes back in the response."""
    captured = {}

    with (
        mock.patch(
            "subprocess.run",
            side_effect=_findscu_run_capturing(captured, FINDSCU_SINGLE_ACCESSION_XML),
        ),
        mock.patch("time.sleep"),
    ):
        find_studies(
            host="localhost",
            port=11112,
            calling_aet="TEST_SCU",
            called_aet="ORTHANC_TEST",
            query_params={"AccessionNumber": "ACC12345"},
            return_tags=["StudyInstanceUID"],
        )

    keys = _query_keys(captured["cmd"])
    assert "AccessionNumber=ACC12345" in keys
    # Not a query constraint here, so the valueless return key is expected.
    assert "StudyInstanceUID" in keys
