import logging
import contextlib
import json
import os
import socket
import subprocess
import tempfile
import time
import uuid
from collections.abc import Generator
from datetime import UTC

import numpy as np
import pandas as pd
import requests
from pydicom.dataset import Dataset, FileDataset, FileMetaDataset
from pydicom.uid import (
    PYDICOM_IMPLEMENTATION_UID,
    UID,
    EncapsulatedPDFStorage,
    ExplicitVRLittleEndian,
    SecondaryCaptureImageStorage,
    generate_uid,
)

from utils import (
    PacsConfiguration,
    Spreadsheet,
    appdata_dir_path,
    csv_string_to_xlsx,
    find_studies_from_pacs_list,
    generate_queries_and_filter,
    move_studies_from_study_pacs_map,
    save_failed_queries_csv,
    setup_run_directories,
)

CMOVE_BATCH_SIZE = 50


def test_appdata_dir_path_includes_name_when_given():
    # The project name is sanitized for filesystem use (e.g. spaces -> "_").
    path = appdata_dir_path("Study A", "20260101120000")
    assert os.path.basename(path) == "PHI_Study_A_20260101120000"
    assert path.endswith(os.path.join("appdata", "PHI_Study_A_20260101120000"))


def test_appdata_dir_path_omits_name_when_absent():
    path = appdata_dir_path(None, "20260101120000")
    assert os.path.basename(path) == "PHI_20260101120000"


def test_setup_run_directories_names_appdata_from_project(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    run_dirs = setup_run_directories("Study A", "20260101120000")
    assert run_dirs["appdata_dir"].endswith("PHI_Study_A_20260101120000")
    # log_dir is created and keyed to the run's own timestamp, not the project's
    assert os.path.isdir(run_dirs["log_dir"])
    assert run_dirs["run_log_path"] == os.path.join(run_dirs["log_dir"], "run.txt")


def test_setup_run_directories_omits_name_without_project(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    run_dirs = setup_run_directories()
    assert os.path.basename(run_dirs["appdata_dir"]).startswith("PHI_")
    assert "None" not in run_dirs["appdata_dir"]


@contextlib.contextmanager
def get_free_port() -> Generator[int, None, None]:
    """Allocate an ephemeral port from the OS, suitable for tests."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        yield s.getsockname()[1]


# A free host port can be claimed by another parallel worker between selection
# and the moment `docker run` actually binds it. Retry on that bind conflict
# with a freshly allocated port rather than failing the test.
PORT_BIND_ATTEMPTS = 5


def _is_port_conflict(stderr: str) -> bool:
    s = (stderr or "").lower()
    return (
        "address already in use" in s
        or "port is already allocated" in s
        or "failed to bind" in s
    )


def _create_test_dicom(accession, patient_id, patient_name, modality, slice_thickness):
    ds = Fixtures.create_minimal_dicom(
        patient_id=patient_id,
        patient_name=patient_name,
        accession=accession,
        study_date="20250101",
        modality=modality,
        SliceThickness=slice_thickness,
    )
    ds.InstitutionName = "Test Hospital"
    ds.ReferringPhysicianName = "Dr. Referring"
    ds.Manufacturer = "TestManufacturer"
    ds.ManufacturerModelName = "TestModel"
    ds.SeriesNumber = 1
    ds.SamplesPerPixel = 1
    ds.PhotometricInterpretation = "MONOCHROME2"
    ds.Rows = 64
    ds.Columns = 64
    ds.BitsAllocated = 16
    ds.BitsStored = 16
    ds.HighBit = 15
    ds.PixelRepresentation = 0
    ds.PixelData = np.random.randint(0, 1000, (64, 64), dtype=np.uint16).tobytes()
    return ds


def _upload_dicom_to_orthanc(ds, orthanc):
    with tempfile.NamedTemporaryFile(suffix=".dcm") as tmp:
        ds.save_as(tmp.name)
        # Orthanc's POST /instances stores and indexes synchronously, so the
        # instance is queryable as soon as it returns — no sleep needed.
        orthanc.upload_dicom(tmp.name)


def _create_secondary_capture_dicom(
    patient_id="SC001", patient_name="Test^SC", accession="ACCSC001"
):
    """Create a Secondary Capture DICOM file."""

    file_meta = FileMetaDataset()
    file_meta.FileMetaInformationGroupLength = 0
    file_meta.FileMetaInformationVersion = b"\x00\x01"
    file_meta.MediaStorageSOPClassUID = SecondaryCaptureImageStorage
    file_meta.MediaStorageSOPInstanceUID = generate_uid()
    file_meta.TransferSyntaxUID = ExplicitVRLittleEndian
    file_meta.ImplementationClassUID = PYDICOM_IMPLEMENTATION_UID

    ds = Dataset()
    ds.file_meta = file_meta
    ds.preamble = b"\x00" * 128
    ds.is_little_endian = True
    ds.is_implicit_VR = False

    ds.SOPClassUID = SecondaryCaptureImageStorage
    ds.SOPInstanceUID = file_meta.MediaStorageSOPInstanceUID
    ds.PatientName = patient_name
    ds.PatientID = patient_id
    ds.AccessionNumber = accession
    ds.StudyInstanceUID = generate_uid()
    ds.SeriesInstanceUID = generate_uid()
    ds.StudyDate = "20240101"
    ds.SeriesNumber = "1"
    ds.InstanceNumber = "1"
    ds.Modality = "OT"

    ds.Rows = 64
    ds.Columns = 64
    ds.BitsAllocated = 8
    ds.BitsStored = 8
    ds.HighBit = 7
    ds.SamplesPerPixel = 1
    ds.PhotometricInterpretation = "MONOCHROME2"
    ds.PixelRepresentation = 0
    ds.PixelData = np.zeros((64, 64), dtype=np.uint8).tobytes()

    return ds


def _create_encapsulated_pdf_dicom(
    patient_id="PDF001", patient_name="Test^PDF", accession="ACCPDF001"
):
    """Create an Encapsulated PDF DICOM file."""

    file_meta = FileMetaDataset()
    file_meta.FileMetaInformationGroupLength = 0
    file_meta.FileMetaInformationVersion = b"\x00\x01"
    file_meta.MediaStorageSOPClassUID = EncapsulatedPDFStorage
    file_meta.MediaStorageSOPInstanceUID = generate_uid()
    file_meta.TransferSyntaxUID = ExplicitVRLittleEndian
    file_meta.ImplementationClassUID = PYDICOM_IMPLEMENTATION_UID

    ds = Dataset()
    ds.file_meta = file_meta
    ds.preamble = b"\x00" * 128
    ds.is_little_endian = True
    ds.is_implicit_VR = False

    ds.SOPClassUID = EncapsulatedPDFStorage
    ds.SOPInstanceUID = file_meta.MediaStorageSOPInstanceUID
    ds.PatientName = patient_name
    ds.PatientID = patient_id
    ds.AccessionNumber = accession
    ds.StudyInstanceUID = generate_uid()
    ds.SeriesInstanceUID = generate_uid()
    ds.StudyDate = "20240101"
    ds.SeriesNumber = "1"
    ds.InstanceNumber = "1"
    ds.Modality = "DOC"
    ds.BurnedInAnnotation = "YES"

    pdf_content = b"""%PDF-1.4
1 0 obj << /Type /Catalog /Pages 2 0 R >> endobj
2 0 obj << /Type /Pages /Kids [3 0 R] /Count 1 >> endobj
3 0 obj << /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] >> endobj
trailer << /Size 4 /Root 1 0 R >>
%%EOF"""

    ds.EncapsulatedDocument = pdf_content
    ds.MIMETypeOfEncapsulatedDocument = "application/pdf"

    return ds


def test_csv_string_to_xlsx_basic(tmp_path):
    csv_string = """Name,Age,City
John,30,NYC
Jane,25,LA
Bob,35,Chicago"""

    output_file = tmp_path / "output.xlsx"
    csv_string_to_xlsx(csv_string, str(output_file))

    assert output_file.exists()

    df = pd.read_excel(output_file)
    assert len(df) == 3
    assert list(df.columns) == ["Name", "Age", "City"]
    assert df.loc[0, "Name"] == "John"
    assert df.loc[1, "Name"] == "Jane"
    assert df.loc[2, "Name"] == "Bob"
    assert str(df.loc[0, "Age"]) == "30"
    assert str(df.loc[1, "Age"]) == "25"


def test_csv_string_to_xlsx_ctp_format_with_parens(tmp_path):
    csv_string = """AccessionNumber,PatientID,Status
=("ACC123"),=("MRN456"),=("Complete")
=("ACC124"),=("MRN457"),=("Pending")"""

    output_file = tmp_path / "output.xlsx"
    csv_string_to_xlsx(csv_string, str(output_file))

    df = pd.read_excel(output_file)
    assert len(df) == 2
    assert df.loc[0, "AccessionNumber"] == "ACC123"
    assert df.loc[0, "PatientID"] == "MRN456"
    assert df.loc[0, "Status"] == "Complete"
    assert df.loc[1, "AccessionNumber"] == "ACC124"


def test_csv_string_to_xlsx_ctp_format_with_quotes(tmp_path):
    csv_string = """AccessionNumber,PatientID
="ACC123",="MRN456"
="ACC124",="MRN457" """

    output_file = tmp_path / "output.xlsx"
    csv_string_to_xlsx(csv_string, str(output_file))

    df = pd.read_excel(output_file)
    assert len(df) == 2
    assert df.loc[0, "AccessionNumber"] == "ACC123"
    assert df.loc[0, "PatientID"] == "MRN456"
    assert df.loc[1, "AccessionNumber"] == "ACC124"
    assert df.loc[1, "PatientID"] == "MRN457"


def test_csv_string_to_xlsx_date_yyyymmdd(tmp_path):
    csv_string = """Name,StudyDate,Value
John,20250101,100
Jane,20250102,200"""

    output_file = tmp_path / "output.xlsx"
    csv_string_to_xlsx(csv_string, str(output_file))

    df = pd.read_excel(output_file)
    assert len(df) == 2
    assert isinstance(df.loc[0, "StudyDate"], pd.Timestamp)
    assert df.loc[0, "StudyDate"].year == 2025
    assert df.loc[0, "StudyDate"].month == 1
    assert df.loc[0, "StudyDate"].day == 1


def test_csv_string_to_xlsx_date_yyyy_mm_dd(tmp_path):
    csv_string = """Name,StudyDate,Value
John,2025-01-01,100
Jane,2025-01-02,200"""

    output_file = tmp_path / "output.xlsx"
    csv_string_to_xlsx(csv_string, str(output_file))

    df = pd.read_excel(output_file)
    assert isinstance(df.loc[0, "StudyDate"], pd.Timestamp)
    assert df.loc[0, "StudyDate"].year == 2025


def test_csv_string_to_xlsx_date_mm_dd_yyyy(tmp_path):
    csv_string = """Name,BirthDate,Value
John,01/15/2025,100
Jane,02/20/2025,200"""

    output_file = tmp_path / "output.xlsx"
    csv_string_to_xlsx(csv_string, str(output_file))

    df = pd.read_excel(output_file)
    assert isinstance(df.loc[0, "BirthDate"], pd.Timestamp)
    assert df.loc[0, "BirthDate"].year == 2025
    assert df.loc[0, "BirthDate"].month == 1
    assert df.loc[0, "BirthDate"].day == 15


def test_csv_string_to_xlsx_date_case_insensitive(tmp_path):
    csv_string = """Name,STUDYDATE,SeriesDate,Value
John,20250101,20250102,100"""

    output_file = tmp_path / "output.xlsx"
    csv_string_to_xlsx(csv_string, str(output_file))

    df = pd.read_excel(output_file)
    assert isinstance(df.loc[0, "STUDYDATE"], pd.Timestamp)
    assert isinstance(df.loc[0, "SeriesDate"], pd.Timestamp)


def test_csv_string_to_xlsx_mixed_formats(tmp_path):
    from openpyxl import load_workbook

    csv_string = """AccessionNumber,PatientID,StudyDate,Value
=("ACC123"),="MRN456",20250101,="100"
=("ACC124"),="MRN457",20250102,="200" """

    output_file = tmp_path / "output.xlsx"
    csv_string_to_xlsx(csv_string, str(output_file))

    df = pd.read_excel(output_file)
    assert df.loc[0, "AccessionNumber"] == "ACC123"
    assert df.loc[0, "PatientID"] == "MRN456"
    assert isinstance(df.loc[0, "StudyDate"], pd.Timestamp)

    wb = load_workbook(output_file)
    ws = wb.active
    assert ws.cell(row=2, column=1).number_format == "@", (
        "AccessionNumber should be text format"
    )
    assert ws.cell(row=2, column=2).number_format == "@", (
        "PatientID should be text format"
    )
    assert ws.cell(row=2, column=4).number_format == "@", "Value should be text format"
    assert ws.cell(row=2, column=1).value == "ACC123"
    assert ws.cell(row=2, column=4).value == "100"


def test_csv_string_to_xlsx_empty_string(tmp_path):
    csv_string = ""

    output_file = tmp_path / "output.xlsx"
    csv_string_to_xlsx(csv_string, str(output_file))

    assert output_file.exists()
    df = pd.read_excel(output_file)
    assert len(df) == 0


def test_csv_string_to_xlsx_only_header(tmp_path):
    csv_string = "Name,Age,City"

    output_file = tmp_path / "output.xlsx"
    csv_string_to_xlsx(csv_string, str(output_file))

    assert output_file.exists()
    df = pd.read_excel(output_file)
    assert len(df) == 0
    assert list(df.columns) == ["Name", "Age", "City"]


def test_csv_string_to_xlsx_all_cells_as_strings(tmp_path):
    from openpyxl import load_workbook

    csv_string = """Name,Age,Value
John,30,123
Jane,25,456"""

    output_file = tmp_path / "output.xlsx"
    csv_string_to_xlsx(csv_string, str(output_file))

    wb = load_workbook(output_file)
    ws = wb.active
    assert ws.cell(row=2, column=1).number_format == "@", "Name should be text format"
    assert ws.cell(row=2, column=2).number_format == "@", "Age should be text format"
    assert ws.cell(row=2, column=3).number_format == "@", "Value should be text format"


def test_csv_string_to_xlsx_invalid_date_stays_string(tmp_path):
    from datetime import datetime

    csv_string = """Name,StudyDate,Value
John,NotADate,100
Jane,20250102,200"""

    output_file = tmp_path / "output.xlsx"
    csv_string_to_xlsx(csv_string, str(output_file))

    df = pd.read_excel(output_file)
    assert isinstance(df.loc[0, "StudyDate"], str)
    assert df.loc[0, "StudyDate"] == "NotADate"
    assert isinstance(df.loc[1, "StudyDate"], (pd.Timestamp, datetime))


class Fixtures:
    @staticmethod
    def create_minimal_dicom(
        patient_id="TEST001",
        patient_name="DOE^JOHN",
        accession="ACC001",
        study_date="20240101",
        modality="CT",
        **extra_tags,
    ):
        file_meta = FileMetaDataset()
        file_meta.MediaStorageSOPClassUID = UID("1.2.840.10008.5.1.4.1.1.2")
        file_meta.MediaStorageSOPInstanceUID = generate_uid()
        file_meta.TransferSyntaxUID = UID("1.2.840.10008.1.2.1")
        file_meta.ImplementationClassUID = generate_uid()

        ds = FileDataset("", {}, file_meta=file_meta, preamble=b"\0" * 128)

        ds.PatientName = patient_name
        ds.PatientID = patient_id
        ds.AccessionNumber = accession
        ds.StudyDate = study_date
        ds.StudyTime = "120000"
        ds.Modality = modality
        ds.StudyInstanceUID = generate_uid()
        ds.SeriesInstanceUID = generate_uid()
        ds.SOPInstanceUID = file_meta.MediaStorageSOPInstanceUID
        ds.SOPClassUID = file_meta.MediaStorageSOPClassUID
        ds.SeriesNumber = 1
        ds.InstanceNumber = 1

        for key, value in extra_tags.items():
            setattr(ds, key, value)

        ds.is_little_endian = True
        ds.is_implicit_VR = False

        return ds


class OrthancServer:
    def __init__(self, aet="ORTHANC_TEST", storescp_port=None):
        self.aet = aet
        self._held_sockets: list[socket.socket] = []
        self.http_port = self._allocate_port()
        self.dicom_port = self._allocate_port()
        self.container = None
        self.network = None
        self.base_url = f"http://localhost:{self.http_port}"
        self.modalities = {}
        self.storage_dir = None
        self.config_dir = None
        self.storescp_port: int = storescp_port or self._allocate_port()
        self.add_modality(
            "TEST_AET", "TEST_AET", "host.docker.internal", self.storescp_port
        )

    def _allocate_port(self) -> int:
        """Allocate a port and hold the socket open to prevent reuse."""
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
        self._held_sockets.append(s)
        return port

    def _release_sockets(self):
        for s in self._held_sockets:
            s.close()

    def add_modality(self, name, aet, ip, port):
        self.modalities[name] = [aet, ip, port]

    _shared_network = "orthanc_test_shared_net"

    @classmethod
    def _ensure_shared_network(cls):
        # Check if network already exists (fast path, no error on missing)
        result = subprocess.run(
            ["docker", "network", "inspect", cls._shared_network],
            capture_output=True,
        )
        if result.returncode == 0:
            return
        # Create the network; another xdist worker may race us, so ignore "already exists"
        result = subprocess.run(
            ["docker", "network", "create", cls._shared_network],
            capture_output=True,
            text=True,
        )
        if result.returncode != 0 and "already exists" not in result.stderr:
            raise RuntimeError(
                f"Failed to create Docker network '{cls._shared_network}': {result.stderr.strip()}"
            )

    def start(self):
        # Reuse a single Docker network across all test OrthancServer instances
        self._ensure_shared_network()
        self.network = None  # not owned by this instance

        self.config_dir = tempfile.mkdtemp()
        self.storage_dir = tempfile.mkdtemp()
        config_path = os.path.join(self.config_dir, "orthanc.json")

        config = {
            "Name": "OrthancTest",
            "DicomAet": self.aet,
            "DicomPort": 4242,  # Internal port in container
            "HttpPort": 8042,  # Internal port in container
            "RemoteAccessEnabled": True,
            "AuthenticationEnabled": False,
            "DicomAlwaysAllowFind": True,
            "DicomAlwaysAllowGet": True,
            "DicomAlwaysAllowMove": True,
            "DicomCheckCalledAet": False,
            "DicomCheckModalityHost": False,
            "DicomModalities": self.modalities,
        }

        with open(config_path, "w") as f:
            json.dump(config, f, indent=2)

        # Run Orthanc on custom network with port mapping, retrying on a host-port
        # bind conflict (another worker grabbed the port first) with fresh ports.
        last_error = None
        for attempt in range(PORT_BIND_ATTEMPTS):
            container_name = f"orthanc_test_{uuid.uuid4().hex[:8]}"
            # Release reserved sockets right before Docker binds them.
            self._release_sockets()
            result = subprocess.run(
                [
                    "docker",
                    "run",
                    "-d",
                    "--name",
                    container_name,
                    "--network",
                    self._shared_network,
                    # This is necessary to support the use of host.docker.internal DNS resolution in non-macOS systems
                    "--add-host=host.docker.internal:host-gateway",
                    "-p",
                    f"{self.http_port}:8042",
                    "-p",
                    f"{self.dicom_port}:4242",
                    "-v",
                    f"{self.config_dir}:/etc/orthanc:ro",
                    "orthancteam/orthanc:latest",
                ],
                capture_output=True,
                text=True,
            )
            if result.returncode == 0:
                self.container = container_name
                break
            subprocess.run(["docker", "rm", "-f", container_name], capture_output=True)
            last_error = result.stderr
            if not _is_port_conflict(result.stderr):
                raise RuntimeError(f"Orthanc docker run failed: {result.stderr}")
            self.http_port = self._allocate_port()
            self.dicom_port = self._allocate_port()
            self.base_url = f"http://localhost:{self.http_port}"
        else:
            raise RuntimeError(
                f"Orthanc failed to bind host ports after {PORT_BIND_ATTEMPTS} "
                f"attempts: {last_error}"
            )

        # Wait for Orthanc to be ready
        for i in range(30):
            try:
                response = requests.get(f"{self.base_url}/system", timeout=1)
                if response.status_code == 200:
                    break
            except Exception:
                pass
            time.sleep(1)
        else:
            # Get container logs for debugging
            logs_result = subprocess.run(
                ["docker", "logs", container_name], capture_output=True, text=True
            )
            raise RuntimeError(
                f"Orthanc failed to start after 30 seconds. "
                f"Container logs:\n{logs_result.stdout}\n{logs_result.stderr}"
            )

    def upload_dicom(self, file_path):
        with open(file_path, "rb") as f:
            response = requests.post(f"{self.base_url}/instances", files={"file": f})
        return response.status_code == 200

    def upload_study(self, patient_id, accession, study_date="20240101", series=None):
        if series is None:
            series = [{"modality": "CT", "series_description": "SERIES1"}]

        study_uid = generate_uid()

        for series_num, series_info in enumerate(series):
            series_uid = generate_uid()
            modality = series_info.get("modality", "CT")
            series_desc = series_info.get(
                "series_description", f"SERIES{series_num + 1}"
            )
            series_date = series_info.get("series_date")

            for instance_num in range(3):
                ds = Fixtures.create_minimal_dicom(
                    patient_id=patient_id,
                    accession=accession,
                    study_date=study_date,
                    modality=modality,
                )
                ds.StudyInstanceUID = study_uid
                ds.SeriesInstanceUID = series_uid
                ds.SeriesNumber = series_num + 1
                ds.InstanceNumber = instance_num + 1
                ds.SeriesDescription = series_desc
                if series_date:
                    ds.SeriesDate = series_date

                with tempfile.NamedTemporaryFile(suffix=".dcm") as tmp:
                    ds.save_as(tmp.name)
                    self.upload_dicom(tmp.name)

    def get_study_count(self):
        response = requests.get(f"{self.base_url}/studies")
        return len(response.json())

    def clear_data(self):
        """Delete all patients (and their studies/series/instances) from Orthanc."""
        response = requests.get(f"{self.base_url}/patients")
        for patient_id in response.json():
            requests.delete(f"{self.base_url}/patients/{patient_id}")

    def get_pacs_config(self):
        """Get a PacsConfiguration object for this Orthanc instance."""
        from utils import PacsConfiguration

        return PacsConfiguration(host="localhost", port=self.dicom_port, aet=self.aet)

    def stop(self):
        if self.container:
            subprocess.run(
                ["docker", "stop", self.container], capture_output=True, timeout=10
            )
            subprocess.run(
                ["docker", "rm", self.container], capture_output=True, timeout=10
            )
            time.sleep(0.5)  # Brief wait to ensure cleanup completes


class AzuriteServer:
    """
    Manages an Azurite Docker container for testing Azure Blob Storage functionality.
    Azurite is the official Azure Storage emulator.
    """

    def __init__(self, blob_port=None):
        self.blob_port = blob_port or self._get_free_port()
        self.container = None
        self.account_name = "devstoreaccount1"
        self.account_key = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="
        self.connection_string = (
            f"DefaultEndpointsProtocol=http;"
            f"AccountName={self.account_name};"
            f"AccountKey={self.account_key};"
            f"BlobEndpoint=http://127.0.0.1:{self.blob_port}/{self.account_name};"
        )

    def _get_free_port(self):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.bind(("127.0.0.1", 0))
            s.listen(1)
            port = s.getsockname()[1]
        return port

    def start(self):
        """Start the Azurite Docker container"""
        # Retry on a host-port bind conflict (another worker grabbed the port
        # between selection and Docker binding it) with a freshly chosen port.
        last_error = None
        for attempt in range(PORT_BIND_ATTEMPTS):
            container_name = f"azurite_test_{uuid.uuid4().hex[:8]}"
            result = subprocess.run(
                [
                    "docker",
                    "run",
                    "-d",
                    "--name",
                    container_name,
                    "-p",
                    f"{self.blob_port}:10000",
                    "mcr.microsoft.com/azure-storage/azurite:latest",
                    "azurite-blob",
                    "--blobHost",
                    "0.0.0.0",
                    "--skipApiVersionCheck",
                ],
                capture_output=True,
                text=True,
            )
            if result.returncode == 0:
                self.container = container_name
                break
            subprocess.run(["docker", "rm", "-f", container_name], capture_output=True)
            last_error = result.stderr
            if not _is_port_conflict(result.stderr):
                raise RuntimeError(f"Azurite docker run failed: {result.stderr}")
            self.blob_port = self._get_free_port()
            self.connection_string = (
                f"DefaultEndpointsProtocol=http;"
                f"AccountName={self.account_name};"
                f"AccountKey={self.account_key};"
                f"BlobEndpoint=http://127.0.0.1:{self.blob_port}/{self.account_name};"
            )
        else:
            raise RuntimeError(
                f"Azurite failed to bind host port after {PORT_BIND_ATTEMPTS} "
                f"attempts: {last_error}"
            )

        # Verify connection (the readiness poll below also covers startup time)
        from azure.storage.blob import BlobServiceClient

        for attempt in range(30):
            try:
                client = BlobServiceClient.from_connection_string(
                    self.connection_string
                )
                client.get_account_information()
                break
            except Exception:
                if attempt == 29:
                    raise
                time.sleep(1)

    def get_sas_url(self, container_name):
        """Generate a SAS URL for a container"""
        from datetime import datetime, timedelta

        from azure.storage.blob import (
            BlobServiceClient,
            ContainerSasPermissions,
            generate_container_sas,
        )

        # Create container if it doesn't exist
        client = BlobServiceClient.from_connection_string(self.connection_string)
        try:
            client.create_container(container_name)
        except Exception:
            pass  # Container might already exist

        # Generate SAS token with proper permissions
        sas_token = generate_container_sas(
            account_name=self.account_name,
            container_name=container_name,
            account_key=self.account_key,
            permission=ContainerSasPermissions(
                read=True, write=True, delete=True, list=True
            ),
            expiry=datetime.now(UTC) + timedelta(hours=1),
        )

        # Return the container URL (not including container name in path, it's implicit)
        return f"http://127.0.0.1:{self.blob_port}/{self.account_name}/{container_name}?{sas_token}"

    def list_blobs(self, container_name):
        """List all blobs in a container"""
        from azure.storage.blob import BlobServiceClient

        client = BlobServiceClient.from_connection_string(self.connection_string)
        container_client = client.get_container_client(container_name)

        blobs = []
        for blob in container_client.list_blobs():
            blobs.append(blob.name)
        return blobs

    def get_blob_content(self, container_name, blob_name):
        """Get the content of a blob"""
        from azure.storage.blob import BlobServiceClient

        client = BlobServiceClient.from_connection_string(self.connection_string)
        blob_client = client.get_blob_client(container=container_name, blob=blob_name)

        return blob_client.download_blob().readall()

    def clear_data(self):
        """Delete all containers in the Azurite storage account."""
        from azure.storage.blob import BlobServiceClient

        client = BlobServiceClient.from_connection_string(self.connection_string)
        for container in client.list_containers():
            client.delete_container(container["name"])

    def stop(self):
        """Stop and remove the Azurite Docker container"""
        if self.container:
            subprocess.run(["docker", "stop", self.container], capture_output=True)
            subprocess.run(["docker", "rm", self.container], capture_output=True)


def test_from_file_parses_dicom_dates_from_csv(tmp_path):
    # Without explicit parsing, pandas reads YYYYMMDD as an int64 column.
    query_file = tmp_path / "query.csv"
    query_file.write_text("PatientID,StudyDate\nMRN001,20250115\n")

    spreadsheet = Spreadsheet.from_file(
        str(query_file), mrn_col="PatientID", date_col="StudyDate"
    )

    assert spreadsheet.dataframe.loc[0, "StudyDate"] == pd.Timestamp("2025-01-15")


def test_from_file_parses_dicom_dates_from_xlsx(tmp_path):
    query_file = tmp_path / "query.xlsx"
    query_df = pd.DataFrame({"PatientID": ["MRN001"], "StudyDate": ["20250115"]})
    query_df.to_excel(query_file, index=False)

    spreadsheet = Spreadsheet.from_file(
        str(query_file), mrn_col="PatientID", date_col="StudyDate"
    )

    assert spreadsheet.dataframe.loc[0, "StudyDate"] == pd.Timestamp("2025-01-15")


def test_from_file_preserves_real_excel_dates(tmp_path):
    # Excel date cells already arrive as datetimes; parsing must not disturb them.
    query_file = tmp_path / "query.xlsx"
    query_df = pd.DataFrame(
        {"PatientID": ["MRN001"], "StudyDate": [pd.Timestamp("2025-01-15")]}
    )
    query_df.to_excel(query_file, index=False)

    spreadsheet = Spreadsheet.from_file(
        str(query_file), mrn_col="PatientID", date_col="StudyDate"
    )

    assert spreadsheet.dataframe.loc[0, "StudyDate"] == pd.Timestamp("2025-01-15")


def test_from_file_without_date_col_skips_date_parsing(tmp_path):
    query_file = tmp_path / "query.csv"
    query_file.write_text("AccessionNumber\nACC001\n")

    spreadsheet = Spreadsheet.from_file(str(query_file), acc_col="AccessionNumber")

    assert list(spreadsheet.dataframe.columns) == ["AccessionNumber"]


def test_generate_queries_accepts_dicom_dates(tmp_path):
    query_file = tmp_path / "query.csv"
    query_file.write_text("PatientID,StudyDate\nMRN001,20250115\n")

    spreadsheet = Spreadsheet.from_file(
        str(query_file), mrn_col="PatientID", date_col="StudyDate"
    )
    query_params_list, _, _ = generate_queries_and_filter(spreadsheet)

    assert query_params_list == [
        {"PatientID": "MRN001", "StudyDate": "20250115-20250115"}
    ]


def test_generate_queries_trims_accession_numbers(tmp_path):
    query_file = tmp_path / "query.xlsx"
    query_df = pd.DataFrame({"AccessionNumber": ["  ABC001  ", "ABC002", "  ABC003"]})
    query_df.to_excel(query_file, index=False)

    spreadsheet = Spreadsheet.from_file(str(query_file), acc_col="AccessionNumber")
    query_params_list, expected_values_list, generated_filter = (
        generate_queries_and_filter(spreadsheet)
    )

    assert len(query_params_list) == 3
    assert query_params_list[0]["AccessionNumber"] == "*ABC001*"
    assert query_params_list[1]["AccessionNumber"] == "*ABC002*"
    assert query_params_list[2]["AccessionNumber"] == "*ABC003*"

    assert len(expected_values_list) == 3
    assert expected_values_list[0] == ("ABC001", 0)
    assert expected_values_list[1] == ("ABC002", 1)
    assert expected_values_list[2] == ("ABC003", 2)


def test_generate_queries_filter_format(tmp_path):
    query_file = tmp_path / "query.xlsx"
    query_df = pd.DataFrame({"AccessionNumber": ["ACC001", "ACC002"]})
    query_df.to_excel(query_file, index=False)

    spreadsheet = Spreadsheet.from_file(str(query_file), acc_col="AccessionNumber")
    query_params_list, expected_values_list, generated_filter = (
        generate_queries_and_filter(spreadsheet)
    )

    expected_filter = (
        'AccessionNumber.contains("ACC001") + AccessionNumber.contains("ACC002")'
    )
    assert generated_filter == expected_filter


def test_generate_queries_mrn_date_no_expected_values(tmp_path):
    query_file = tmp_path / "query.xlsx"
    query_df = pd.DataFrame(
        {
            "AccessionNumber": [None, None],
            "PatientID": ["MRN001", "MRN002"],
            "StudyDate": [pd.Timestamp("2025-01-01"), pd.Timestamp("2025-01-02")],
        }
    )
    query_df.to_excel(query_file, index=False)

    spreadsheet = Spreadsheet.from_file(
        str(query_file),
        acc_col="AccessionNumber",
        mrn_col="PatientID",
        date_col="StudyDate",
    )
    query_params_list, expected_values_list, generated_filter = (
        generate_queries_and_filter(spreadsheet)
    )

    assert len(expected_values_list) == 0


def test_save_failed_queries_csv_with_accession_numbers(tmp_path):
    query_file = tmp_path / "query.xlsx"
    query_df = pd.DataFrame({"AccessionNumber": ["ACC001", "ACC002", "ACC003"]})
    query_df.to_excel(query_file, index=False)

    spreadsheet = Spreadsheet.from_file(str(query_file), acc_col="AccessionNumber")
    appdata_dir = str(tmp_path / "appdata")
    os.makedirs(appdata_dir, exist_ok=True)

    failed_query_indices = [0, 2]
    failure_reasons = {
        0: "Failed to find images",
        2: "Failed to move images after successful query",
    }

    save_failed_queries_csv(
        failed_query_indices, spreadsheet, appdata_dir, failure_reasons
    )

    csv_path = os.path.join(appdata_dir, "failed_queries.csv")
    assert os.path.exists(csv_path)

    df = pd.read_csv(csv_path)
    assert len(df) == 2
    assert list(df.columns) == ["Accession Number", "Failure Reason"]
    assert df.loc[0, "Accession Number"] == "ACC001"
    assert df.loc[0, "Failure Reason"] == "Failed to find images"
    assert df.loc[1, "Accession Number"] == "ACC003"
    assert df.loc[1, "Failure Reason"] == "Failed to move images after successful query"


def test_save_failed_queries_csv_with_accession_and_mrn(tmp_path):
    query_file = tmp_path / "query.xlsx"
    query_df = pd.DataFrame(
        {
            "AccessionNumber": ["ACC001", "ACC002", "ACC003"],
            "PatientID": ["MRN001", "MRN002", "MRN003"],
        }
    )
    query_df.to_excel(query_file, index=False)

    spreadsheet = Spreadsheet.from_file(
        str(query_file), acc_col="AccessionNumber", mrn_col="PatientID"
    )
    appdata_dir = str(tmp_path / "appdata")
    os.makedirs(appdata_dir, exist_ok=True)

    failed_query_indices = [1]
    failure_reasons = {1: "Failed to find images"}

    save_failed_queries_csv(
        failed_query_indices, spreadsheet, appdata_dir, failure_reasons
    )

    csv_path = os.path.join(appdata_dir, "failed_queries.csv")
    df = pd.read_csv(csv_path)
    assert len(df) == 1
    assert list(df.columns) == ["Accession Number", "MRN", "Failure Reason"]
    assert df.loc[0, "Accession Number"] == "ACC002"
    assert df.loc[0, "MRN"] == "MRN002"
    assert df.loc[0, "Failure Reason"] == "Failed to find images"


def test_save_failed_queries_csv_with_mrn_dates(tmp_path):
    query_file = tmp_path / "query.xlsx"
    query_df = pd.DataFrame(
        {
            "PatientID": ["MRN001", "MRN002", "MRN003"],
            "StudyDate": [
                pd.Timestamp("2025-01-15"),
                pd.Timestamp("2025-02-20"),
                pd.Timestamp("2025-03-10"),
            ],
        }
    )
    query_df.to_excel(query_file, index=False)

    spreadsheet = Spreadsheet.from_file(
        str(query_file), mrn_col="PatientID", date_col="StudyDate"
    )
    appdata_dir = str(tmp_path / "appdata")
    os.makedirs(appdata_dir, exist_ok=True)

    failed_query_indices = [0, 2]
    failure_reasons = {
        0: "Failed to find images",
        2: "Failed to move images after successful query",
    }

    save_failed_queries_csv(
        failed_query_indices, spreadsheet, appdata_dir, failure_reasons
    )

    csv_path = os.path.join(appdata_dir, "failed_queries.csv")
    df = pd.read_csv(csv_path)
    assert len(df) == 2
    assert list(df.columns) == ["MRN", "Date", "Failure Reason"]
    assert df.loc[0, "MRN"] == "MRN001"
    assert df.loc[0, "Date"] == "2025-01-15"
    assert df.loc[0, "Failure Reason"] == "Failed to find images"
    assert df.loc[1, "MRN"] == "MRN003"
    assert df.loc[1, "Date"] == "2025-03-10"


def test_save_failed_queries_csv_mixed_failure_types(tmp_path):
    query_file = tmp_path / "query.xlsx"
    query_df = pd.DataFrame(
        {"AccessionNumber": ["ACC001", "ACC002", "ACC003", "ACC004"]}
    )
    query_df.to_excel(query_file, index=False)

    spreadsheet = Spreadsheet.from_file(str(query_file), acc_col="AccessionNumber")
    appdata_dir = str(tmp_path / "appdata")
    os.makedirs(appdata_dir, exist_ok=True)

    failed_query_indices = [0, 1, 3]
    failure_reasons = {
        0: "Failed to find images",
        1: "Failed to move images after successful query",
        3: "Failed to find images",
    }

    save_failed_queries_csv(
        failed_query_indices, spreadsheet, appdata_dir, failure_reasons
    )

    csv_path = os.path.join(appdata_dir, "failed_queries.csv")
    df = pd.read_csv(csv_path)
    assert len(df) == 3
    assert df.loc[0, "Failure Reason"] == "Failed to find images"
    assert df.loc[1, "Failure Reason"] == "Failed to move images after successful query"
    assert df.loc[2, "Failure Reason"] == "Failed to find images"


def test_save_failed_queries_csv_empty_failures(tmp_path):
    query_file = tmp_path / "query.xlsx"
    query_df = pd.DataFrame({"AccessionNumber": ["ACC001", "ACC002"]})
    query_df.to_excel(query_file, index=False)

    spreadsheet = Spreadsheet.from_file(str(query_file), acc_col="AccessionNumber")
    appdata_dir = str(tmp_path / "appdata")
    os.makedirs(appdata_dir, exist_ok=True)

    failed_query_indices = []
    failure_reasons = {}

    save_failed_queries_csv(
        failed_query_indices, spreadsheet, appdata_dir, failure_reasons
    )

    csv_path = os.path.join(appdata_dir, "failed_queries.csv")
    assert os.path.exists(csv_path)

    df = pd.read_csv(csv_path)
    assert len(df) == 0
    assert list(df.columns) == ["Accession Number", "Failure Reason"]


def test_find_studies_returns_failure_details(tmp_path, orthanc):
    orthanc.upload_study(patient_id="MRN001", accession="ACC001", study_date="20250115")

    query_file = tmp_path / "query.xlsx"
    query_df = pd.DataFrame({"AccessionNumber": ["ACC001", "ACC999"]})
    query_df.to_excel(query_file, index=False)

    spreadsheet = Spreadsheet.from_file(str(query_file), acc_col="AccessionNumber")
    query_params_list, expected_values_list, _ = generate_queries_and_filter(
        spreadsheet
    )

    pacs_list = [
        PacsConfiguration(host="localhost", port=orthanc.dicom_port, aet=orthanc.aet)
    ]
    application_aet = "TEST_AET"

    study_pacs_map, failed_query_indices, failure_details = find_studies_from_pacs_list(
        pacs_list, query_params_list, application_aet, expected_values_list
    )

    assert len(study_pacs_map) == 1
    assert len(failed_query_indices) == 1
    assert 1 in failed_query_indices
    assert 1 in failure_details
    assert failure_details[1] == "Failed to find images"


def test_get_studies_returns_failure_details(tmp_path):
    """Test that move_studies_from_study_pacs_map returns failure details as 3rd value"""
    from unittest.mock import Mock, patch

    pacs = PacsConfiguration(host="localhost", port=4242, aet="TEST_PACS")
    study_pacs_map = {"study_uid_1": (pacs, 0), "study_uid_2": (pacs, 1)}

    output_dir = str(tmp_path / "output")

    # Mock move_study to simulate one success and one failure
    with (
        patch("utils.move_study") as mock_move,
        patch("utils.start_storescp") as mock_start,
        patch("utils.stop_storescp"),
        patch("time.sleep"),
    ):
        mock_start.return_value = Mock()
        mock_move.side_effect = [
            {
                "success": True,
                "num_completed": 5,
                "num_failed": 0,
                "num_warning": 0,
                "message": "Move successful",
            },
            {
                "success": False,
                "num_completed": 0,
                "num_failed": 0,
                "num_warning": 0,
                "message": "Move failed",
            },
        ]

        with get_free_port() as storescp_port:
            successful_gets, failed_query_indices, failure_details = (
                move_studies_from_study_pacs_map(
                    study_pacs_map,
                    "TEST_AET",
                    output_dir,
                    storescp_port=storescp_port,
                    cmove_batch_size=CMOVE_BATCH_SIZE,
                )
            )

        assert successful_gets == 1, "Should have 1 successful get"
        assert len(failed_query_indices) == 1, "Should have 1 failed query index"
        assert 1 in failed_query_indices, "Query index 1 should have failed"
        assert len(failure_details) == 1, "Should have 1 failure detail entry"
        assert 1 in failure_details, "Failure details should contain query index 1"
        assert failure_details[1] == "Failed to retrieve images: Move failed"


def test_move_studies_from_study_pacs_map_zero_files_retrieved(tmp_path):
    """Test that zero file retrievals are logged and treated as failures."""
    from unittest.mock import Mock, patch

    output_dir = str(tmp_path / "output")
    os.makedirs(output_dir, exist_ok=True)

    pacs = PacsConfiguration("localhost", 11112, "ORTHANC")
    study_pacs_map = {
        "1.2.3.4.5": (pacs, 0),
        "1.2.3.4.6": (pacs, 1),
    }

    # Mock move_study to simulate failure with 0 files completed
    with (
        patch("utils.move_study") as mock_move,
        patch("utils.start_storescp") as mock_start,
        patch("utils.stop_storescp"),
        patch("time.sleep"),
    ):
        mock_start.return_value = Mock()
        mock_move.side_effect = [
            {
                "success": False,
                "num_completed": 0,
                "num_failed": 0,
                "num_warning": 0,
                "message": "Move completed with no sub-operations (no files retrieved)",
            },
            {
                "success": True,
                "num_completed": 5,
                "num_failed": 0,
                "num_warning": 0,
                "message": "Move completed successfully",
            },
        ]

        with get_free_port() as storescp_port:
            successful_gets, failed_query_indices, failure_details = (
                move_studies_from_study_pacs_map(
                    study_pacs_map,
                    "TEST_AET",
                    output_dir,
                    storescp_port=storescp_port,
                    cmove_batch_size=CMOVE_BATCH_SIZE,
                )
            )

        # Zero file retrieval should be treated as failure
        assert successful_gets == 1, (
            "Should have 1 successful get (only the one with files)"
        )
        assert len(failed_query_indices) == 1, "Should have 1 failed query index"
        assert 0 in failed_query_indices, (
            "Query index 0 should have failed (zero files)"
        )
        assert len(failure_details) == 1, "Should have 1 failure detail entry"
        assert 0 in failure_details, "Failure details should contain query index 0"
        assert "no files" in failure_details[0].lower(), (
            "Failure message should mention no files"
        )


def test_move_studies_from_study_pacs_map_exception_handling(tmp_path, caplog):
    """Test that exceptions during move_study don't crash the entire job."""
    from unittest.mock import Mock, patch

    output_dir = str(tmp_path / "output")
    os.makedirs(output_dir, exist_ok=True)

    pacs = PacsConfiguration("localhost", 11112, "ORTHANC")
    study_pacs_map = {
        "1.2.3.4.5": (pacs, 0),
        "1.2.3.4.6": (pacs, 1),
        "1.2.3.4.7": (pacs, 2),
    }

    # Mock move_study to simulate various failures including exception
    with (
        patch("utils.move_study") as mock_move,
        patch("utils.start_storescp") as mock_start,
        patch("utils.stop_storescp"),
        patch("time.sleep"),
    ):
        mock_start.return_value = Mock()
        mock_move.side_effect = [
            Exception("Network timeout"),  # First call raises exception
            {
                "success": True,
                "num_completed": 5,
                "num_failed": 0,
                "num_warning": 0,
                "message": "Move completed",
            },  # Second succeeds
            {
                "success": False,
                "message": "PACS refused connection",
            },  # Third fails normally
        ]

        with get_free_port() as storescp_port:
            successful_gets, failed_query_indices, failure_details = (
                move_studies_from_study_pacs_map(
                    study_pacs_map,
                    "TEST_AET",
                    output_dir,
                    storescp_port=storescp_port,
                    cmove_batch_size=CMOVE_BATCH_SIZE,
                )
            )

        # Job should continue despite exception
        assert successful_gets == 1, "Should have 1 successful get"
        assert len(failed_query_indices) == 2, "Should have 2 failed query indices"
        assert 0 in failed_query_indices, "Query index 0 should have failed (exception)"
        assert 2 in failed_query_indices, (
            "Query index 2 should have failed (normal failure)"
        )
        assert "Exception during retrieval" in failure_details[0], (
            "Should record exception"
        )
        assert "Network timeout" in failure_details[0], (
            "Should include exception message"
        )

        # Check that exception was logged but didn't crash
        assert any(
            "Exception while retrieving" in record.message for record in caplog.records
        )


def test_deferred_delivery_waits_for_expected_file_count(tmp_path):
    """Test that deferred delivery polls until expected file count is reached."""
    from unittest.mock import Mock, patch

    pacs = PacsConfiguration(host="localhost", port=4242, aet="TEST_PACS")
    study_pacs_map = {
        "study_uid_1": (pacs, 0),
        "study_uid_2": (pacs, 1),
    }

    output_dir = str(tmp_path / "output")
    call_count = {"n": 0}

    def mock_count_files(_dir, _received_files):
        call_count["n"] += 1
        if call_count["n"] >= 2:
            return {"study_uid_1": 5, "study_uid_2": 5}  # All arrived on second poll
        return {"study_uid_1": 5}

    with (
        patch("utils.move_study") as mock_move,
        patch("utils.start_storescp") as mock_start,
        patch("utils.stop_storescp"),
        patch("utils.find_studies") as mock_find,
        patch("utils._count_received_by_study", side_effect=mock_count_files),
        patch("time.sleep"),
    ):
        mock_start.return_value = Mock(poll=Mock(return_value=None))
        mock_find.return_value = [{"NumberOfStudyRelatedInstances": "5"}]
        mock_move.return_value = {
            "success": True,
            "num_completed": -1,
            "num_failed": 0,
            "num_warning": 0,
            "message": "Move completed",
        }

        with get_free_port() as storescp_port:
            successful, failed, details = move_studies_from_study_pacs_map(
                study_pacs_map,
                "TEST_AET",
                output_dir,
                storescp_port=storescp_port,
                cmove_batch_size=CMOVE_BATCH_SIZE,
                deferred_delivery=True,
                deferred_delivery_timeout=300,
            )

    assert successful == 2
    assert len(failed) == 0
    # find_studies called once per study for instance counting
    assert mock_find.call_count == 2


def test_deferred_delivery_absolute_timeout(tmp_path, caplog):
    """Test that deferred delivery terminates on absolute timeout."""
    from unittest.mock import Mock, patch

    pacs = PacsConfiguration(host="localhost", port=4242, aet="TEST_PACS")
    study_pacs_map = {"study_uid_1": (pacs, 0)}

    output_dir = str(tmp_path / "output")

    with (
        patch("utils.move_study") as mock_move,
        patch("utils.start_storescp") as mock_start,
        patch("utils.stop_storescp"),
        patch("utils.find_studies") as mock_find,
        patch("utils._count_received_by_study", return_value={}),
        patch("time.sleep"),
    ):
        mock_start.return_value = Mock(poll=Mock(return_value=None))
        mock_find.return_value = [{"SOPInstanceUID": "uid_1"}]
        mock_move.return_value = {
            "success": True,
            "num_completed": -1,
            "num_failed": 0,
            "num_warning": 0,
            "message": "Move completed",
        }

        with get_free_port() as storescp_port:
            # Use a timeout of 0 so it triggers immediately
            successful, failed, details = move_studies_from_study_pacs_map(
                study_pacs_map,
                "TEST_AET",
                output_dir,
                storescp_port=storescp_port,
                cmove_batch_size=CMOVE_BATCH_SIZE,
                deferred_delivery=True,
                deferred_delivery_timeout=0,
            )

    assert any("timeout" in r.message.lower() for r in caplog.records)


def test_deferred_delivery_storescp_dies(tmp_path, caplog):
    """Test that deferred delivery handles storescp process dying."""
    from unittest.mock import Mock, patch

    pacs = PacsConfiguration(host="localhost", port=4242, aet="TEST_PACS")
    study_pacs_map = {"study_uid_1": (pacs, 0)}

    output_dir = str(tmp_path / "output")

    with (
        patch("utils.move_study") as mock_move,
        patch("utils.start_storescp") as mock_start,
        patch("utils.stop_storescp"),
        patch("utils.find_studies") as mock_find,
        patch("utils._count_received_by_study", return_value={}),
        patch("time.sleep"),
    ):
        # storescp process dies (poll returns exit code)
        mock_start.return_value = Mock(poll=Mock(return_value=1))
        mock_find.return_value = [{"SOPInstanceUID": "uid_1"}]
        mock_move.return_value = {
            "success": True,
            "num_completed": -1,
            "num_failed": 0,
            "num_warning": 0,
            "message": "Move completed",
        }

        with get_free_port() as storescp_port:
            move_studies_from_study_pacs_map(
                study_pacs_map,
                "TEST_AET",
                output_dir,
                storescp_port=storescp_port,
                cmove_batch_size=CMOVE_BATCH_SIZE,
                deferred_delivery=True,
                deferred_delivery_timeout=300,
            )

    assert any("storescp process died" in r.message for r in caplog.records)


def test_deferred_delivery_cfind_failure_falls_back_to_idle(tmp_path, caplog):
    """Test that when C-FIND fails for all studies, deferred delivery falls back to idle timeout."""
    from unittest.mock import Mock, patch

    pacs = PacsConfiguration(host="localhost", port=4242, aet="TEST_PACS")
    study_pacs_map = {"study_uid_1": (pacs, 0)}

    output_dir = str(tmp_path / "output")

    call_count = {"n": 0}

    def mock_count_files(_dir, _received_files):
        call_count["n"] += 1
        # Return 1 file on first call (triggers idle tracking), then same on subsequent calls
        return {"study_uid_1": 1}

    with (
        patch("utils.move_study") as mock_move,
        patch("utils.start_storescp") as mock_start,
        patch("utils.stop_storescp"),
        patch("utils.find_studies", side_effect=Exception("PACS unreachable")),
        patch("utils._count_received_by_study", side_effect=mock_count_files),
        patch("time.sleep"),
    ):
        mock_start.return_value = Mock(poll=Mock(return_value=None))
        mock_move.return_value = {
            "success": True,
            "num_completed": -1,
            "num_failed": 0,
            "num_warning": 0,
            "message": "Move completed",
        }

        with get_free_port() as storescp_port:
            # Timeout is short so the idle check triggers quickly
            move_studies_from_study_pacs_map(
                study_pacs_map,
                "TEST_AET",
                output_dir,
                storescp_port=storescp_port,
                cmove_batch_size=CMOVE_BATCH_SIZE,
                deferred_delivery=True,
                deferred_delivery_timeout=0,
            )

    # Should have logged warning about C-FIND failure
    assert any("Failed to count instances" in r.message for r in caplog.records)
    # Timeout should fire since expected_count is 0 and timeout is 0
    assert any("timeout" in r.message.lower() for r in caplog.records)


def _write_instance(path, study_uid, series_uid="1.9", sop_uid=None):
    """Write a minimal Part 10 file the way storescp would."""
    meta = FileMetaDataset()
    meta.MediaStorageSOPClassUID = SecondaryCaptureImageStorage
    meta.MediaStorageSOPInstanceUID = sop_uid or generate_uid()
    meta.TransferSyntaxUID = ExplicitVRLittleEndian
    ds = FileDataset(str(path), {}, file_meta=meta, preamble=b"\0" * 128)
    ds.SOPClassUID = meta.MediaStorageSOPClassUID
    ds.SOPInstanceUID = meta.MediaStorageSOPInstanceUID
    ds.StudyInstanceUID = study_uid
    ds.SeriesInstanceUID = series_uid
    path.parent.mkdir(parents=True, exist_ok=True)
    ds.save_as(str(path), enforce_file_format=True)


def test_count_received_by_study_counts_unique_dicom_instances(tmp_path):
    """Only files that parse as DICOM count, and each UID triplet counts once.
    AppleDouble ._ sidecars (exFAT on macOS) and .DS_Store are not instances."""
    from utils import _count_received_by_study

    for i in range(3):
        _write_instance(tmp_path / "1.2.3" / f"CT.{i}", "1.2.3", sop_uid=f"1.2.3.{i}")
        (tmp_path / "1.2.3" / f"._CT.{i}").write_bytes(b"\0" * 4096)
    # Same instance delivered again under a different name: not a new instance.
    _write_instance(tmp_path / "1.2.3" / "CT.0.dup", "1.2.3", sop_uid="1.2.3.0")
    # Grouping comes from the dataset's StudyInstanceUID, not the folder name.
    _write_instance(tmp_path / "misc" / "CT.x", "4.5.6")
    (tmp_path / ".DS_Store").write_bytes(b"finder")

    assert _count_received_by_study(str(tmp_path), {}) == {"1.2.3": 3, "4.5.6": 1}


def test_count_received_by_study_parses_each_file_once(tmp_path):
    """Valid files are never re-parsed; unparseable ones only when their size changes."""
    from unittest.mock import patch

    import utils

    _write_instance(tmp_path / "s" / "CT.1", "s")
    (tmp_path / "s" / "._CT.1").write_bytes(b"\0" * 4096)
    partial = tmp_path / "s" / "CT.2"
    partial.write_bytes(b"\0" * 10)  # storescp still writing

    received_files = {}
    real_dcmread = utils.pydicom.dcmread
    with patch("utils.pydicom.dcmread", side_effect=real_dcmread) as spy:
        assert utils._count_received_by_study(str(tmp_path), received_files) == {"s": 1}
        assert spy.call_count == 3
        assert utils._count_received_by_study(str(tmp_path), received_files) == {"s": 1}
        assert spy.call_count == 3

        partial.unlink()
        _write_instance(partial, "s")  # write finishes: size changed, parse again
        assert utils._count_received_by_study(str(tmp_path), received_files) == {"s": 2}
        assert spy.call_count == 4


def test_deferred_delivery_not_satisfied_by_sidecars_or_other_studies(tmp_path):
    """Sidecar files and surplus instances in one study must not end the wait early."""
    from unittest.mock import Mock, patch

    from utils import _wait_for_deferred_delivery

    def deliver(study_uid, start, stop):
        for i in range(start, stop):
            _write_instance(tmp_path / study_uid / f"CT.{i}", study_uid)
            (tmp_path / study_uid / f"._CT.{i}").write_bytes(b"\0" * 4096)

    # Half of study A has arrived plus 4 extra instances in study B. The old
    # total-file count (2*2 + 4*2 = 12 >= 8) would have stopped here.
    deliver("A", 0, 2)
    deliver("B", 0, 4)
    polls = {"n": 0}

    def fake_sleep(_seconds):
        polls["n"] += 1
        deliver("A", 2, 4)  # the rest of study A arrives

    with patch("utils.time.sleep", side_effect=fake_sleep):
        _wait_for_deferred_delivery(
            str(tmp_path),
            {"A": 4, "B": 4},
            timeout=3600,
            storescp_process=Mock(poll=Mock(return_value=None)),
            received_files={},
        )

    assert polls["n"] == 1, "wait must continue until study A is actually complete"


def test_deferred_delivery_gives_up_when_delivery_stalls(tmp_path, caplog):
    """A study that stops short of its expected count must not hold the wait
    for the full timeout once no new files are arriving."""
    from unittest.mock import Mock, patch

    from utils import _wait_for_deferred_delivery

    for i in range(4):
        _write_instance(tmp_path / "A" / f"CT.{i}", "A")
    for i in range(2):
        _write_instance(tmp_path / "B" / f"CT.{i}", "B")

    with (
        patch("utils.DEFERRED_DELIVERY_IDLE_TIMEOUT", 0),
        patch("utils.time.sleep") as mock_sleep,
    ):
        incomplete = _wait_for_deferred_delivery(
            str(tmp_path),
            {"A": 4, "B": 3},
            timeout=3600,
            storescp_process=Mock(poll=Mock(return_value=None)),
            received_files={},
        )

    assert incomplete == ["B"]
    assert "Study B incomplete: 2/3 files" in caplog.messages
    mock_sleep.assert_not_called()


def test_deferred_delivery_does_not_count_time_asleep_as_idle(tmp_path, caplog):
    """A long gap between polls (the computer slept) must not trip the idle
    timeout on its own."""
    from unittest.mock import Mock, patch

    from utils import _wait_for_deferred_delivery

    _write_instance(tmp_path / "A" / "CT.0", "A")
    clock = {"now": 1000.0}

    def fake_sleep(_seconds):
        if clock["now"] == 1000.0:
            clock["now"] += 2 * 3600  # asleep for two hours
        else:
            _write_instance(tmp_path / "A" / "CT.1", "A")
            clock["now"] += 30

    with (
        patch("utils.time.time", side_effect=lambda: clock["now"]),
        patch("utils.time.sleep", side_effect=fake_sleep),
    ):
        incomplete = _wait_for_deferred_delivery(
            str(tmp_path),
            {"A": 2},
            timeout=48 * 3600,
            storescp_process=Mock(poll=Mock(return_value=None)),
            received_files={},
        )

    assert incomplete == []
    assert any("may have been asleep" in m for m in caplog.messages)


def test_log_series_breakdown_reports_received_against_expected(tmp_path, caplog):
    from unittest.mock import patch

    from utils import _count_received_by_study, _log_series_breakdown

    for i in range(2):
        _write_instance(tmp_path / "A" / f"CT.{i}", "A", series_uid="1.1")
    received_files = {}
    _count_received_by_study(str(tmp_path), received_files)

    with patch("utils.find_studies") as mock_find:
        mock_find.return_value = [
            {
                "SeriesInstanceUID": "1.1",
                "Modality": "CT",
                "SeriesDescription": "AXIAL",
                "NumberOfSeriesRelatedInstances": "2",
            },
            {
                "SeriesInstanceUID": "1.2",
                "Modality": "SR",
                "NumberOfSeriesRelatedInstances": "3",
            },
        ]
        _log_series_breakdown(
            "A", PacsConfiguration("localhost", 4242, "PACS"), "AET", received_files
        )

    assert mock_find.call_args.kwargs["query_level"] == "SERIES"
    assert "Study A series 1.1 (CT, AXIAL): 2/2 files" in caplog.messages
    assert "Study A series 1.2 (SR, no description): 0/3 files" in caplog.messages


def test_deferred_delivery_incomplete_study_does_not_hold_up_later_batches(tmp_path):
    """Each batch waits only on its own studies."""
    from unittest.mock import Mock, patch

    pacs = PacsConfiguration(host="localhost", port=4242, aet="TEST_PACS")
    study_pacs_map = {"s1": (pacs, 0), "s2": (pacs, 1)}
    waited_on = []

    def record_wait(_dir, expected_by_study, _timeout, _proc, _received_files):
        waited_on.append(dict(expected_by_study))
        return []

    with (
        patch("utils.move_study") as mock_move,
        patch("utils.start_storescp") as mock_start,
        patch("utils.stop_storescp"),
        patch(
            "utils.find_studies", return_value=[{"NumberOfStudyRelatedInstances": "3"}]
        ),
        patch("utils._wait_for_deferred_delivery", side_effect=record_wait),
        patch("time.sleep"),
    ):
        mock_start.return_value = Mock(poll=Mock(return_value=None))
        mock_move.return_value = {
            "success": True,
            "num_completed": -1,
            "num_failed": 0,
            "num_warning": 0,
            "message": "Move completed",
        }
        move_studies_from_study_pacs_map(
            study_pacs_map,
            "TEST_AET",
            str(tmp_path),
            storescp_port=0,
            cmove_batch_size=1,
            deferred_delivery=True,
            deferred_delivery_timeout=300,
        )

    assert waited_on == [{"s1": 3}, {"s2": 3}]
    assert mock_move.call_count == 2


def test_find_studies_from_pacs_list_matches_accession_case_insensitively():
    from unittest.mock import patch

    pacs = PacsConfiguration("localhost", 11112, "ORTHANC")

    with patch("utils.find_studies") as mock_find:
        mock_find.return_value = [
            {"StudyInstanceUID": "1.2.3", "AccessionNumber": "CT26005453"},
            {"StudyInstanceUID": "1.2.4", "AccessionNumber": "00CT26005453"},
        ]
        study_pacs_map, failed, _details = find_studies_from_pacs_list(
            [pacs],
            [{"AccessionNumber": "*ct26005453*"}],
            "TEST_AET",
            [("ct26005453", 0)],
        )

    assert list(study_pacs_map) == ["1.2.3"]
    assert failed == []


def test_find_studies_from_pacs_list_exception_handling(tmp_path, caplog):
    """Test that exceptions during find_studies don't crash the entire job."""
    from unittest.mock import patch

    query_params_list = [
        {"AccessionNumber": "ACC001"},
        {"AccessionNumber": "ACC002"},
        {"AccessionNumber": "ACC003"},
    ]

    # Expected values list is a list of tuples: (expected_accession, query_index)
    expected_values_list = [
        ("ACC001", 0),
        ("ACC002", 1),
        ("ACC003", 2),
    ]

    pacs = PacsConfiguration("localhost", 11112, "ORTHANC")
    pacs_list = [pacs]

    # Mock find_studies to simulate exception on first query, success on second, empty on third
    with patch("utils.find_studies") as mock_find:
        mock_find.side_effect = [
            Exception("Connection refused"),  # First query raises exception
            [
                {"StudyInstanceUID": "1.2.3.4.5", "AccessionNumber": "ACC002"}
            ],  # Second succeeds
            [],  # Third returns empty
        ]

        study_pacs_map, failed_query_indices, failure_details = (
            find_studies_from_pacs_list(
                pacs_list, query_params_list, "TEST_AET", expected_values_list
            )
        )

        # Job should continue despite exception
        assert len(study_pacs_map) == 1, "Should have 1 study found"
        assert "1.2.3.4.5" in study_pacs_map, (
            "Should have found study from second query"
        )
        assert len(failed_query_indices) == 2, "Should have 2 failed queries"
        assert 0 in failed_query_indices, "Query index 0 should have failed (exception)"
        assert 2 in failed_query_indices, (
            "Query index 2 should have failed (no results)"
        )
        assert "Connection refused" in failure_details[0], (
            "Should include exception message"
        )

        # Check that exception was logged
        assert any(
            "Failed to find studies for query 1" in record.message
            for record in caplog.records
        )


def test_configure_run_logging_writes_storescp_output_to_its_own_file(tmp_path):
    import io

    from dcmtk import _log_storescp_output
    from utils import configure_run_logging

    root = logging.getLogger()
    saved = root.handlers[:], root.level
    try:
        configure_run_logging(str(tmp_path / "run.txt"), logging.DEBUG)
        _log_storescp_output(
            io.StringIO("I: Association Received\nW: something is off\n")
        )
        for handler in [*root.handlers, *logging.getLogger("storescp").handlers]:
            handler.flush()
        storescp_log = (tmp_path / "storescp.txt").read_text()
        run_log = (tmp_path / "run.txt").read_text()
    finally:
        storescp_logger = logging.getLogger("storescp")
        for handler in storescp_logger.handlers[:]:
            storescp_logger.removeHandler(handler)
            handler.close()
        storescp_logger.propagate = True
        for handler in root.handlers[:]:
            root.removeHandler(handler)
            handler.close()
        for handler in saved[0]:
            root.addHandler(handler)
        root.setLevel(saved[1])

    assert "I: Association Received" in storescp_log
    assert "W: something is off" in storescp_log
    assert "Association Received" not in run_log
    assert "storescp: W: something is off" in run_log
