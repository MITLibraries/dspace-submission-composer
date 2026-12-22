# ruff: noqa: SLF001
import json
import os
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest
from freezegun import freeze_time

from dsc import exceptions
from dsc.db.models import ItemSubmissionStatus
from dsc.item_submission import ItemSubmission
from dsc.workflows.wiley.workflow import Wiley

# ==================================================
# Fixtures: Test environment and workflow instance
# ==================================================


@pytest.fixture(autouse=True)
def _test_env_wiley(monkeypatch):
    monkeypatch.setenv(
        "OPENSCHOL_RW_API_CREDS_JSON",
        '{"url": "mock://awesome-test-instance/server/api", "user": "user@test.com", "password": "topsecret"}',  # noqa: E501
    )
    monkeypatch.setenv("WILEY_COLLECTION_UUID", "uuid")
    monkeypatch.setenv("WILEY_BITSTREAM_API_URL", "mock.com/doi/am-pdf/")
    monkeypatch.setenv("WILEY_METADATA_API_URL", "mock.com/works/")


@pytest.fixture
def wiley_workflow_instance():
    return Wiley(batch_id="batch-aaa")


# ==================================
# Fixtures: ItemSubmission objects
# ==================================


@pytest.fixture
def mock_item_submission():
    """Factory for a fake ItemSubmission with sensible defaults."""

    def _make(
        item_identifier="001",
        message_id="abc",
        *,
        ready_to_submit=True,
        status=ItemSubmissionStatus.CREATE_SUCCESS,
    ):
        item = MagicMock(name=f"ItemSubmission({item_identifier})")
        item.item_identifier = item_identifier
        item.status = status
        item.ready_to_submit.return_value = ready_to_submit
        item.prepare_dspace_metadata.return_value = None
        item.send_submission_message.return_value = {"MessageId": message_id}
        item.upsert_db.return_value = None
        return item

    return _make


@pytest.fixture
def mock_prepare_batch_dependencies(tmp_path):
    """Patch external dependencies of `prepare_batch`; yields a DOI setter."""
    with (
        patch("dsc.workflows.wiley.workflow.S3Client"),
        patch("dsc.workflows.wiley.workflow.run_aws_cli_sync"),
        patch("dsc.workflows.wiley.workflow.pd.read_csv") as mock_read_csv,
        patch.object(Wiley, "_create_tmp_batch_dir", return_value=str(tmp_path)),
        patch.object(Wiley, "_get_current_wiley_csv_uri", return_value="s3://csv"),
        patch.object(Wiley, "_get_ingested_item_ids_from_dynamodb", return_value=[]),
    ):

        def _set_dois(dois):
            mock_read_csv.return_value = pd.DataFrame(dois)

        yield _set_dois


# ============
# Unit tests
# ============


def test_workflow_prepare_batch_max_create_size_not_set(
    wiley_workflow_instance,
    mock_prepare_batch_dependencies,
    mock_item_submission,
    monkeypatch,
):

    monkeypatch.delenv("WILEY_MAX_CREATE_SIZE", raising=False)
    dois = [f"10.1/{i}" for i in range(8)]
    mock_prepare_batch_dependencies(dois)

    expected_number_of_items = len(dois)
    with patch.object(
        Wiley,
        "_prepare_item_submission",
        side_effect=lambda doi, *_: mock_item_submission(doi),
    ) as mock_prepare:
        wiley_workflow_instance.prepare_batch()

    assert mock_prepare.call_count == expected_number_of_items


def test_workflow_prepare_batch_max_create_size_larger_than_batch(
    wiley_workflow_instance,
    mock_prepare_batch_dependencies,
    mock_item_submission,
    monkeypatch,
    caplog,
):
    monkeypatch.setenv("WILEY_MAX_CREATE_SIZE", "50")
    dois = [f"10.1/{i}" for i in range(4)]
    mock_prepare_batch_dependencies(dois)

    with patch.object(
        Wiley,
        "_prepare_item_submission",
        side_effect=lambda doi, *_: mock_item_submission(doi),
    ):
        item_submissions, _ = wiley_workflow_instance.prepare_batch()

    assert sorted(i.item_identifier for i in item_submissions) == dois
    assert (
        json.dumps({"total": 4, "created": 4, "skipped": 0, "errors": 0}) in caplog.text
    )


def test_workflow_prepare_batch_max_create_size_limits_items_created(
    wiley_workflow_instance,
    mock_prepare_batch_dependencies,
    mock_item_submission,
    monkeypatch,
    caplog,
):
    monkeypatch.setenv("WILEY_MAX_CREATE_SIZE", "3")
    mock_prepare_batch_dependencies([f"10.1/{i}" for i in range(10)])

    expected_number_of_items = int(os.environ["WILEY_MAX_CREATE_SIZE"])
    with patch.object(
        Wiley,
        "_prepare_item_submission",
        side_effect=lambda doi, *_: mock_item_submission(doi),
    ) as mock_prepare:
        wiley_workflow_instance.prepare_batch()

    assert mock_prepare.call_count == expected_number_of_items


def test_workflow_prepare_batch_max_create_size_count_successes_only(
    wiley_workflow_instance,
    mock_prepare_batch_dependencies,
    mock_item_submission,
    monkeypatch,
    caplog,
):
    monkeypatch.setenv("WILEY_MAX_CREATE_SIZE", "2")
    mock_prepare_batch_dependencies([f"10.1/{i}" for i in range(10)])

    def _prepare(doi, *_):
        if doi == "10.1/0":
            return None  # skipped
        if doi == "10.1/1":
            return mock_item_submission(doi, status=ItemSubmissionStatus.CREATE_FAILED)
        return mock_item_submission(doi)

    with patch.object(Wiley, "_prepare_item_submission", side_effect=_prepare):
        item_submissions, _ = wiley_workflow_instance.prepare_batch()

    # 1 skipped + 1 failed + 2 created
    assert sorted(i.item_identifier for i in item_submissions) == [
        "10.1/1",
        "10.1/2",
        "10.1/3",
    ]
    assert (
        json.dumps({"total": 4, "created": 2, "skipped": 1, "errors": 1}) in caplog.text
    )


@patch("dsc.workflows.wiley.workflow.Wiley._get_manuscript_from_wiley")
@patch("dsc.workflows.wiley.workflow.Wiley._get_metadata_from_crossref")
@patch("dsc.workflows.wiley.workflow.Wiley._get_item_from_dspace")
def test_workflow_prepare_item_submission_success(
    mock_get_item_from_dspace,
    mock_get_metadata_from_crossref,
    mock_get_manuscript_from_wiley,
    wiley_workflow_instance,
    tmp_path,
):
    mock_get_item_from_dspace.return_value = None

    result = wiley_workflow_instance._prepare_item_submission(
        doi="10.1234/abcd",
        output_dir=str(tmp_path),
    )

    assert result == ItemSubmission(
        batch_id="batch-aaa",
        item_identifier="10.1234/abcd",
        workflow_name="wiley",
        status=ItemSubmissionStatus.CREATE_SUCCESS,
    )
    mock_get_item_from_dspace.assert_called_once_with("10.1234/abcd")
    mock_get_manuscript_from_wiley.assert_called_once_with(
        item_identifier="10.1234/abcd",
        output_dir=str(tmp_path),
    )
    mock_get_metadata_from_crossref.assert_called_once_with(
        item_identifier="10.1234/abcd",
        output_dir=str(tmp_path),
    )


@patch("dsc.workflows.wiley.workflow.Wiley._get_manuscript_from_wiley")
@patch("dsc.workflows.wiley.workflow.Wiley._get_item_from_dspace")
def test_workflow_prepare_item_submission_failed(
    mock_get_item_from_dspace,
    mock_get_manuscript_from_wiley,
    wiley_workflow_instance,
    tmp_path,
):
    mock_get_item_from_dspace.return_value = None
    mock_get_manuscript_from_wiley.side_effect = exceptions.ItemBitstreamsNotFoundError

    result = wiley_workflow_instance._prepare_item_submission(
        doi="10.1234/abcd",
        output_dir=str(tmp_path),
    )

    assert result == ItemSubmission(
        batch_id="batch-aaa",
        item_identifier="10.1234/abcd",
        workflow_name="wiley",
        status=ItemSubmissionStatus.CREATE_FAILED,
        status_details="No bitstreams found for the item submission",
    )


@patch("dsc.workflows.wiley.workflow.Wiley._get_item_from_dspace")
def test_workflow_prepare_item_submission_skipped(
    mock_get_item_from_dspace,
    wiley_workflow_instance,
    tmp_path,
):
    mock_get_item_from_dspace.return_value = MagicMock(
        handle="1721.1/12345",
        metadata={"dc.relation.isversionof": [{"value": "https://doi.org/10.1234/abcd"}]},
    )
    result = wiley_workflow_instance._prepare_item_submission(
        doi="10.1234/abcd",
        output_dir=str(tmp_path),
    )

    assert result == ItemSubmission(
        batch_id="batch-aaa",
        item_identifier="10.1234/abcd",
        workflow_name="wiley",
        dspace_handle="1721.1/12345",
        status=ItemSubmissionStatus.CREATE_SKIPPED,
        status_details="Item with item_identifier=10.1234/abcd already submitted to DSpace",  # noqa: E501
    )


@patch("dsc.workflows.wiley.workflow.requests.get")
def test_workflow_get_manuscript_from_wiley_success(
    mock_requests_get, wiley_workflow_instance, tmp_path
):
    mock_response = MagicMock()
    mock_response.headers = {"content-type": "application/pdf"}
    mock_response.content = b"pdf-bytes"
    mock_response.raise_for_status.return_value = None
    mock_requests_get.return_value = mock_response

    wiley_workflow_instance._get_manuscript_from_wiley(
        item_identifier="10.1234/abcd",
        output_dir=str(tmp_path),
    )

    pdf_path = tmp_path / "10.1234-abcd" / "10.1234-abcd.pdf"
    assert pdf_path.exists()
    assert pdf_path.read_bytes() == b"pdf-bytes"


@patch("dsc.workflows.wiley.workflow.requests.get")
def test_workflow_get_metadata_from_crossref_success(
    mock_requests_get, wiley_workflow_instance, tmp_path
):
    mock_response = MagicMock()
    mock_response.json.return_value = {"message": {"title": ["Title"]}}
    mock_requests_get.return_value = mock_response

    wiley_workflow_instance._get_metadata_from_crossref(
        item_identifier="10.1234/abcd",
        output_dir=str(tmp_path),
    )

    metadata_path = tmp_path / "10.1234-abcd" / "10.1234-abcd.json"
    assert metadata_path.exists()
    assert json.loads(metadata_path.read_text()) == {"title": ["Title"]}


@freeze_time("2025-01-01 09:00:00")
def test_workflow_update_batch_id():
    workflow = Wiley(batch_id="batch-aaa")

    assert workflow._update_batch_id(batch_id="batch-aaa") == "batch-aaa-20250101T090000Z"


@patch("dsc.workflows.wiley.workflow.Wiley._load_batch_manifest")
@patch("dsc.workflows.wiley.workflow.Wiley._get_transformed_metadata")
@patch("dsc.workflows.wiley.workflow.ItemSubmission.get_batch")
def test_workflow_submit_items_success(
    mock_item_submission_get_batch,
    mock_get_transformed_metadata,
    mock_load_batch_manifest,
    wiley_workflow_instance,
    mock_item_submission,
    caplog,
):
    mock_item_submission_get_batch.return_value = [
        mock_item_submission(
            item_identifier="10.1234/abcd",
            ready_to_submit=True,
            message_id="message-001",
        ),
        mock_item_submission(item_identifier="10.5678/efgh", ready_to_submit=False),
    ]
    mock_load_batch_manifest.return_value = {
        "10.1234/abcd": {
            "metadata_file": "s3://dsc/wiley/batch-aaa/10.1234-abcd/10.1234-abcd.json",
            "bitstream_files": [
                "s3://dsc/wiley/batch-aaa/10.1234-abcd/10.1234-abcd.pdf",
            ],
        }
    }
    mock_get_transformed_metadata.return_value = {"dc.title": ["Title"]}

    items = wiley_workflow_instance.submit_items()

    assert items == [{"item_identifier": "10.1234/abcd", "message_id": "message-001"}]
    assert (
        json.dumps({"total": 2, "submitted": 1, "skipped": 1, "errors": 0}) in caplog.text
    )
    mock_get_transformed_metadata.assert_called_once_with(
        source_metadata_file="s3://dsc/wiley/batch-aaa/10.1234-abcd/10.1234-abcd.json",
    )


@patch("dsc.workflows.wiley.workflow.Wiley._load_batch_manifest")
@patch("dsc.workflows.wiley.workflow.Wiley._get_transformed_metadata")
@patch("dsc.workflows.wiley.workflow.ItemSubmission.get_batch")
def test_workflow_submit_items_handles_errors(
    mock_item_submission_get_batch,
    mock_get_transformed_metadata,
    mock_load_batch_manifest,
    wiley_workflow_instance,
    mock_item_submission,
    caplog,
):
    mock_item_submission_get_batch.return_value = [
        mock_item_submission(item_identifier="10.1234/abcd", ready_to_submit=True),
        mock_item_submission(item_identifier="10.5678/efgh", ready_to_submit=False),
    ]
    mock_load_batch_manifest.return_value = {
        "10.1234/abcd": {
            "metadata_file": "s3://dsc/wiley/batch-aaa/10.1234-abcd/10.1234-abcd.json",
            "bitstream_files": [
                "s3://dsc/wiley/batch-aaa/10.1234-abcd/10.1234-abcd.pdf",
            ],
        }
    }
    mock_get_transformed_metadata.side_effect = Exception

    items = wiley_workflow_instance.submit_items()

    assert items == []
    assert (
        json.dumps({"total": 2, "submitted": 0, "skipped": 1, "errors": 1}) in caplog.text
    )


@patch("dsc.workflows.wiley.workflow.S3Client.files_iter")
def test_workflow_load_batch_manifest_success(mock_files_iter, wiley_workflow_instance):
    mock_files_iter.return_value = [
        "s3://dsc/wiley/batch-aaa/10.1234-abcd/10.1234-abcd.json",
        "s3://dsc/wiley/batch-aaa/10.1234-abcd/10.1234-abcd.pdf",
    ]

    assert wiley_workflow_instance._load_batch_manifest() == {
        "10.1234/abcd": {
            "metadata_file": "s3://dsc/wiley/batch-aaa/10.1234-abcd/10.1234-abcd.json",
            "bitstream_files": [
                "s3://dsc/wiley/batch-aaa/10.1234-abcd/10.1234-abcd.pdf",
            ],
        }
    }


@patch("dsc.workflows.wiley.workflow.WileyTransformer.transform")
def test_workflow_get_transformed_metadata_success(
    mock_transform,
    wiley_workflow_instance,
    tmp_path,
):
    source_metadata_file = tmp_path / "10.1234-abcd.json"
    source_metadata_file.write_text(json.dumps({"title": ["Title"]}))
    mock_transform.return_value = {"dc.title": ["Title"]}

    assert wiley_workflow_instance._get_transformed_metadata(
        source_metadata_file=str(source_metadata_file),
    ) == {"dc.title": ["Title"]}
    mock_transform.assert_called_once()
