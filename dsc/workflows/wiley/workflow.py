import concurrent.futures
import json
import logging
import os
import tempfile
from collections import defaultdict
from collections.abc import Iterator
from pathlib import Path
from typing import Any, ClassVar

import pandas as pd
import requests
import smart_open
from dspace_rest_client.client import DSpaceClient
from dspace_rest_client.models import Item as DSpaceItem

from dsc import exceptions
from dsc.config import Config
from dsc.db.models import ItemSubmissionStatus
from dsc.item_submission import ItemSubmission
from dsc.utils.aws import S3Client, run_aws_cli_sync
from dsc.workflows.base import Workflow
from dsc.workflows.wiley import WileyTransformer

CONFIG = Config()
logger = logging.getLogger(__name__)

WILEY_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/70.0.3538.77 Safari/537.36"
}


class Wiley(Workflow):
    """Workflow for MIT author accepted manuscripts from Wiley.

    This workflow is unique to other workflows in that it relies on a CSV
    file containing a cumulative list of DOIs for all author-accepted manuscripts
    as the starting input.

    Given the cumulative nature of this workflow, when preparing item submissions
    during batch creation, the workflow checks whether the DOI is associated with an
    item in the DynamoDB table that has already been ingested (sent to the submission
    queue) to avoid duplication. This requires a full scan of the DynamoDB table,
    retrieving all items where the attribute `workflow_name` is set to "wiley".

    TODO: Add description for submit.
    TODO: Add description for finalize.
    """

    workflow_name: str = "wiley"
    metadata_transformer = WileyTransformer
    required_env_vars: ClassVar[list] = [
        "OPENSCHOL_RW_API_CREDS_JSON",
        "WILEY_COLLECTION_UUID",
        "WILEY_BITSTREAM_API_URL",
        "WILEY_METADATA_API_URL",
    ]

    def __init__(self, batch_id: str):
        self._dspace_client = None
        super().__init__(batch_id)

    @property
    def dspace_client(self) -> DSpaceClient:
        if not self._dspace_client:
            logger.debug(
                f"Creating DSpace client for destination {self.submission_system}"
            )

            try:
                credentials = CONFIG.get_dspace_credentials(
                    submission_system=self.submission_system
                )
            except KeyError as exception:
                raise exceptions.DSpaceClientCredentialsNotFoundError(
                    f"No credentials for {self.submission_system}"
                ) from exception

            client = DSpaceClient(
                api_endpoint=credentials["url"],
                username=credentials["user"],
                password=credentials["password"],
                fake_user_agent=True,
            )
            # add custom request headers
            # TODO: Remove after header management has been standardized in
            #       the 3rd party dspace-rest-python client
            if credentials.get("headers"):
                headers = json.loads(credentials["headers"])
                client.request_headers.update(headers)
                client.auth_request_headers.update(headers)
                client.list_request_headers.update(headers)
                client.session.headers.update(headers)

            authenticated = client.authenticate()
            if not authenticated:
                raise exceptions.DSpaceClientAuthenticationError(
                    credentials["url"], credentials["user"]
                )

            self._dspace_client = client
            logger.info(
                f"Successfully authenticated to {credentials['url']} "
                f"as {credentials['user']}"
            )

        return self._dspace_client

    def get_batch_bitstream_uris(self) -> list[str]:
        raise NotImplementedError

    def item_metadata_iter(self) -> Iterator[dict[str, Any]]:
        raise NotImplementedError

    def prepare_batch(self, *, synced: bool = False) -> tuple[list, ...]:  # noqa: ARG002
        """Prepare a batch folder in the DSC S3 bucket.

        This method will first prepare the batch in a local temp directory
        before uploading the batch to S3. Each time the method is called,
        it mints a new batch ID using the run date.

        To prepare a batch, this method runs a sequence of steps to prepare
        each item submission, which involves querying APIs for downloading
        PDFs (bitstreams) and fetching metadata and writing files to S3.
        Thread-based parallelism is used so multiple DOIs can be prepared
        concurrently, allowing improved throughput for large batches.

        NOTE: Item creation failures are recorded in DynamoDB, so the method
        will always return an empty 'errors' list.
        """
        create_summary: dict[str, int] = {
            "total": 0,
            "created": 0,
            "skipped": 0,
            "errors": 0,
        }
        item_submissions = []
        errors: list[tuple] = []  # set but not used

        # get original batch id and path
        original_batch_id = self.batch_id
        original_batch_path = self.batch_path

        # create versioned batch id
        self.batch_id = self._update_batch_id(original_batch_id)

        # create temporary directory
        tmp_dir = tempfile.TemporaryDirectory(delete=False)
        tmp_batch_path = self._create_tmp_batch_dir(tmp_dir)

        # copy csv of DOIs into temp batch folder
        s3_client = S3Client()
        s3_client.download_file(
            s3_uri=self._get_current_wiley_csv_uri(
                batch_location=f"{CONFIG.s3_bucket_submission_assets}/{original_batch_path}"
            ),
            destination_file=str(
                Path(tmp_batch_path) / "MIT_Authored_Articles_Wiley.csv"
            ),
        )

        # get list of DOIs
        dois = pd.read_csv(
            Path(tmp_batch_path) / "MIT_Authored_Articles_Wiley.csv",
            dtype="str",
            header=None,
        )[0].to_list()
        logger.info(f"Retrieved {len(dois)} DOIs from input file")

        # get list of DOIs for completed item submissions
        skip_list = self._get_ingested_item_ids_from_dynamodb()
        logger.info(f"There are {len(skip_list)} completed Wiley item submissions")

        # check max size to create
        if CONFIG.wiley_max_create_size:
            logger.info(
                "Number of item submissions that can be created is limited to: %s",
                CONFIG.wiley_max_create_size,
            )
        max_create_size = CONFIG.wiley_max_create_size or len(dois)

        # prepare an ItemSubmission for each DOI
        unprocessed_dois = dois
        with concurrent.futures.ThreadPoolExecutor(max_workers=5) as executor:
            while unprocessed_dois and create_summary["created"] < max_create_size:
                # cap chunk size at the remaining number of items to create
                chunk_size = max_create_size - create_summary["created"]
                chunk_dois, unprocessed_dois = (
                    unprocessed_dois[:chunk_size],
                    unprocessed_dois[chunk_size:],
                )

                futures = [
                    executor.submit(
                        self._prepare_item_submission, doi, tmp_batch_path, skip_list
                    )
                    for doi in chunk_dois
                ]

                for future in concurrent.futures.as_completed(futures):
                    create_summary["total"] += 1
                    item_submission = future.result()
                    if item_submission:
                        item_submissions.append(item_submission)
                        if item_submission.status == ItemSubmissionStatus.CREATE_FAILED:
                            create_summary["errors"] += 1
                        elif (
                            item_submission.status == ItemSubmissionStatus.CREATE_SUCCESS
                        ):
                            create_summary["created"] += 1
                        elif (
                            item_submission.status == ItemSubmissionStatus.CREATE_SKIPPED
                        ):
                            create_summary["skipped"] += 1
                    else:
                        # item identifier was in skip_list (record exists in DynamoDB)
                        create_summary["skipped"] += 1

        # sync batch folder in temporary directory to batch folder in DSC S3 bucket
        run_aws_cli_sync(
            source=tmp_batch_path,
            destination=f"s3://{CONFIG.s3_bucket_submission_assets}/{self.batch_path}",
        )

        # clean up temp directory
        tmp_dir.cleanup()

        logger.info(
            f"Created items for batch '{self.batch_id}': {json.dumps(create_summary)}"
        )

        return item_submissions, errors

    def _prepare_item_submission(
        self, doi: str, output_dir: str, skip_list: list[str] | None = None
    ) -> ItemSubmission | None:
        """Prepare an item submission associated with the DOI.

        The method first checks whether the DOI was already submitted:
            - If the DOI is in the skip list, the method returns None.
            - If DSpace already has an item associated with the DOI (see
              _get_item_from_dspace), the method returns an ItemSubmission
              with a status of "create_skipped" and the DSpace handle.
            - If the DSpace search fails, the method returns an ItemSubmission
              with a status of "create_failed".

        Otherwise, the method will attempt to retrieve a PDF from Wiley and
        fetch metadata from Crossref (in that order).
            - If the method fails to retrieve a PDF, the method will
              skip fetching metadata.
            - If the method fails to retrieve the metadata, the downloaded
              PDF will be stored in the batch folder but effectively
              ignored.
        The method returns an ItemSubmission with a status indicating success
        or failure.

        Args:
            doi: The Digital Object Identifier (DOI) for the item submission,
                also used as the item identifier.
            output_dir: Where to save the downloaded submissions assets.
            skip_list: A list of DOIs to skip (i.e., item submissions that
                were already submitted to the submission queue). Defaults to None.

        Returns:
            An ItemSubmission, or None if the DOI is in the skip list.
        """
        if skip_list is None:
            skip_list = []

        if doi in skip_list:
            logger.info(f"Item with item_identifier={doi} already submitted to DSpace")
            return None

        item_submission = ItemSubmission(
            batch_id=self.batch_id,
            item_identifier=doi,
            workflow_name=self.workflow_name,
        )

        # check if item with DOI exists
        try:
            dspace_item = self._get_item_from_dspace(item_submission.item_identifier)
        except exceptions.DSpaceClientSearchError as exception:
            item_submission.status = ItemSubmissionStatus.CREATE_FAILED
            item_submission.status_details = str(exception)
            return item_submission

        if dspace_item and self._verify_item_from_dspace_matches_doi(
            dspace_item, item_submission.item_identifier
        ):
            logger.info(
                f"Found an item in DSpace associated with item_identifier={doi}: {dspace_item.handle}"  # noqa: E501
            )
            item_submission.dspace_handle = dspace_item.handle
            item_submission.status = ItemSubmissionStatus.CREATE_SKIPPED
            item_submission.status_details = (
                f"Item with item_identifier={doi} already submitted to DSpace"
            )
            return item_submission

        # get manuscript from Wiley server
        try:
            self._get_manuscript_from_wiley(
                item_identifier=item_submission.item_identifier,
                output_dir=output_dir,
            )
        except exceptions.ItemBitstreamsNotFoundError as exception:
            item_submission.status = ItemSubmissionStatus.CREATE_FAILED
            item_submission.status_details = str(exception)
            return item_submission

        # get metadata from Crossref
        try:
            self._get_metadata_from_crossref(
                item_identifier=item_submission.item_identifier,
                output_dir=output_dir,
            )
        except exceptions.ItemMetadataNotFoundError as exception:
            item_submission.status = ItemSubmissionStatus.CREATE_FAILED
            item_submission.status_details = str(exception)
            return item_submission

        item_submission.status = ItemSubmissionStatus.CREATE_SUCCESS

        return item_submission

    def _create_tmp_batch_dir(self, tmp_dir: tempfile.TemporaryDirectory) -> str:
        """Create temporary directory for batch preparation."""
        tmp_batch_path = Path(tmp_dir.name) / self.batch_id
        os.makedirs(tmp_batch_path)
        logger.info(f"Created batch folder in temporary directory: {tmp_dir.name}")
        return str(tmp_batch_path)

    def _get_current_wiley_csv_uri(self, batch_location: str) -> str:
        """Get current input CSV file of DOIs from batch.

        NOTE: Currently this method is set to a hardcoded value. This method
        will be updated after discussions with Wiley on upload specifics
        and formatting.
        """
        filename = "MIT_Authored_Articles_Wiley.csv"
        return f"s3://{batch_location}{filename}"

    def _get_ingested_item_ids_from_dynamodb(self) -> list[str]:
        """Get completed Wiley item submissions from DynamoDB.

        Completed Wiley item submissions refer to items
        sent to the submission queue, represented with a status
        of "ingest_success".
        """
        # get item submissions marked as completed from DynamoDB
        item_submissions = list(
            ItemSubmission.get_workflow_submissions(
                workflow_name=self.workflow_name,
                status=ItemSubmissionStatus.INGEST_SUCCESS,
                attributes_to_get=["item_identifier"],
            )
        )

        return [item_submission.item_identifier for item_submission in item_submissions]

    def _get_item_from_dspace(self, item_identifier: str) -> DSpaceItem:
        """Get Item object from DSpace given an item identifier.

        This method expects only a single Item object for a given item identifier
        (if any). If DSpaceClient.search_objects returns None or a list of more than
        one Item objects, this method raises exceptions.DSpaceClientSearchError.
        """
        logger.debug(
            f"Searching DSpace for an item with dc.relation.isversionof=https://doi.org/{item_identifier}"
        )

        dspace_objects = self.dspace_client.search_objects(
            query=f"dc.relation.isversionof:{item_identifier}",
            scope=CONFIG.wiley_collection_uuid,
            dso_type="item",
        )

        if dspace_objects is None:
            raise exceptions.DSpaceClientSearchError(
                f"Failed search for item with dc.relation.isversionof={item_identifier} "
                f"in collection {CONFIG.wiley_collection_uuid}"
            )

        if len(dspace_objects) > 1:
            raise exceptions.DSpaceClientSearchError(
                f"Expecting one item with dc.relation.isversionof={item_identifier} "
                f"in collection {CONFIG.wiley_collection_uuid}; found {len(dspace_objects)} items"  # noqa: E501
            )

        if len(dspace_objects) == 0:
            return None

        return dspace_objects[0]

    @staticmethod
    def _verify_item_from_dspace_matches_doi(dspace_item: DSpaceItem, doi: str) -> bool:
        """Verify that a DSpace item is associated with the DOI.

        The DSpace search may return hits that only partially match the DOI
        (e.g., because the metadata field is tokenized), so this method checks
        the item's dc.relation.isversionof values directly. The DOI is
        considered a match when a complete identifier or recognized DOI URL
        matches, ignoring case and surrounding whitespace.

        Args:
            dspace_item: Item object returned by a DSpace search.
            doi: The DOI to look for in the item's metadata.

        Returns:
            True if the DOI is found in dc.relation.isversionof, otherwise False.
        """
        normalized_doi = doi.strip().casefold()
        accepted_values = {
            normalized_doi,
            f"https://doi.org/{normalized_doi}",
            f"http://doi.org/{normalized_doi}",
            f"https://dx.doi.org/{normalized_doi}",
            f"http://dx.doi.org/{normalized_doi}",
        }
        return any(
            entry.get("value", "").strip().casefold() in accepted_values
            for entry in dspace_item.metadata.get("dc.relation.isversionof", [])
        )

    def _get_manuscript_from_wiley(self, item_identifier: str, output_dir: str) -> str:
        """Download PDF from Wiley.

        PDFs are saved to a folder named with the item identifier,
        using the filename: <item_identifier>.pdf.
        """
        logger.info("Downloading content from Wiley")
        url = f"https://{CONFIG.wiley_bitstream_api_url}{item_identifier}"

        try:
            response = requests.get(url, headers=WILEY_HEADERS, timeout=30)
            response.raise_for_status()
        except requests.exceptions.RequestException as exception:
            logger.exception(f"Failed to retrieve content from {url}")
            raise exceptions.ItemBitstreamsNotFoundError from exception

        content_type = response.headers.get("content-type")
        if not content_type or not content_type.startswith("application/pdf"):
            logger.error(
                f"Expected PDF but retrieved {content_type or 'no content type'} instead"
            )
            raise exceptions.ItemBitstreamsNotFoundError

        # set filepath for bitstream PDF file, creating intermediate directories
        normalized_item_identifier = item_identifier.replace("/", "-")
        filepath = (
            Path(output_dir)
            / normalized_item_identifier
            / f"{normalized_item_identifier}.pdf"
        )
        filepath.parent.mkdir(parents=True, exist_ok=True)

        with open(filepath, "wb") as file:
            file.write(response.content)
            logger.info(f"Saved PDF to {file.name}")

        return str(filepath)

    def _get_metadata_from_crossref(self, item_identifier: str, output_dir: str) -> str:
        """Fetch metadata from Crossref.

        Metadata is saved to a folder named with the item identifier,
        using the filename: <item_identifier>.json.
        """
        logger.info("Fetching metadata from Crossref")
        url = f"https://{CONFIG.wiley_metadata_api_url}{item_identifier}"
        try:
            response = requests.get(
                url, params={"mailto": "dspace-lib@mit.edu"}, timeout=30
            )
            response.raise_for_status()
            response_dict = response.json()
        except requests.exceptions.JSONDecodeError as exception:
            logger.exception("Failed to parse JSON from response")
            raise exceptions.ItemMetadataNotFoundError from exception
        except Exception as exception:
            logger.exception(f"Failed to retrieve metadata from {url}")
            raise exceptions.ItemMetadataNotFoundError from exception

        # access 'message' from response
        try:
            metadata = response_dict["message"]
        except KeyError as exception:
            logger.exception("Response did not contain any metadata")
            raise exceptions.ItemMetadataNotFoundError from exception

        # set filepath for metadata JSON file, creating intermediate directories
        normalized_item_identifier = item_identifier.replace("/", "-")
        filepath = (
            Path(output_dir)
            / normalized_item_identifier
            / f"{normalized_item_identifier}.json"
        )
        filepath.parent.mkdir(parents=True, exist_ok=True)

        with open(filepath, "w") as file:
            json.dump(metadata, file)
            logger.info(f"Saved metadata to {file.name}")

        return str(filepath)

    def _update_batch_id(self, batch_id: str) -> str:
        """Create a new batch ID with a date timestamp.

        This method is only used when creating a batch *without syncing*.
        The updated batch ID is used to distinguish different runs of
        Workflow.create_batch, which can be run as many times as needed
        until a batch is ready for submission.
        """
        return f"{batch_id}-{self.run_date.strftime('%Y%m%dT%H%M%SZ')}"

    def submit_items(self, collection_handle: str | None = None) -> list:
        logger.info(
            f"Submitting messages to the DSS input queue '{CONFIG.sqs_queue_dss_input}' "
            f"for batch '{self.batch_id}'"
        )

        manifest = self._load_batch_manifest()

        items = []
        for item_submission in ItemSubmission.get_batch(self.batch_id):
            self.submission_summary["total"] += 1
            item_submission.last_run_date = self.run_date
            logger.debug(
                f"Preparing submission for item: {item_submission.item_identifier}"
            )

            # validate whether a message should be sent for this item submission
            if not item_submission.ready_to_submit():
                self.submission_summary["skipped"] += 1
                continue
            try:
                # get item metadata
                item_metadata = self._get_transformed_metadata(
                    source_metadata_file=manifest[item_submission.item_identifier][
                        "metadata_file"
                    ],
                )

                # prepare submission assets
                item_submission.prepare_dspace_metadata(
                    item_metadata=item_metadata,
                    s3_bucket=self.s3_bucket,
                    batch_path=self.batch_path,
                )

                # attach bitstreams from manifest
                item_submission.bitstream_s3_uris = manifest[
                    item_submission.item_identifier
                ]["bitstream_files"]

                # attach collection handle
                item_submission.collection_handle = collection_handle

                # send submission message
                response = item_submission.send_submission_message(
                    submission_source=self.workflow_name,
                    output_queue=self.output_queue,
                    submission_system=self.submission_system,
                    collection_handle=item_submission.collection_handle,
                )

                # Record details of the item submission message
                item_data = {
                    "item_identifier": item_submission.item_identifier,
                    "message_id": response["MessageId"],
                }
                items.append(item_data)
                self.submission_summary["submitted"] += 1

                logger.info(f"Sent item submission message: {item_data['message_id']}")

                # Set status in DynamoDB
                item_submission.status = ItemSubmissionStatus.SUBMIT_SUCCESS
                item_submission.status_details = None
                item_submission.submit_attempts += 1
                item_submission.upsert_db()
                self._publish_count_metric(
                    "item_submitted", f"item {item_submission.item_identifier}"
                )

            except Exception as exception:  # noqa: BLE001
                self.submission_summary["errors"] += 1
                item_submission.status = ItemSubmissionStatus.SUBMIT_FAILED
                item_submission.status_details = str(exception)
                item_submission.submit_attempts += 1
                item_submission.upsert_db()
                self._publish_count_metric(
                    "submission_error", f"item {item_submission.item_identifier}"
                )

        logger.info(
            f"Submitted messages to the DSS input queue '{CONFIG.sqs_queue_dss_input}' "
            f"for batch '{self.batch_id}': {json.dumps(self.submission_summary)}"
        )

        return items

    def _load_batch_manifest(self) -> dict:
        """Create a manifest for a batch of item submissions.

        This method "walks" the contents of the created batch in S3.
        The batch folder includes subfolders for each item submission,
        labeled with the item identifier (the DOI but a dash is used
        to separate the prefix and suffix). The method expects the subfolder
        to include one metadata file and at least one bitstream file. The method
        returns  a dictionary where the keys = item identifiers and the value is
        a dict with item submission details:
            - metadata_file: the S3 URI of the source metadata file (.json)
            - bitstream_files: List of S3 URIs to associated bitstreams (.pdf)
        """
        manifest: defaultdict = defaultdict(dict)

        s3_client = S3Client()

        for file in s3_client.files_iter(
            bucket=self.s3_bucket, prefix=f"{self.batch_path}"
        ):
            # in S3, the slash in the item identifier (the DOI) is replaced with a dash
            item_identifier = file.rsplit("/", maxsplit=2)[1].replace("-", "/", 1)

            # add item submission ID to manifest
            if item_identifier not in manifest:
                manifest[item_identifier]

            if file.endswith(".json"):
                manifest[item_identifier]["metadata_file"] = file
            if file.endswith(".pdf"):
                manifest[item_identifier].setdefault("bitstream_files", []).append(file)

        return manifest

    def _get_transformed_metadata(self, source_metadata_file: str) -> dict:
        """Get transformed metadata for an item submission.

        This method expects a filepath to an Alma MARC XML file.
        The contents of the XML file are passed to DigitizedTheses.metadata_transformer
        as bytes. The transformer returns a dictionary with key-value
        pairs of Qualified Dublin Core (QDC) metadata, where the value is a
        list of values for each field entry.

        The method returns a dictionary with the QDC metadata, and
        additional entries for the dc.description.provenance
        and dspace.imported metadata fields.
        """
        with smart_open.open(source_metadata_file, "rb") as file:
            source_metadata = file.read()

        return self.metadata_transformer.transform(source_metadata)
