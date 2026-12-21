import json
import logging
import os
from collections.abc import Iterable
from typing import Literal

import sentry_sdk

METRICS_NAMESPACE = "dso"

ALLOWED_METRICS = {
    "item_submitted",  # item submitted to DSS
    "submission_error",  # error during submission to DSS
    "ingested_item",  # item ingested successfully into DSpace
    "ingest_error",  # error during attempted item ingest into DSpace
}


class Config:
    """App configurations loaded from environment variables.

    All workflow-scoped environment variables are considered optional
    from the config context. When defining property methods for
    workflow-scoped env vars, the methods should raise ValueError
    when value is not set.
    """

    REQUIRED_ENV_VARS: Iterable[str] = [
        "WORKSPACE",
        "SENTRY_DSN",
        "ITEM_SUBMISSIONS_TABLE_NAME",
        "S3_BUCKET_SUBMISSION_ASSETS",
        "SOURCE_EMAIL",
        "SQS_QUEUE_DSS_INPUT",
    ]

    OPTIONAL_ENV_VARS: Iterable[str] = [
        "AWS_REGION_NAME",
        "RETRY_THRESHOLD",
        "S3_BUCKET_SYNC_SOURCE",
        "WARNING_ONLY_LOGGERS",
        # dspace credentials
        "DIGCOLL_RW_API_CREDS_JSON",
        "OPENSCHOL_RW_API_CREDS_JSON",
        # digitized-theses
        "DIGITIZED_THESES_COLLECTION_HANDLES",
        "DIGITIZED_THESES_COMMUNITY_UUID",
        "DIGITIZED_THESES_METADATA_API_URL",
        "DIGITIZED_THESES_S3_BUCKET",
        # wiley
        "WILEY_COLLECTION_UUID",
        "WILEY_BITSTREAM_API_URL",
        "WILEY_METADATA_API_URL",
        "WILEY_MAX_CREATE_SIZE",
    ]

    @property
    def workspace(self) -> str:
        return os.getenv("WORKSPACE", "dev")

    @property
    def sentry_dsn(self) -> str:
        return os.getenv("SENTRY_DSN", "None")

    @property
    def aws_region_name(self) -> str:
        return os.getenv("AWS_REGION_NAME", "us-east-1")

    @property
    def item_submissions_table_name(self) -> str:
        value = os.getenv("ITEM_SUBMISSIONS_TABLE_NAME")
        if not value:
            raise ValueError("Env var 'ITEM_SUBMISSIONS_TABLE_NAME' must be defined")
        return value

    @property
    def s3_bucket_submission_assets(self) -> str:
        value = os.getenv("S3_BUCKET_SUBMISSION_ASSETS")
        if not value:
            raise ValueError("Env var 'S3_BUCKET_SUBMISSION_ASSETS' must be defined")
        return value

    @property
    def source_email(self) -> str:
        value = os.getenv("SOURCE_EMAIL")
        if not value:
            raise ValueError("Env var 'SOURCE_EMAIL' must be defined")
        return value

    @property
    def sqs_queue_dss_input(self) -> str:
        value = os.getenv("SQS_QUEUE_DSS_INPUT")
        if not value:
            raise ValueError("Env var 'SQS_QUEUE_DSS_INPUT' must be defined")
        return value

    @property
    def retry_threshold(self) -> int:
        return int(os.getenv("RETRY_THRESHOLD", "20"))

    @property
    def s3_bucket_sync_source(self) -> str | None:
        return os.getenv("S3_BUCKET_SYNC_SOURCE")

    @property
    def warning_only_loggers(self) -> list:
        if _excluded_loggers := os.getenv("WARNING_ONLY_LOGGERS"):
            return _excluded_loggers.split(",")
        return []

    # dspace credentials
    @property
    def digcoll_rw_api_creds_json(self) -> dict:
        value = os.getenv("DIGCOLL_RW_API_CREDS_JSON")
        if not value:
            raise ValueError("Env var 'DIGCOLL_RW_API_CREDS_JSON' must be defined")
        return json.loads(value)

    @property
    def openschol_rw_api_creds_json(self) -> dict:
        value = os.getenv("OPENSCHOL_RW_API_CREDS_JSON")
        if not value:
            raise ValueError("Env var 'OPENSCHOL_RW_API_CREDS_JSON' must be defined")
        return json.loads(value)

    # Workflow-specific env vars
    @property
    def digitized_theses_collection_handles(self) -> dict:
        value = os.getenv("DIGITIZED_THESES_COLLECTION_HANDLES")
        if not value:
            raise ValueError(
                "Env var 'DIGITIZED_THESES_COLLECTION_HANDLES' must be defined"
            )
        return json.loads(value)

    @property
    def digitized_theses_community_uuid(self) -> str:
        value = os.getenv("DIGITIZED_THESES_COMMUNITY_UUID")
        if not value:
            raise ValueError("Env var 'DIGITIZED_THESES_COMMUNITY_UUID' must be defined")
        return value

    @property
    def digitized_theses_metadata_api_url(self) -> str:
        value = os.getenv("DIGITIZED_THESES_METADATA_API_URL")
        if not value:
            raise ValueError(
                "Env var 'DIGITIZED_THESES_METADATA_API_URL' must be defined"
            )
        return value

    @property
    def digitized_theses_s3_bucket(self) -> str:
        value = os.getenv("DIGITIZED_THESES_S3_BUCKET")
        if not value:
            raise ValueError("Env var 'DIGITIZED_THESES_S3_BUCKET' must be defined")
        return value

    @property
    def wiley_collection_uuid(self) -> str:
        value = os.getenv("WILEY_COLLECTION_UUID")
        if not value:
            raise ValueError("Env var 'WILEY_COLLECTION_UUID' must be defined")
        return value

    @property
    def wiley_bitstream_api_url(self) -> str | None:
        value = os.getenv("WILEY_BITSTREAM_API_URL")
        if not value:
            raise ValueError("Env var 'WILEY_BITSTREAM_API_URL' must be defined")
        return value

    @property
    def wiley_metadata_api_url(self) -> str | None:
        value = os.getenv("WILEY_METADATA_API_URL")
        if not value:
            raise ValueError("Env var 'WILEY_METADATA_API_URL' must be defined")
        return value

    @property
    def wiley_max_create_size(self) -> int | None:
        value = os.getenv("WILEY_MAX_CREATE_SIZE")
        if value is None:
            return value
        return int(value)

    def get_dspace_credentials(self, submission_system: Literal["IR-8", "DDC-8"]) -> dict:
        """Get parsed dspace credentials."""
        if submission_system == "IR-8":
            return self.openschol_rw_api_creds_json
        if submission_system == "DDC-8":
            return self.digcoll_rw_api_creds_json

        raise ValueError(
            f"'submission_system' should be one of ['IR-8', 'DDC-8'], got '{submission_system}'"  # noqa: E501
        )

    def check_required_env_vars(self) -> None:
        """Method to raise exception if required env vars not set."""
        missing_vars = [var for var in self.REQUIRED_ENV_VARS if not os.getenv(var)]
        if missing_vars:
            raise RuntimeError(
                f"Missing required environment variables: {', '.join(missing_vars)}"
            )

    def configure_logger(
        self,
        root_logger: logging.Logger,
        *,
        verbose: bool = False,
    ) -> str:
        """Configure application via passed application root logger.

        If verbose=True, third-party libraries can be quite chatty. For convenience, the
        loggers for specified libraries can be set to WARNING level by assigning a
        comma-separated list of logger names to the env var WARNING_ONLY_LOGGERS.
        """
        if verbose:
            root_logger.setLevel(logging.DEBUG)
            log_format = (
                "%(asctime)s %(levelname)s %(name)s.%(funcName)s() "
                "line %(lineno)d: %(message)s"
            )
        else:
            root_logger.setLevel(logging.INFO)
            log_format = "%(asctime)s %(levelname)s %(name)s.%(funcName)s(): %(message)s"

        if self.warning_only_loggers:
            for name in self.warning_only_loggers:
                logging.getLogger(name).setLevel(logging.WARNING)

        if not root_logger.handlers:
            root_logger.addHandler(logging.StreamHandler())
        for handler in root_logger.handlers:
            handler.setFormatter(logging.Formatter(log_format))

        return (
            f"Logger '{root_logger.name}' configured with level="
            f"{logging.getLevelName(root_logger.getEffectiveLevel())}"
        )

    def configure_sentry(self) -> str:
        env = self.workspace
        sentry_dsn = self.sentry_dsn
        if sentry_dsn and sentry_dsn.lower() != "none":
            sentry_sdk.init(sentry_dsn, environment=env)
            return f"Sentry DSN found, exceptions will be sent to Sentry with env={env}"
        return "No Sentry DSN found, exceptions will not be sent to Sentry"


def load_external_config(file_path: str) -> dict:
    """Load a JSON configuration file into dict."""
    with open(file_path, "rb") as config_file:
        return json.load(config_file)
