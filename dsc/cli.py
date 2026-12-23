import datetime as dt
import json
import logging
import os
from time import perf_counter

import click

from dsc.config import Config
from dsc.db.models import ItemSubmissionDB
from dsc.exceptions import BatchCreationFailedError
from dsc.utils.aws.s3 import run_aws_cli_sync
from dsc.workflows.base import Workflow

logger = logging.getLogger(__name__)
CONFIG = Config()


def resolve_email_recipients(
    ctx: click.Context, param: click.Parameter, value: str
) -> str | None:
    """Resolve the email recipients for a workflow.

    If a value is provided via the CLI option, it is returned as is. Otherwise,
    the value is read from the environment variable named
    "<WORKFLOW_NAME>_EMAIL_RECIPIENTS", where the workflow name is uppercased
    and hyphens are replaced with underscores.

    Returns:
        The email recipients string set for the invoked command
        or None if not set.
    """
    if value is not None:
        return value

    # build the env var name for the workflow's email recipients list
    # (e.g., "<WORKFLOW_NAME>_EMAIL_RECIPIENTS")
    workflow_name = ctx.obj["workflow"].workflow_name
    env_var_name = f"{workflow_name.upper().replace('-', '_')}_EMAIL_RECIPIENTS"

    if not os.getenv(env_var_name):
        return None

    try:
        email_recipients = json.loads(os.environ[env_var_name])
    except json.JSONDecodeError as exception:
        raise click.BadParameter(
            f"Environment variable {env_var_name} must contain valid JSON: {exception}",
            ctx=ctx,
            param=param,
        ) from exception

    return email_recipients[ctx.command.name]


@click.group()
@click.pass_context
@click.option(
    "-w",
    "--workflow-name",
    help="The workflow to use for the batch of DSpace submissions",
    required=True,
)
@click.option(
    "-b",
    "--batch-id",
    help="A unique identifier for the workflow run, also used as an S3 prefix for "
    "workflow run files",
    required=True,
)
@click.option(
    "-v", "--verbose", is_flag=True, help="Pass to log at debug level instead of info"
)
def main(
    ctx: click.Context,
    workflow_name: str,
    batch_id: str,
    verbose: bool,  # noqa: FBT001
) -> None:
    """DSC CLI."""
    ctx.ensure_object(dict)
    ctx.obj["start_time"] = perf_counter()
    workflow_class = Workflow.get_workflow(workflow_name)
    workflow = workflow_class(batch_id=batch_id)

    root_logger = logging.getLogger()
    logger.info(CONFIG.configure_logger(root_logger, verbose=verbose))
    logger.info(CONFIG.configure_sentry())
    CONFIG.check_required_env_vars()

    logger.info("Running process")
    ItemSubmissionDB.set_table_name(CONFIG.item_submissions_table_name)

    ctx.obj["workflow"] = workflow


@main.result_callback()
@click.pass_context
def post_main_group_subcommand(
    ctx: click.Context,
    *_args: tuple,
    **_kwargs: dict,
) -> None:
    """Callback for any work to perform after a main sub-command completes."""
    logger.info("Application exiting")
    logger.info(
        "Total time elapsed: %s",
        str(
            dt.timedelta(seconds=perf_counter() - ctx.obj["start_time"]),
        ),
    )


@main.command()
@click.pass_context
@click.option(
    "--sync-data/--no-sync-data", default=False, help=("Invoke 'sync' CLI command")
)
@click.option(
    "--sync-dry-run",
    is_flag=True,
    help=(
        "Display the operations that would be performed using the "
        "sync command without actually running them"
    ),
)
@click.option(
    "-s",
    "--sync-source",
    help=(
        "Source directory formatted as a local filesystem path or "
        "an S3 URI in s3://bucket/prefix form"
    ),
)
@click.option(
    "-d",
    "--sync-destination",
    help=(
        "Destination directory formatted as a local filesystem path or "
        "an S3 URI in s3://bucket/prefix form"
    ),
)
@click.option(
    "-e",
    "--email-recipients",
    callback=resolve_email_recipients,
    help="The recipients of the batch creation results email as a comma-delimited string",
)
def create(
    ctx: click.Context,
    *,
    sync_data: bool = False,
    sync_dry_run: bool = False,
    sync_source: str | None = None,
    sync_destination: str | None = None,
    email_recipients: str | None = None,
) -> None:
    """Create a batch of item submissions."""
    workflow = ctx.obj["workflow"]

    if sync_data:
        try:
            ctx.invoke(
                sync,
                source=sync_source,
                destination=sync_destination,
                dry_run=sync_dry_run,
            )
        except click.exceptions.Exit as exception:
            logger.error(  # noqa: TRY400
                "Failed to sync data, cannot proceed with batch creation"
            )
            ctx.exit(exception.exit_code)

    # init list of batch creation errors
    batch_creation_errors: list = []
    try:
        workflow.create_batch(synced=sync_data)
    except BatchCreationFailedError as exception:
        logger.error("Failed to create batch")  # noqa: TRY400
        batch_creation_errors.extend(exception.errors)

    if email_recipients:
        workflow.send_report(
            step="create",
            email_recipients=email_recipients.split(","),
            errors=batch_creation_errors,
        )


# data sync command
@main.command()
@click.pass_context
@click.option(
    "-s",
    "--source",
    help=(
        "Source directory formatted as a local filesystem path or "
        "an S3 URI in s3://bucket/prefix form"
    ),
)
@click.option(
    "-d",
    "--destination",
    help=(
        "Destination directory formatted as a local filesystem path or "
        "an S3 URI in s3://bucket/prefix form"
    ),
)
@click.option(
    "--dry-run",
    is_flag=True,
    help=(
        "Display the operations that would be performed using the "
        "sync command without actually running them"
    ),
)
def sync(
    ctx: click.Context,
    source: str | None = None,
    destination: str | None = None,
    *,
    dry_run: bool = False,
) -> None:
    """Sync data between two directories using the aws s3 sync command.

    If 'source' and 'destination' are not provided, the method will derive values
    based on the required '--batch-id / -b' and 'workflow-name / -w' options and
    S3 bucket env vars:

        * source: batch path in S3_BUCKET_SYNC_SOURCE

        * destination: batch path in S3_BUCKET_SUBMISSION_ASSETS

    This command accepts both local file system paths and S3 URIs in
    s3://bucket/prefix form. It synchronizes the contents of the source directory
    to the destination directory, and is configured to delete files in the destination
    that are not present in the source exclude files in the dspace_metadata/ directory.

    Although the aws s3 sync command recursively copies files, it ignores
    empty directories from the sync.
    """
    if source and destination:
        logger.info(f"Using provided source={source} and destination={destination}")
    elif CONFIG.s3_bucket_sync_source:
        workflow = ctx.obj["workflow"]
        source = f"s3://{CONFIG.s3_bucket_sync_source}/{workflow.batch_path}"
        destination = f"s3://{CONFIG.s3_bucket_submission_assets}/{workflow.batch_path}"
    else:
        raise click.UsageError(
            "Either provide '--source / -s' and '--destination / -d' "
            "or set the S3_BUCKET_SYNC_SOURCE environment variable"
        )
    try:
        run_aws_cli_sync(
            source, destination, exclude_patterns=["dspace_metadata/*"], dry_run=dry_run
        )
    except RuntimeError as exception:
        raise click.ClickException(str(exception)) from exception


@main.command()
@click.pass_context
@click.option(
    "-c",
    "--collection-handle",
    help="The handle of the DSpace collection to which the batch will be submitted",
)
@click.option(
    "-e",
    "--email-recipients",
    callback=resolve_email_recipients,
    help="The recipients of the submission results email as a comma-delimited string",
)
def submit(
    ctx: click.Context,
    collection_handle: str,
    email_recipients: str | None = None,
) -> None:
    """Queue a batch of item submissions for DSS."""
    workflow = ctx.obj["workflow"]
    workflow.submit_items(collection_handle)

    if email_recipients:
        workflow.send_report(step="submit", email_recipients=email_recipients.split(","))


@main.command()
@click.pass_context
@click.option(
    "-e",
    "--email-recipients",
    callback=resolve_email_recipients,
    help="The recipients of the submission results email as a comma-delimited string",
)
def finalize(ctx: click.Context, email_recipients: str) -> None:
    """Analyze ingest results for a given batch."""
    workflow = ctx.obj["workflow"]
    workflow.finalize_items()
    workflow.send_report(step="finalize", email_recipients=email_recipients.split(","))
