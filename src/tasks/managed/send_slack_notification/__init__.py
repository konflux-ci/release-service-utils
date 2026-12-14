"""Build and send a Slack notification for a Release via an incoming webhook."""

from . import send_slack_notification  # noqa: F401
from .send_slack_notification import (  # noqa: F401
    ReleaseMetadata,
    build_message,
    build_slack_message,
    build_urls,
    extract_release_metadata,
    main,
    post_slack_webhook,
    run,
)
