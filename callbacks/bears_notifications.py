#############################################################################
# File    : bears_notifications.py
# Author  : WingYeung Ma
# Version : 2026-11-02 - Initial version.
#           2026-12-23 - Messages are [LEVEL]:[SOURCE]:message ;
#                        failure message is [ERROR]:[dag]:[task]:[run]: log=....
# Notes   : BEARS messages for COSIflow.
#
#         - bears_task_failure: generic failure alert. 
#         - send_bears_message: public helper for pipelines to send their
#           own messages in the same [LEVEL]:[SOURCE]:message form.
#
#############################################################################

#############################################################################
# Imports
#############################################################################

from __future__ import annotations

import logging
import os
from typing import Mapping, NamedTuple, Optional
from urllib.parse import urlsplit

#############################################################################
# Globals
#############################################################################

LOGGER = logging.getLogger(__name__)

LEVELS = ("INFO", "WARNING", "ERROR")


class BearsSettings(NamedTuple):
    host: str
    port: int
    client_id: str
    facility: str


#############################################################################
# Public Helper
#############################################################################

# Sends "[LEVEL]:[SOURCE]:message" to BEARS.
# level is INFO, WARNING, or ERROR;
# source is a name such as cosidag_backend.
def send_bears_message(level: str, source: str, message: str) -> None:
    try:
        if level not in LEVELS:
            raise ValueError(f"level must be one of {', '.join(LEVELS)}")

        settings = load_settings()
        if settings is None:
            return

        client_class = load_client_class()
        if client_class is None:
            LOGGER.warning("cosiflow_bears_client_missing")
            return

        text = " ".join(f"[{level}]:[{source}]:{message}".split())
        
        client = client_class(
            host=settings.host,
            port=settings.port,
            client_id=settings.client_id,
            facility=settings.facility,
            source=source,
            reconnect_attempts=3,
        )
        client.one_shot(text)
        
        LOGGER.info("cosiflow_bears_sent source=%s message=%s", source, text)
    except Exception:
        LOGGER.exception("cosiflow_bears_send_failed source=%s", source)


#############################################################################
# Airflow Task Callback
#############################################################################

# Generic failure alert, e.g.
# [Level]:[<dag>]:[<task>]:[<run_id>]: log=<link to the task log in Airflow>
def bears_task_failure(context):
    try:
        ti = context["ti"]
        details = f"[{ti.task_id}]:[{ti.run_id}]:"
        url = urlsplit(str(ti.log_url))
        if url.scheme in ("http", "https") and url.netloc and not url.username and not url.password:
            details += f" log={ti.log_url}"
        send_bears_message("ERROR", ti.dag_id, details)
    except Exception:
        LOGGER.exception("cosiflow_bears_callback_failed")
    return None


#############################################################################
# Configuration
#############################################################################

# Returns settings, None when disabled, or raises ValueError when invalid.
def load_settings(environ: Optional[Mapping[str, str]] = None) -> Optional[BearsSettings]:
    env = os.environ if environ is None else environ
    enabled = env.get("COSI_BEARS_ENABLED", "false").strip().lower()
    if enabled == "false":
        LOGGER.info("BEARS setting is not enabled")
        return None

    required = {}
    for name in ("HOST", "CLIENT_ID", "FACILITY", "PORT"):
        value = env.get(f"COSI_BEARS_{name}", "").strip()
        if not value:
            raise ValueError(f"COSI_BEARS_{name} is required")
        required[name] = value

    return BearsSettings(
        host=required["HOST"],
        port=int(required["PORT"]),
        client_id=required["CLIENT_ID"],
        facility=required["FACILITY"],
    )


#############################################################################
# BEARS Client
#############################################################################

def load_client_class():
    try:
        from bears import BEARSClient
    except ModuleNotFoundError as exc:
        if exc.name != "bears":
            raise
        return None
    return BEARSClient
