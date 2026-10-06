"""Classifies failures so retries only happen where they can help.

Ported from MOHESR dbo.usp_complete_execution (LIKE patterns), extended for Spark error
classes, JDBC drivers (SQL Server, Postgres), Kafka / Event Hubs and HTTP APIs.
Order matters: the first matching rule wins, so specific causes come before generic ones
(an auth failure often also mentions 'connection').
"""

from __future__ import annotations

import re
import traceback
from dataclasses import dataclass

from mdif.config.enums import RETRYABLE_CATEGORIES, ErrorCategory

_RULES: list[tuple[ErrorCategory, str]] = [
    # Auto Loader stops once when it meets new columns, after recording them in its schema;
    # the retry picks the new schema up, so this is TRANSIENT by design.
    (ErrorCategory.TRANSIENT, r"UnknownFieldException|UNKNOWN_FIELD_EXCEPTION"),
    # CONFIG: our own validation and missing secrets fail identically every time
    (ErrorCategory.CONFIG, r"MdifConfigError|project bundle is invalid|validation error for \w+Config"),
    (ErrorCategory.CONFIG, r"Secret does not exist|secret scope .* does not exist|RESOURCE_DOES_NOT_EXIST.*scope"),
    # AUTH
    (ErrorCategory.AUTH, r"Login failed|password authentication failed|Access denied for user"),
    (ErrorCategory.AUTH, r"permission\s*denied|PERMISSION_DENIED|not authori[sz]ed|Unauthorized|\bHTTP\s*40[13]\b|status(?: code)?[=: ]+40[13]\b"),
    (ErrorCategory.AUTH, r"SaslAuthenticationException|Invalid SAS|AuthenticationException|not allowed"),
    (ErrorCategory.AUTH, r"INSUFFICIENT_PERMISSIONS|does not have \w+ (?:privilege|permission)"),
    # SCHEMA
    (ErrorCategory.SCHEMA, r"Invalid object name|Invalid column name|relation \".*\" does not exist|column \".*\" does not exist"),
    (ErrorCategory.SCHEMA, r"TABLE_OR_VIEW_NOT_FOUND|UNRESOLVED_COLUMN|SCHEMA_NOT_FOUND|DELTA_MISSING_COLUMN"),
    (ErrorCategory.SCHEMA, r"DELTA_FAILED_TO_MERGE_FIELDS|schema mismatch|SchemaDriftError|DELTA_METADATA_MISMATCH"),
    (ErrorCategory.SCHEMA, r"UnknownTopicOrPartition|Topic .* not present"),
    (ErrorCategory.SCHEMA, r"does not exist"),
    # DATA_QUALITY (MOHESR category)
    (ErrorCategory.DATA_QUALITY, r"truncat|duplicate\s*key|constraint|overflow|CAST_INVALID_INPUT|DIVIDE_BY_ZERO"),
    (ErrorCategory.DATA_QUALITY, r"DELTA_MULTIPLE_SOURCE_ROW_MATCHING_TARGET_ROW_IN_MERGE|MALFORMED_RECORD|DQThresholdBreached"),
    # TIMEOUT
    (ErrorCategory.TIMEOUT, r"timeout|timed out|SocketTimeoutException|Read timed out|TimeoutError"),
    # NETWORK: egress blocks, DNS, refused ports (Free Edition, Azure SQL firewall)
    (ErrorCategory.NETWORK, r"UnknownHostException|Name or service not known|Temporary failure in name resolution|nodename nor servname"),
    (ErrorCategory.NETWORK, r"Connection refused|No route to host|Network is unreachable|Connection reset|ConnectException"),
    (ErrorCategory.NETWORK, r"TCP/IP connection to the host .* has failed|Client with IP address .* is not allowed"),
    (ErrorCategory.NETWORK, r"\bnetwork\b|transport|SSLHandshakeException|ECONNRESET"),
    # TRANSIENT
    (ErrorCategory.TRANSIENT, r"deadlock|throttl|temporarily unavailable|Too Many Requests|\bHTTP\s*(?:429|50[234])\b|status(?: code)?[=: ]+(?:429|50[234])\b"),
    (ErrorCategory.TRANSIENT, r"ConcurrentAppendException|ConcurrentDeleteReadException|ConcurrentTransactionException|DELTA_CONCURRENT|MetadataChangedException"),
    (ErrorCategory.TRANSIENT, r"connection|ServiceUnavailable|SERVICE_UNAVAILABLE|retry later"),
]

_COMPILED = [(cat, re.compile(pattern, re.IGNORECASE)) for cat, pattern in _RULES]

# Azure SQL rejects unknown client IPs with this exact phrase; we special-case it before the
# AUTH 'not allowed' rule so firewall blocks show up as NETWORK, which is what they are.
_FIREWALL = re.compile(r"Client with IP address .* is not allowed to access the server", re.IGNORECASE)

MAX_MESSAGE_CHARS = 32_000
MAX_STACK_CHARS = 32_000


@dataclass(frozen=True)
class ClassifiedError:
    category: ErrorCategory
    message: str
    stack: str | None
    retryable: bool


def _exception_text(exc: BaseException) -> str:
    parts: list[str] = []
    seen: set[int] = set()
    cur: BaseException | None = exc
    while cur is not None and id(cur) not in seen:
        seen.add(id(cur))
        parts.append(f"{type(cur).__name__}: {cur}")
        cur = cur.__cause__ or cur.__context__
    return " | caused by ".join(parts)


def classify_message(message: str | None) -> ErrorCategory:
    if not message:
        return ErrorCategory.UNKNOWN
    if _FIREWALL.search(message):
        return ErrorCategory.NETWORK
    for category, rx in _COMPILED:
        if rx.search(message):
            return category
    return ErrorCategory.UNKNOWN


def classify(error: BaseException | str | None) -> ClassifiedError:
    if isinstance(error, BaseException):
        message = _exception_text(error)
        stack = "".join(traceback.format_exception(type(error), error, error.__traceback__))
    else:
        message, stack = (error or ""), None
    category = classify_message(message)
    return ClassifiedError(
        category=category,
        message=message[:MAX_MESSAGE_CHARS],
        stack=stack[:MAX_STACK_CHARS] if stack else None,
        retryable=category in RETRYABLE_CATEGORIES,
    )


class MdifConfigError(ValueError):
    """Raised for metadata problems; always classified CONFIG and never retried."""
