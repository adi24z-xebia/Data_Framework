import pytest

from mdif.config.enums import ErrorCategory as C
from mdif.logging.error_classifier import MdifConfigError, classify, classify_message


@pytest.mark.parametrize("msg,cat", [
    ("com.microsoft.sqlserver.jdbc.SQLServerException: Login failed for user 'x'.", C.AUTH),
    ("Cannot open server 'x' requested by the login. Client with IP address '20.1.2.3' is not allowed to access the server.", C.NETWORK),
    ("The TCP/IP connection to the host mdif.database.windows.net, port 1433 has failed.", C.NETWORK),
    ("java.net.UnknownHostException: mdif-demo-eh.servicebus.windows.net", C.NETWORK),
    ("org.apache.kafka.common.errors.SaslAuthenticationException: Invalid SAS token", C.AUTH),
    ("Invalid object name 'sales.orderz'.", C.SCHEMA),
    ("[TABLE_OR_VIEW_NOT_FOUND] The table or view `x` cannot be found.", C.SCHEMA),
    ("[UNRESOLVED_COLUMN.WITH_SUGGESTION] A column with name `foo` cannot be resolved", C.SCHEMA),
    ("Violation of PRIMARY KEY constraint 'PK_x'. Cannot insert duplicate key", C.DATA_QUALITY),
    ("[DELTA_MULTIPLE_SOURCE_ROW_MATCHING_TARGET_ROW_IN_MERGE] Cannot perform Merge", C.DATA_QUALITY),
    ("java.net.SocketTimeoutException: Read timed out", C.TIMEOUT),
    ("Transaction (Process ID 52) was deadlocked on lock resources", C.TRANSIENT),
    ("HTTP 429 Too Many Requests", C.TRANSIENT),
    ("io.delta.exceptions.ConcurrentAppendException: Files were added", C.TRANSIENT),
    ("HTTP 401 Unauthorized", C.AUTH),
    ("Secret does not exist with scope: mdif_demo and key: x", C.CONFIG),
    ("something odd happened", C.UNKNOWN),
    ("", C.UNKNOWN),
])
def test_classify_message(msg, cat):
    assert classify_message(msg) == cat


def test_classify_exception_walks_cause_chain_and_sets_retryable():
    try:
        try:
            raise OSError("Connection refused")
        except OSError as inner:
            raise RuntimeError("read failed") from inner
    except RuntimeError as exc:
        info = classify(exc)
    assert info.category == C.NETWORK
    assert info.retryable
    assert "caused by OSError: Connection refused" in info.message
    assert info.stack and "RuntimeError" in info.stack


def test_config_and_auth_are_not_retryable():
    assert not classify(MdifConfigError("MdifConfigError: bad row")).retryable
    assert not classify("Login failed").retryable
