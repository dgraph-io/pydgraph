# SPDX-FileCopyrightText: © 2017-2026 Istari Digital, Inc.
# SPDX-License-Identifier: Apache-2.0

"""Various utility functions."""

from __future__ import annotations

from typing import Any

import grpc
import grpc.aio
from google.protobuf.message import DecodeError
from google.rpc import error_details_pb2, status_pb2

from pydgraph import errors
from pydgraph.meta import VERSION

__author__ = "Shailesh Kochhar <shailesh.kochhar@gmail.com>"
__maintainer__ = "Istari Digital, Inc. <dgraph-admin@istaridigital.com>"
__version__ = VERSION
__status__ = "development"


def is_string(string: Any) -> bool:
    """Checks if argument is a string."""
    return isinstance(string, str)


def is_jwt_expired(exception: Exception) -> bool:
    """Returns true if the JWT token in the exception is expired."""
    return "Token is expired" in str(exception)


def is_aborted_error(error: Any) -> bool:
    """Returns true if the error is due to an aborted transaction.

    Uses duck typing to check for gRPC errors, which works with both
    sync (grpc.RpcError) and async (grpc.aio.AioRpcError) error types,
    and is compatible with all grpcio versions.
    """
    # Use duck typing - check if error has code() method (works for all grpc errors)
    if hasattr(error, "code") and callable(error.code):
        status_code = error.code()
        if (
            status_code == grpc.StatusCode.ABORTED
            or status_code == grpc.StatusCode.FAILED_PRECONDITION
        ):
            return True
    return False


def abort_error_message(error: Any) -> str:
    """Returns the server-supplied message from a gRPC error.

    Prefers ``error.details()`` (the status description, which carries the abort
    reason prefix), falling back to ``str(error)``. Used to surface the categorized
    abort reason on AbortedError.
    """
    if hasattr(error, "details") and callable(error.details):
        details = error.details()
        if details:
            return details
    return str(error)


# The trailing-metadata key under which gRPC carries the google.rpc.Status of a call,
# and with it the error details the server attached.
_STATUS_DETAILS_KEY = "grpc-status-details-bin"


def abort_reason(error: Any) -> errors.AbortReason:
    """Returns the abort category of a gRPC error. It looks in two places, in this order.

    1. **Primary:** the server's ``google.rpc.ErrorInfo`` detail
       (:func:`abort_reason_from_error_info`). Its reason is the category itself, so
       nothing is parsed.
    2. **Fallback:** the category prefix on the message
       (:func:`pydgraph.errors.parse_abort_reason`). It is used when the error carries no
       detail, which is the case for a server that predates the detail and for an abort
       the server did not categorize, and when the detail names a reason this client
       does not recognize.

    Returns :attr:`AbortReason.UNKNOWN` when neither names a known category.
    """
    # Primary: the reason the server names in its ErrorInfo detail.
    error_info_reason = abort_reason_from_error_info(error)
    if error_info_reason is not errors.AbortReason.UNKNOWN:
        return error_info_reason

    # Fallback: the category prefix on the message.
    #
    # This is a compatibility feature, not the intended way to read the reason. A future
    # upgrade sends the abort reason across the wire as a typed field
    # (dgraph-io/dgraph#9867), which is a breaking change. This fallback outlives that
    # upgrade for a time, so that a new client still works against a server from before
    # the typed field. It is removed once servers without the typed field are no longer
    # supported. Until then it keeps clients and servers of different versions working
    # together:
    #   - A server older than this client sends no ErrorInfo detail, only the prefix.
    #   - A server newer than this client (servers are often upgraded before clients) may
    #     name a reason in the detail that this client does not recognize, for example a
    #     reason spelled differently. It still sends the prefix, which this client can read.
    # If the prefix names no known category either, the result is UNKNOWN.
    return errors.parse_abort_reason(abort_error_message(error))


def abort_reason_from_error_info(error: Any) -> errors.AbortReason:
    """Primary source of the reason: the server's ``google.rpc.ErrorInfo`` detail.

    A current server attaches an ``ErrorInfo`` to an abort: its ``reason`` is the category
    and its ``domain`` is :data:`pydgraph.errors.ABORT_ERROR_INFO_DOMAIN`.

    Returns :attr:`AbortReason.UNKNOWN` when the error carries no such detail, or carries
    one whose reason this client does not recognize; :func:`abort_reason` then falls back
    to the message. Details of another domain or another kind are ignored, and so is one
    that cannot be decoded.

    Only an ABORTED status is read this way, because that is the only status the server
    attaches the detail to. FAILED_PRECONDITION is also raised as ``AbortedError`` (see
    :func:`is_aborted_error`), and takes its reason from the message.

    Like :func:`is_aborted_error`, this uses duck typing, so it works with both sync
    (grpc.RpcError) and async (grpc.aio.AioRpcError) errors.
    """
    unknown = errors.AbortReason.UNKNOWN
    if not (hasattr(error, "code") and callable(error.code)):
        return unknown
    if error.code() != grpc.StatusCode.ABORTED:
        return unknown
    if not (hasattr(error, "trailing_metadata") and callable(error.trailing_metadata)):
        return unknown
    for key, value in error.trailing_metadata() or ():
        if key != _STATUS_DETAILS_KEY or not isinstance(value, bytes):
            continue
        for error_info in _error_infos(value):
            if error_info.domain != errors.ABORT_ERROR_INFO_DOMAIN:
                continue
            reason = errors.abort_reason_from_category(error_info.reason)
            if reason is not unknown:
                return reason
    return unknown


def _error_infos(status_details: bytes) -> list[error_details_pb2.ErrorInfo]:
    """Returns the ErrorInfo details of a serialized ``google.rpc.Status``, in order.

    A detail of another kind is left out, and so is an ErrorInfo that does not decode:
    one unreadable detail must not hide a readable one after it.
    """
    try:
        status = status_pb2.Status.FromString(status_details)
    except DecodeError:
        return []
    infos = []
    for detail in status.details:
        info = error_details_pb2.ErrorInfo()
        if not detail.Is(info.DESCRIPTOR):
            continue
        try:
            detail.Unpack(info)
        except DecodeError:
            continue
        infos.append(info)
    return infos


def is_retriable_error(error: Exception) -> bool:
    """Returns true if the error is retriable (e.g server is not ready yet)."""
    msg = str(error)
    return "Please retry" in msg or "opIndexing is already running" in msg


def is_connection_error(error: Exception) -> bool:
    """Returns true if the error is caused connection issues."""
    msg = str(error)
    return "Unhealthy connection" in msg or "No connection exists" in msg
