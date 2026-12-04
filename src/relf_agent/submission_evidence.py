"""Compact identities for read-only recovery of an accepted submission."""

import re

from .errors import ValidationError
from .types import digest


def submission_digest(value):
    if type(value) is not str or re.fullmatch("[0-9a-f]{64}", value) is None:
        raise ValidationError("Submission evidence requires a SHA-256 digest")
    return value


def submission_binding(value):
    if type(value) is not dict or set(value) != {"authority", "fingerprint"}:
        raise ValidationError("Invalid submission evidence")
    return {key: submission_digest(item) for key, item in value.items()}


def temporal_authority(namespace_id, registry_id, scope):
    return digest(["temporal-command-v1", namespace_id, registry_id, scope])
