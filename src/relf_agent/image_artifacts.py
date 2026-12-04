"""Resolve scoped image artifacts before submitting an immutable VisionInput."""

import time
from dataclasses import dataclass

from .binding_artifacts import ArtifactView, _reference
from .errors import AuthorizationDenied, NotFound, ValidationError
from .types import Scope, canonical
from .vision import _MAX_ENCODED, MAX_IMAGES, ImagePart, VisionInput, _validate_vision_text

# An ImagePart's only variable-width value is its canonical Base64 data.
_PART_OVERHEAD = len(canonical({"type": "image", "mime_type": "image/jpeg", "data": ""}))


def _check_expiry(references):
    now = time.time()
    if any(ref.expires_at is not None and ref.expires_at <= now for ref in references):
        raise NotFound("Image artifact is expired")


@dataclass(frozen=True)
class ImageArtifacts:
    """Borrow a host-selected Artifact view for reusable image inputs."""

    view: ArtifactView

    def __post_init__(self):
        if type(self.view) is not ArtifactView:
            raise ValidationError("Image artifacts require a host-selected ArtifactView")
        _ = self.view.identity

    async def put(self, image, *, expires_at=None):
        """Store a validated image under its original scoped content reference."""
        if type(image) is not ImagePart:
            raise ValidationError("Image artifacts require an ImagePart")
        view = self.view
        identity = view.identity
        part = ImagePart.from_dict(ImagePart.to_dict(image))
        return await view.put(
            Scope(**identity["scope"]),
            identity["namespace"],
            part.to_dict(),
            expires_at=expires_at,
        )

    async def load(self, text, references):
        """Resolve an ordered set of authorized references to one fixed request."""
        _validate_vision_text(text)
        if type(references) not in (list, tuple) or not 1 <= len(references) <= MAX_IMAGES:
            raise ValidationError("Image input requires one to four artifact references")
        refs = tuple(_reference(reference) for reference in references)
        view = self.view
        identity = view.identity
        scope = Scope(**identity["scope"])
        for ref in refs:
            if (
                (ref.workspace, ref.principal) != (scope.workspace, scope.principal)
                or ref.namespace != identity["namespace"]
                or ref.backend_id != identity["backend_id"]
            ):
                raise AuthorizationDenied("Image artifact is outside the selected resource")
            if ref.byte_length > _MAX_ENCODED + _PART_OVERHEAD:
                raise ValidationError("Image artifact exceeds its byte limit")
        # Splitting a request into separately encoded parts may add up to 4
        # padding bytes per part. VisionInput checks the exact decoded total.
        if sum(ref.byte_length for ref in refs) > _MAX_ENCODED + len(refs) * (_PART_OVERHEAD + 4):
            raise ValidationError("Image artifacts exceed the aggregate byte limit")
        _check_expiry(refs)
        parts = [await view.get(scope, ref, max_bytes=ref.byte_length) for ref in refs]
        _check_expiry(refs)
        return VisionInput.from_parts(text, parts)
