"""Inline image input over the A2A 0.3 FileWithBytes shape."""

from .errors import ValidationError
from .vision import IMAGE_MEDIA_TYPES, MAX_IMAGES, ImagePart, VisionInput

EXTENSION = "urn:relf:a2a:image-input:v1"


def card_extension(max_request_bytes):
    return {
        "uri": EXTENSION,
        "description": "Inline image files on a new Task",
        "required": False,
        "params": {
            "mimeTypes": list(IMAGE_MEDIA_TYPES),
            "maxImages": MAX_IMAGES,
            "maxRequestBytes": max_request_bytes,
        },
    }


def input_parts(vision):
    return [
        {"kind": "text", "text": vision.text},
        *[
            {"kind": "file", "file": {"mimeType": image.mime_type, "bytes": image.data}}
            for image in vision.images
        ],
    ]


def parse_input(params, message):
    if set(message) != {"kind", "role", "messageId", "parts"} or "metadata" in params:
        raise ValidationError("Image input requires a new Task without metadata")
    parts = message["parts"]
    if not 2 <= len(parts) <= MAX_IMAGES + 1:
        raise ValidationError("Image input requires one prompt and one to four image files")
    prompt = parts[0]
    if type(prompt) is not dict or set(prompt) != {"kind", "text"} or prompt["kind"] != "text":
        raise ValidationError("Image input requires its text prompt first")
    images = []
    for part in parts[1:]:
        if type(part) is not dict or set(part) != {"kind", "file"} or part["kind"] != "file":
            raise ValidationError("Image input requires inline FilePart objects")
        file = part["file"]
        if type(file) is not dict or set(file) != {"mimeType", "bytes"}:
            raise ValidationError("Image file requires its media type and inline bytes")
        images.append(ImagePart(file["mimeType"], file["bytes"]))
    return VisionInput(prompt["text"], images)
