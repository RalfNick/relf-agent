"""Bounded inline images for native Agent prompts and provider requests."""

import base64
import binascii
import json
from dataclasses import dataclass, field

from .errors import ValidationError

MAX_IMAGE_BYTES = 256 * 1024
MAX_IMAGES = 4
_MAX_ENCODED = 4 * ((MAX_IMAGE_BYTES + 2) // 3)
_HEADERS = {"image/png": b"\x89PNG\r\n\x1a\n", "image/jpeg": b"\xff\xd8\xff"}
IMAGE_MEDIA_TYPES = (*_HEADERS, "image/webp")
VISION_TURN_COMMAND = "submit_vision"
MEMBER_VISION_PROTOCOLS = {
    "team": "team_vision_protocol",
    "dynamic": "dynamic_vision_protocol",
}
WORKFLOW_VISION_PROTOCOLS = {
    "sequence": "workflow_vision_protocol",
    "graph": "graph_vision_protocol",
    **MEMBER_VISION_PROTOCOLS,
}
SESSION_WORKFLOW_VISION_PROTOCOL = "session_workflow_vision_protocol"
DEPLOYMENT_SESSION_VISION_PROTOCOL = "deployment_session_vision_protocol"


@dataclass(frozen=True)
class ImagePart:
    """An application-supplied PNG, JPEG or WebP encoded as canonical base64."""

    mime_type: str
    data: str = field(repr=False)
    _size: int = field(init=False, repr=False, compare=False)

    def __post_init__(self):
        if not isinstance(self.mime_type, str) or self.mime_type not in IMAGE_MEDIA_TYPES:
            raise ValidationError("Image input requires a PNG, JPEG or WebP media type")
        if not isinstance(self.data, str) or not 1 <= len(self.data) <= _MAX_ENCODED:
            raise ValidationError("Inline image exceeds the byte limit or is empty")
        try:
            value = base64.b64decode(self.data, validate=True)
        except (ValueError, binascii.Error) as exc:
            raise ValidationError("Inline image requires base64 data") from exc
        if len(value) > MAX_IMAGE_BYTES or base64.b64encode(value).decode("ascii") != self.data:
            raise ValidationError("Inline image exceeds the limit or uses noncanonical base64")
        matches = (
            value.startswith(b"RIFF") and value[8:12] == b"WEBP"
            if self.mime_type == "image/webp"
            else value.startswith(_HEADERS[self.mime_type])
        )
        if not matches:
            raise ValidationError("Inline image does not match its declared media type")
        object.__setattr__(self, "_size", len(value))

    @classmethod
    def from_bytes(cls, value, *, mime_type):
        if not isinstance(value, bytes) or not 1 <= len(value) <= MAX_IMAGE_BYTES:
            raise ValidationError("Inline image bytes are empty or exceed the byte limit")
        return cls(mime_type, base64.b64encode(value).decode("ascii"))

    @classmethod
    def from_dict(cls, value):
        if (
            not isinstance(value, dict)
            or set(value) != {"type", "mime_type", "data"}
            or value["type"] != "image"
        ):
            raise ValidationError("Invalid inline image part")
        return cls(value["mime_type"], value["data"])

    def to_dict(self):
        return {"type": "image", "mime_type": self.mime_type, "data": self.data}


def _limits(images):
    if len(images) > MAX_IMAGES or sum(image._size for image in images) > MAX_IMAGE_BYTES:
        raise ValidationError("Request exceeds the inline image count or aggregate byte limit")


def _validate_vision_text(text):
    if not isinstance(text, str) or not text.strip():
        raise ValidationError("Vision input requires a non-empty text prompt")


@dataclass(frozen=True)
class VisionInput:
    """Current-turn image input for a native Agent."""

    text: str
    images: tuple[ImagePart, ...] = field(repr=False)

    def __post_init__(self):
        _validate_vision_text(self.text)
        if (
            not isinstance(self.images, (list, tuple))
            or not 1 <= len(self.images) <= MAX_IMAGES
            or any(type(image) is not ImagePart for image in self.images)
        ):
            raise ValidationError("Vision input requires one to four inline image parts")
        _limits(self.images)
        object.__setattr__(self, "images", tuple(self.images))

    @classmethod
    def from_parts(cls, text, parts):
        if not isinstance(parts, list) or not 1 <= len(parts) <= MAX_IMAGES:
            raise ValidationError("Vision input requires one to four inline image parts")
        return cls(text, tuple(ImagePart.from_dict(part) for part in parts))

    def message_content(self):
        return [{"type": "text", "text": self.text}, *(image.to_dict() for image in self.images)]


def validate_image_definition(definition):
    """Check the declared image path before accepting an inline input."""
    if definition["kind"] == "bound_definition":
        definition = definition["definition"]
    kind = definition["kind"]
    if kind in MEMBER_VISION_PROTOCOLS:
        if not definition.get("image_members"):
            raise ValidationError(
                "Image orchestration requires explicitly configured image_members"
            )
    elif kind == "graph":
        from .workflow import image_recipients

        if not image_recipients(definition):
            raise ValidationError("Image Graph Workflow requires a node with include_images=True")
    elif kind not in {"agent", "bound_agent", "sequence"}:
        raise ValidationError("Image input requires a supported Agent or orchestration definition")


def turn_input_fields(value):
    from .types import canonical

    if type(value) is VisionInput:
        return {"input": value.text, "vision_images": [image.to_dict() for image in value.images]}
    return {"input": json.loads(canonical(value))}


def turn_input_digest(request):
    from .types import digest

    if "vision_images" not in request:
        return digest(request["input"])
    return digest({"input": request["input"], "vision_images": request["vision_images"]})


def require_image_session_release(kind, manifest):
    session_protocol = (
        DEPLOYMENT_SESSION_VISION_PROTOCOL
        if manifest.get("session_deployment_protocol") == 1
        else SESSION_WORKFLOW_VISION_PROTOCOL
    )
    protocol = WORKFLOW_VISION_PROTOCOLS.get(kind)
    if manifest.get(session_protocol) != 1 or (
        protocol is not None and manifest.get(protocol) != 1
    ):
        raise ValidationError("Image Turn requires a supported Temporal Session release")


def admit_turn_images(request, definition, *, manifest=None):
    validate_image_definition(definition)
    if manifest is not None and (
        definition["kind"] != "agent" or manifest.get("session_deployment_protocol") == 1
    ):
        require_image_session_release(definition["kind"], manifest)
    return turn_input_fields(VisionInput.from_parts(request["input"], request["vision_images"]))


def validate_parts(content):
    if not 1 <= len(content) <= 32:
        raise ValidationError("Image message requires a bounded set of content parts")
    images = []
    for part in content:
        if isinstance(part, dict) and part.get("type") == "text":
            if set(part) != {"type", "text"} or not isinstance(part["text"], str):
                raise ValidationError("Invalid text part of an image message")
        else:
            images.append(ImagePart.from_dict(part))
    if not images:
        raise ValidationError("Image messages require an inline image part")
    _limits(images)
    return images


def validate_message_parts(messages, supported):
    images = []
    for message in messages:
        content = message.get("content")
        if isinstance(content, list):
            if not supported or message.get("role") != "user" or message.get("tool_calls"):
                raise ValidationError(
                    "This adapter supports image parts only on enabled user messages"
                )
            images.extend(validate_parts(content))
            _limits(images)


def text_content(content):
    if isinstance(content, list):
        return " ".join(part["text"] for part in content if part["type"] == "text")
    return content or ""


def data_url(part):
    return f"data:{part['mime_type']};base64,{part['data']}"


def vision_prompt(value):
    from .types import canonical

    return value if isinstance(value, str) else canonical(value)


def prepare_vision_messages(provider, messages, text, images):
    from .model_protocol import ModelCapabilities

    capabilities = getattr(provider, "capabilities", None)
    if not isinstance(capabilities, ModelCapabilities) or capabilities.images is not True:
        raise ValidationError("The selected model Provider has not enabled image input")
    original = VisionInput.from_parts(text, images)
    if len(messages) < 2 or messages[1].get("role") != "user" or messages[1].get("content") != text:
        raise ValidationError(
            "Image input requires preserving the original user prompt during preparation"
        )
    return [messages[0], {**messages[1], "content": original.message_content()}, *messages[2:]]
