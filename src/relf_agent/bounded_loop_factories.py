"""Explicit pure loop roles, without resources or execution ownership."""

from .bounded_loop import BoundedLoopPolicy
from .errors import ValidationError
from .workflow import _decode_condition, decode_binding

FIELDS = frozenset({"worker", "until", "max_iterations", "version", "initial", "carry"})


def _options(config):
    if type(config) is not dict or set(config) - FIELDS:
        raise ValidationError("Bounded loop configuration contains unsupported fields")
    options = dict(config)
    condition = options.get("until")
    if condition is not None:
        options["until"] = _decode_condition(condition)
    for name in ("initial", "carry"):
        if options.get(name) is not None:
            options[name] = decode_binding(options[name])
    return options


def validate(config):
    BoundedLoopPolicy(**_options(config))


def build(config, context):
    return {"bounded-loop": BoundedLoopPolicy(**_options(config))}


def register_bounded_loop_factories(registry):
    for role in ("planners", "plan_verifiers"):
        registry.register(role, "bounded-loop", build, validator=validate)
