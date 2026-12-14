"""Opt-in pure fan-out Planner assembly, without resources or scheduling."""

from .errors import ValidationError
from .fan_out_planning import FanOutDAGPlanner, ListFanOutDAGPlanner

FIELDS = frozenset({"worker", "reducer", "items_path", "max_items", "version", "result_format"})


def _planner(config):
    if type(config) is not dict or set(config) - FIELDS:
        raise ValidationError("Fan-out configuration contains unsupported fields")
    options = dict(config)
    result_format = options.pop("result_format", "object")
    if result_format not in ("object", "array"):
        raise ValidationError("Fan-out result_format must be object or array")
    planner = ListFanOutDAGPlanner if result_format == "array" else FanOutDAGPlanner
    return planner(**options)


def validate(config):
    _planner(config)


def build(config, context):
    return {"fan-out": _planner(config)}


def register_fan_out_factory(registry):
    registry.register("planners", "fan-out", build, validator=validate)
