"""Pure team selection for the existing managed parent and child Runs."""

from .errors import ValidationError
from .orchestration_types import ChildCall, TeamSelection


class SequentialTeam:
    identity = {"kind": "sequential-team", "version": "1"}

    def select(self, request):
        for member in request.members:
            if member not in request.results:
                return TeamSelection(
                    [
                        ChildCall(
                            member,
                            member,
                            {
                                "task": request.task,
                                "results": request.results,
                            },
                        )
                    ]
                )
        return TeamSelection(done=True, result=request.results[request.members[-1]])


class RouterTeam:
    identity = {"kind": "router-team", "version": "1"}

    def select(self, request):
        field = request.config.get("route_field", "route")
        routes = request.config.get("routes")
        if (
            not isinstance(field, str)
            or not isinstance(routes, dict)
            or not isinstance(request.task, dict)
        ):
            raise ValidationError("Router requires a task object and explicit routes")
        route = request.task.get(field)
        member = routes.get(route) if isinstance(route, str) else None
        if member not in request.members:
            raise ValidationError("Route does not name an allowed team member")
        if member in request.results:
            return TeamSelection(done=True, result=request.results[member])
        return TeamSelection([ChildCall(member, member, request.task)])


class SupervisorTeam:
    identity = {"kind": "supervisor-team", "version": "1"}

    def select(self, request):
        supervisor = request.config.get("supervisor")
        if supervisor not in request.members:
            raise ValidationError("Configure a registered supervisor member")
        workers = [name for name in request.members if name != supervisor]
        missing = [name for name in workers if name not in request.results]
        if missing:
            return TeamSelection([ChildCall(name, name, request.task) for name in missing])
        if supervisor not in request.results:
            return TeamSelection(
                [
                    ChildCall(
                        supervisor,
                        supervisor,
                        {
                            "task": request.task,
                            "results": request.results,
                        },
                    )
                ]
            )
        return TeamSelection(done=True, result=request.results[supervisor])


class ReducerTeam:
    """Collect declared member outputs and pass only their IDs to the reducer."""

    identity = {"kind": "state-reducer-team", "version": "1"}

    @staticmethod
    def _settings(config, members):
        if type(config) is not dict or set(config) != {"sources", "reducer"}:
            raise ValidationError("Reducer Team requires distinct registered sources and reducer")
        sources, reducer = config["sources"], config["reducer"]
        if (
            type(reducer) is not str
            or reducer not in members
            or type(sources) is not list
            or not 1 <= len(sources) <= 64
            or any(type(name) is not str or name not in members for name in sources)
            or len(set(sources)) != len(sources)
            or reducer in sources
        ):
            raise ValidationError("Reducer Team requires distinct registered sources and reducer")
        return sources, reducer

    @classmethod
    def validate_definition(cls, definition):
        sources, reducer = cls._settings(definition["strategy_config"], definition["members"])
        grants = definition.get("state_reducer_members", ())
        if reducer not in grants or any(name in grants for name in sources):
            raise ValidationError(
                "Team state reducer requires a granted reducer and source members"
            )

    def select(self, request):
        from .team_state import team_reducer_call

        sources, reducer = self._settings(request.config, request.members)
        if getattr(request, "state", None) is None:
            raise ValidationError("Reducer Team requires declared shared state")
        if missing := [name for name in sources if name not in request.results]:
            return TeamSelection([ChildCall(name, name, request.task) for name in missing])
        if reducer not in request.results:
            return TeamSelection([team_reducer_call(reducer, reducer, sources=sources)])
        return TeamSelection(done=True, result=request.results[reducer])


class RoundRobinTeam:
    """Take turns in the declared order and consume only adopted business results."""

    identity = {"kind": "round-robin-team", "version": "1"}

    @staticmethod
    def output_schema():
        """Output contract for a member designated to finish the Team early."""
        return {
            "type": "object",
            "properties": {"kind": {"enum": ["continue", "finish"]}, "result": {}},
            "required": ["kind", "result"],
            "additionalProperties": False,
        }

    def select(self, request):
        value = request.to_dict()
        members, config = value["members"], value["config"]
        completed, window = value.get("completed_calls"), value.get("turns")
        limit = value.get("max_steps")
        if (
            not members
            or type(completed) is not list
            or type(window) is not list
            or type(limit) is not int
        ):
            raise ValidationError("Round-robin Team requires max_steps and turn_history")
        finish_members = config.get("finish_members", [])
        if (
            config.keys() - {"finish_members"}
            or type(finish_members) is not list
            or any(type(name) is not str or name not in members for name in finish_members)
            or len(finish_members) != len(set(finish_members))
        ):
            raise ValidationError(
                "Round-robin finish_members must name distinct registered Team members"
            )
        count = len(completed)
        if not 1 <= limit <= 256 or count > limit or bool(window) != bool(completed):
            raise ValidationError("Round-robin Team received invalid completed turns")
        if (
            window
            and [{"id": turn["id"], "member": turn["member"]} for turn in window]
            != completed[-len(window) :]
        ):
            raise ValidationError("Round-robin Team turns must match completed calls")

        latest_finished = False
        for turn in window:
            latest_finished = False
            if turn["member"] in finish_members:
                directive = turn["result"]
                if (
                    type(directive) is not dict
                    or directive.keys() != {"kind", "result"}
                    or directive["kind"] not in ("continue", "finish")
                ):
                    raise ValidationError(
                        "Round-robin finish member must return a continue or finish directive"
                    )
                latest_finished = directive["kind"] == "finish"
                turn["result"] = directive["result"]
        if latest_finished or count == limit:
            return TeamSelection(done=True, result=window[-1]["result"])
        member = members[count % len(members)]
        return TeamSelection(
            [ChildCall(f"turn-{count + 1}", member, {"task": value["task"], "turns": window})]
        )
