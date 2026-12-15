ARG RELF_BASE_IMAGE
FROM $RELF_BASE_IMAGE

ARG RELF_WHEEL
COPY wheelhouse/ /wheels/
RUN /usr/local/bin/python3 -m pip install --disable-pip-version-check --no-index \
    --find-links=/wheels "/wheels/$RELF_WHEEL[claude]" \
    && /usr/local/bin/python3 -m pip check \
    && /usr/local/bin/python3 -c 'from pathlib import Path; from shutil import copy2; import claude_agent_sdk; p = Path("/opt/claude"); p.mkdir(parents=True); copy2(Path(claude_agent_sdk.__file__).parent / "_bundled" / "claude", p / "claude")' \
    && test "$(/opt/claude/claude --version)" = "2.1.332 (Claude Code)" \
    && rm /usr/local/bin/python
COPY claude_offline_backend.py /usr/local/bin/python
RUN chmod 0755 /usr/local/bin/python
