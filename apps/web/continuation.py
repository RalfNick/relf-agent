"""Prepare a continuation and project only the newly generated text."""

from relf_agent.types import canonical


def continuation_input(prompt, prefix):
    payload = {
        "action": "continue_reply",
        "instruction": (
            "Continue the answer to the original request directly after the last character "
            "of the saved reply. Output only the missing continuation, with no introduction, "
            "summary, or repeated text. Finish an incomplete word, line, or sentence before "
            "starting the next one. Continue existing list numbering and formatting. "
            "The saved reply may show only the end of a long answer."
        ),
        "request": prompt,
        "existing_reply": prefix[-12_000:],
    }
    # The Agent serializes this object into the user message. Leave room for
    # escaping and the instructions under the default 32,000-character limit.
    while len(canonical(canonical(payload))) > 28_000:
        existing = payload["existing_reply"]
        if len(existing) > 1_000:
            payload["existing_reply"] = existing[-max(1_000, len(existing) // 2) :]
        else:
            payload["request"] = payload["request"][: len(payload["request"]) // 2]
    return payload


def novel_text(prefix, text):
    if not prefix:
        return text
    existing, candidate = prefix.rstrip(), text.lstrip()
    if existing and candidate.startswith(existing):
        return candidate[len(existing) :]
    # A short common word or punctuation mark alone is usually a coincidence.
    for size in range(min(len(existing), len(candidate)), 3, -1):
        if existing.endswith(candidate[:size]):
            return candidate[size:]
    return text


class ContinuationStream:
    def __init__(self, prefix):
        self.prefix = prefix.rstrip()
        self.pending = ""

    def feed(self, text):
        if not self.prefix:
            return text
        self.pending += text
        # While chunks arrive, an occurrence may still grow into a suffix.
        # Once the stream ends only an actual boundary overlap is an echo.
        if self.pending.lstrip() in self.prefix:
            return ""
        return self.finish()

    def finish(self):
        novel = novel_text(self.prefix, self.pending)
        self.prefix = self.pending = ""
        return novel
