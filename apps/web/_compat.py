"""Keep existing releases addressable after the Web App moved packages."""


def preserve_executor_module(executor):
    # The SDK fingerprints both the bound class name and the execute method.
    # Existing runs pin those names from before the move to apps.web.
    module = "examples.web_app." + executor.__module__.rsplit(".", 1)[-1]
    executor.__module__ = module
    executor.execute.__module__ = module
    return executor
