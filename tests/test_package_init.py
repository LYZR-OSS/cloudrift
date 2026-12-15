"""The top-level package resolves its names lazily; these must still work."""

import subprocess
import sys

import pytest


def test_subpackages_are_reachable_after_a_bare_import():
    # A fresh interpreter: in this one other tests have imported them already.
    code = (
        "import cloudrift; "
        "cloudrift.core.exceptions.CacheError; "
        "cloudrift.core.exceptions.FunctionError; "
        "cloudrift.identity.get_workload_verifier; "
        "cloudrift.functions.get_functions; "
        "assert cloudrift.get_functions is cloudrift.functions.get_functions"
    )
    subprocess.run([sys.executable, "-c", code], check=True)


def test_unknown_attribute_is_an_attribute_error():
    import cloudrift

    with pytest.raises(AttributeError):
        cloudrift.not_a_subpackage
