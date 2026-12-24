Development
===========


Requirements
------------

- CPython 3.11+
- Pypy 3.11+

The codebase currently needs to be compatible with Python 3.11.
Note about Pypy: all tests pass but some parts of the deciders might not work; Pypy
support is mostly for activity workers where you need the performance boost.


Running tests
-------------

You can run tests with:

    uv run pytest

`pyproject.toml` sets some environment variables which control the behavior of
simpleflow during tests:

- `SIMPLEFLOW_CLEANUP_PROCESSES`: set to `"yes"` in tests, so tests will clean up child
  processes after each test case. You can change it to an empty string (`""`) in
  `pyproject.toml` if you want to debug things and take care of it yourself.
- `SIMPLEFLOW_ENV`: set to `"test"` in tests, which changes some constants to ease or
  speed up tests.
- `SWF_CONNECTION_RETRIES`: set to `"1"` in tests, which avoids having too many retries
  on the SWF API calls (5 by default in production).
- `SIMPLEFLOW_VCR_RECORD_MODE`: set to `"none"` in tests, which avoids running requests
  against the real SWF endpoints in tests. If you need to update cassettes, see
  `tests/integration/README.md`


Release
-------

To release a new version, [draft a GitHub release](https://github.com/botify-labs/simpleflow/releases/new)
with a new tag on `main`, such as `0.42.0`. The package version comes from the tag, and pushing
the tag runs the "Publish package to PyPI" job of the CI workflow, which publishes through PyPI
trusted publishing once a maintainer has approved it. You need write access to this repository;
ask via an issue if needed.
