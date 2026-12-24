Simpleflow documentation
========================

This directory hosts simpleflow documentation.


Running for development
-----------------------

Run the commands below in the `docs/` directory, with [uv](https://docs.astral.sh/uv/):
it installs the python libraries they need.

This command launches a live development server that is accessible
on http://localhost:9000/.

    uv run --group doc ./script/run

Note that the server will reload automatically on file changes in
the `docs/` folder, _but_ it won't refresh assets included via the
markdown-include extension (namely the "README.md" section in the
"Intro" page, and the "LICENSE" page).


Deploying
---------

This command builds the full static site and pushes the result
to the `gh-pages` branch on Github, which makes the doc available
at https://botify-labs.github.io/simpleflow/.

    uv run --group doc ./script/deploy

Support for https://simpleflow.readthedocs.io/ may be reintroduced
later.
