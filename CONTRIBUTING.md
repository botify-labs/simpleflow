Contributing guidelines
=======================

In General
----------

- [PEP 8](http://www.python.org/dev/peps/pep-0008/), when sensible.
- Test ruthlessly. Write docs for new features.
- Even more important than Test-Driven Development, **Human-Driven Development**.


In Particular
-------------

**Questions, Feature Requests, Bug Reports, and Feedback**

... should all be reported on the [Github Issue Tracker](https://github.com/botify-labs/simpleflow/issues?state=open).

**Setting Up for Local Development**

1. Fork `simpleflow`_ on Github.
2. Clone your fork::

    $ git clone git@github.com:<your-username>/simpleflow.git

3. Install [uv](https://docs.astral.sh/uv/), then the dependencies, and the git hook that runs the linters:

    ```
    $ cd simpleflow
    $ uv sync --all-extras
    $ uv run prek install
    ```


**Git Branch Structure**

simpleflow used to have a separated `devel` branch but is now using only one,
main branch `main`, that contains what will be released in the next version.
This branch is (hopefully) always stable.

**Pull Requests**

1. Create a new local branch. ::

    $ git checkout -b name-of-feature

2. Commit your changes. Write [good commit messages](http://chris.beams.io/posts/git-commit/).

    $ git commit -m "Detailed commit message"
    $ git push origin name-of-feature

3. Before submitting a pull request, check the following:

   - If the pull request adds functionality, it should be tested and the docs should be updated.
   - The pull request should work on every supported Python version and on PyPy. The CI verifies that it does.

4. Submit a pull request to the `main` branch.

**Running tests**

To run all the tests:

    $ uv run pytest

To run all the linters:

    $ uv run prek run --all-files
