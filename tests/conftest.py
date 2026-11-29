from __future__ import annotations

# moto only stubs boto3 clients created after its import, and tests.data.constants creates one at import.
import moto  # noqa: F401
