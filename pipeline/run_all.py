"""Module entry point — invoked by the scoring container.

CMD ["python", "-m", "pipeline.run_all"]

Loads the (informational) tolerances config, runs Stage 1, and writes
``answers.json`` and ``metrics.json`` into /data/output. The Gold-layer
Delta tables are written by ``stage1.run()`` itself.
"""

from __future__ import annotations

import sys
import traceback
from pathlib import Path

import yaml

from . import io as pio
from . import stage1


def _load_tolerances() -> dict:
    """Best-effort load of /data/config/tolerances.yaml; never fails the run."""
    candidates = [
        pio.CONFIG_DIR / "tolerances.yaml",
        Path(__file__).resolve().parent.parent / "config" / "tolerances.yaml",
    ]
    for path in candidates:
        if path.exists():
            try:
                with open(path, "r", encoding="utf-8") as fh:
                    return yaml.safe_load(fh) or {}
            except Exception:
                # Config is informational; ignore parse failures.
                pass
    return {}


def main() -> int:
    print("[reference-stage1] starting pipeline", flush=True)

    try:
        _load_tolerances()  # informational
        result = stage1.run()
    except Exception as exc:  # noqa: BLE001 — top-level safety net
        print(
            f"[reference-stage1] FAILED: {exc}\n{traceback.format_exc()}",
            file=sys.stderr,
            flush=True,
        )
        return 1

    pio.write_json("answers.json", result["answers"])
    pio.write_json("metrics.json", result["metrics"])

    rc = result["metrics"]["row_counts"]
    print(
        f"[reference-stage1] done — customers={rc['customers']} "
        f"accounts={rc['accounts']} transactions={rc['transactions']}",
        flush=True,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
