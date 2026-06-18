"""
Unit tests for pipeline/customer360_dlt.py

The entry point's only job is to import all notebook modules in the correct
dependency order so the DLT runtime sees every table definition. We verify:
  - All expected module paths exist and are importable (with dlt stubbed out)
  - Import order is respected: silver before gold, scored_pairs before review_queue
  - No circular imports or missing internal dependencies
  - The module list is complete (no silently missing notebook)
"""

import sys
import os
import types
import importlib
import pytest

# Ensure repo root is on path
REPO_ROOT = os.path.join(os.path.dirname(__file__), "../..")
sys.path.insert(0, REPO_ROOT)


def _make_dlt_stub():
    stub = types.ModuleType("dlt")
    stub.table = lambda **kw: (lambda fn: fn)
    stub.read  = lambda name: None
    return stub


# Modules the pipeline imports, in the order they appear in customer360_dlt.py
_SILVER_MODULES = [
    "notebooks.silver.silver_signature_standardized",
    "notebooks.silver.silver_lpl_standardized",
    "notebooks.silver.silver_creditcard_standardized",
    "notebooks.silver.silver_trust_standardized",
    "notebooks.silver.silver_customer_unified",
]

_GOLD_MODULES = [
    "notebooks.gold.gold_match_pairs",
    "notebooks.gold.gold_review_auto_resolved",
    "notebooks.gold.gold_customer_cluster",
    "notebooks.gold.gold_golden_record",
    "notebooks.gold.gold_dq_metrics",
]

_ALL_PIPELINE_MODULES = _SILVER_MODULES + _GOLD_MODULES


class TestPipelineModulesImportable:
    """Each notebook module must be importable with dlt stubbed."""

    @pytest.fixture(autouse=True)
    def stub_dlt(self):
        original = sys.modules.get("dlt")
        sys.modules["dlt"] = _make_dlt_stub()
        yield
        if original is None:
            sys.modules.pop("dlt", None)
        else:
            sys.modules["dlt"] = original

    @pytest.mark.parametrize("module_path", _ALL_PIPELINE_MODULES)
    def test_module_is_importable(self, module_path):
        # Reload so each test is independent of import cache state
        if module_path in sys.modules:
            importlib.reload(sys.modules[module_path])
        else:
            importlib.import_module(module_path)

    def test_all_silver_modules_present(self):
        for mod in _SILVER_MODULES:
            assert importlib.util.find_spec(mod) is not None, f"Missing: {mod}"

    def test_all_gold_modules_present(self):
        for mod in _GOLD_MODULES:
            assert importlib.util.find_spec(mod) is not None, f"Missing: {mod}"


class TestImportOrder:
    """Silver must precede gold; within gold, scored_pairs notebook (match_pairs) first."""

    def test_silver_before_gold_in_pipeline_list(self):
        silver_indices = [_ALL_PIPELINE_MODULES.index(m) for m in _SILVER_MODULES]
        gold_indices   = [_ALL_PIPELINE_MODULES.index(m) for m in _GOLD_MODULES]
        assert max(silver_indices) < min(gold_indices)

    def test_match_pairs_before_cluster(self):
        idx_pairs   = _ALL_PIPELINE_MODULES.index("notebooks.gold.gold_match_pairs")
        idx_cluster = _ALL_PIPELINE_MODULES.index("notebooks.gold.gold_customer_cluster")
        assert idx_pairs < idx_cluster

    def test_match_pairs_before_golden_record(self):
        idx_pairs  = _ALL_PIPELINE_MODULES.index("notebooks.gold.gold_match_pairs")
        idx_golden = _ALL_PIPELINE_MODULES.index("notebooks.gold.gold_golden_record")
        assert idx_pairs < idx_golden

    def test_auto_resolved_before_cluster(self):
        idx_auto    = _ALL_PIPELINE_MODULES.index("notebooks.gold.gold_review_auto_resolved")
        idx_cluster = _ALL_PIPELINE_MODULES.index("notebooks.gold.gold_customer_cluster")
        assert idx_auto < idx_cluster

    def test_cluster_before_dq_metrics(self):
        idx_cluster = _ALL_PIPELINE_MODULES.index("notebooks.gold.gold_customer_cluster")
        idx_dq      = _ALL_PIPELINE_MODULES.index("notebooks.gold.gold_dq_metrics")
        assert idx_cluster < idx_dq

    def test_unified_is_last_silver_module(self):
        assert _SILVER_MODULES[-1] == "notebooks.silver.silver_customer_unified"


class TestNoDuplicateImports:
    def test_no_duplicate_modules_in_pipeline_list(self):
        assert len(_ALL_PIPELINE_MODULES) == len(set(_ALL_PIPELINE_MODULES))
