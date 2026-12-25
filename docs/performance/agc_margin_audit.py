"""Audit raw FastForest and XGBoost decisions on one shared candidate tensor."""

import ctypes
import os
from functools import lru_cache

import numpy as np


class MarginAudit:
    def __init__(self, models):
        self.library = ctypes.CDLL(os.environ["AGC_RAW_FOREST_PROBE"])
        float_array = np.ctypeslib.ndpointer(np.float32, flags="C_CONTIGUOUS")
        int_array = np.ctypeslib.ndpointer(np.int64, flags="C_CONTIGUOUS")
        results_array = np.ctypeslib.ndpointer(np.uint64, flags="C_CONTIGUOUS")
        self.library.agc_load_forest.argtypes = [ctypes.c_char_p]
        self.library.agc_load_forest.restype = ctypes.c_void_p
        self.library.agc_free_forest.argtypes = [ctypes.c_void_p]
        self.library.agc_free_forest.restype = None
        self.library.agc_evaluate_forest.argtypes = [
            ctypes.c_void_p, float_array, ctypes.c_size_t, float_array]
        self.library.agc_evaluate_forest.restype = None
        self.library.agc_compare_margins.argtypes = [
            float_array, float_array, ctypes.c_size_t, int_array, ctypes.c_size_t, results_array]
        self.library.agc_compare_margins.restype = ctypes.c_bool
        self.models = {}
        for fold in ("even", "odd"):
            model = self.library.agc_load_forest(os.fsencode(models / f"model_{fold}.txt"))
            if not model:
                raise RuntimeError(f"unable to load FastForest fold {fold}")
            self.models[fold] = model

    def __del__(self):
        for model in getattr(self, "models", {}).values():
            self.library.agc_free_forest(model)

    def evaluate(self, features, reference, sizes, event_ids):
        scores = np.empty_like(reference)
        results = np.zeros(2, dtype=np.uint64)
        if len(reference):
            rows = np.repeat(event_ids, sizes)
            for fold, model in self.models.items():
                selected = (rows % 2) == (1 if fold == "even" else 0)
                data = features[selected]
                margins = np.empty(len(data), dtype=np.float32)
                self.library.agc_evaluate_forest(model, data, len(data), margins)
                scores[selected] = margins
            sizes = np.ascontiguousarray(sizes, dtype=np.int64)
            if not self.library.agc_compare_margins(
                    reference, scores, len(scores), sizes, len(sizes), results):
                raise RuntimeError("invalid candidate counts, shape, or scores in margin audit")
        return {"events": len(sizes), "rows": len(reference),
                "different_margin_bits": int(results[0]), "different_winners": int(results[1])}


@lru_cache(maxsize=8)
def get_margin_audit(models):
    """Load process-local handles after the Coffea processor is deserialized."""
    return MarginAudit(models)
