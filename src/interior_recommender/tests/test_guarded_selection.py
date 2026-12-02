"""Return-time guard: drop only stale items and fill from the next candidates (fake verifier, no DB)."""
import numpy as np
import pytest

from interior_recommender.assets import checksum
from interior_recommender.domain.recommendation import (GUARD_ROUNDS, GUARD_WINDOW, ProductIndex,
                                                       RecommendationContext, guarded_selection)
from interior_recommender.tests.test_pipeline import image_bytes


def candidates(*names):
    return [{"image_id": n, "product_id": "p-" + n} for n in names]


class Verifier:
    def __init__(self, stale=(), error=None):
        self.stale, self.error, self.calls = set(stale), error, []

    def __call__(self, items):
        self.calls.append([i["image_id"] for i in items])
        if self.error:
            raise self.error
        return {i["image_id"]: ("CURRENT_CONTENT_CHANGED" if i["image_id"] in self.stale else None) for i in items}


def test_stale_items_are_replaced_by_next_candidates_in_order():
    check = Verifier(stale={"b", "d"})
    chosen, excluded = guarded_selection({"items": candidates(*"abcdefgh")}, 3, check)
    assert [i["image_id"] for i in chosen["items"]] == ["a", "c", "e"]
    assert [e["image_id"] for e in excluded] == ["b", "d"]
    assert excluded[0] == {"group": "items", "product_id": "p-b", "image_id": "b", "reason": "CURRENT_CONTENT_CHANGED"}
    assert len(check.calls) == 1  # the first window already held enough current items


def test_second_round_fills_when_first_window_is_mostly_stale():
    check = Verifier(stale=set("abcde"))
    chosen, _ = guarded_selection({"items": candidates(*"abcdefghijk")}, 3, check)
    assert [i["image_id"] for i in chosen["items"]] == ["f", "g", "h"]
    assert len(check.calls) == 2


def test_all_stale_returns_empty_and_round_trips_are_bounded():
    names = [f"x{n:03d}" for n in range(200)]
    check = Verifier(stale=set(names) | {"u1"})
    chosen, excluded = guarded_selection({"items": candidates(*names), "unverified_items": candidates("u1")}, 6, check)
    assert chosen == {"items": [], "unverified_items": []}
    assert len(check.calls) <= GUARD_ROUNDS
    checked = sum(len(c) for c in check.calls)
    assert checked <= 6 * sum(GUARD_WINDOW) + 1 and len(excluded) == checked


def test_whole_request_failure_from_verifier_propagates():
    with pytest.raises(RuntimeError, match="CURRENT_INDEX_CHANGED"):
        guarded_selection({"items": candidates("a")}, 1, Verifier(error=RuntimeError("CURRENT_INDEX_CHANGED")))


def test_missing_verdict_is_treated_as_stale():
    chosen, excluded = guarded_selection({"items": candidates("a", "b")}, 2, lambda items: {"b": None})
    assert [i["image_id"] for i in chosen["items"]] == ["b"]
    assert excluded[0]["reason"] == "GUARD_RESULT_MISSING"


class FakeGuard:
    def __init__(self, stale=(), error=None):
        self.stale, self.error, self.checked, self.index_checks = set(stale), error, [], 0

    def check(self, bindings):
        if self.error:
            raise self.error
        self.checked.append([b["image_uuid"] for b in bindings])
        return {b["image_uuid"]: ("CURRENT_IMAGE_NOT_ELIGIBLE" if b["image_uuid"] in self.stale else None) for b in bindings}

    def validate_index(self, index_id, manifest_checksum):
        self.index_checks += 1


def server_index(tmp_path, names, guard, products=None):
    image = tmp_path / "image.png"
    image.write_bytes(image_bytes())
    products = products or {}
    rows = [{"image_id": n, "product_id": products.get(n, n), "name": products.get(n, n), "image": str(image), "image_checksum": checksum(image.read_bytes()),
             "category_code": "CHAIR", "metadata_source": "test"} for n in names]
    # Descending similarity so the expected order is the list order.
    vectors = [[1.0, i * 0.01] for i in range(len(names))]
    index = ProductIndex(rows, np.asarray(vectors, dtype=np.float32), model="test", preprocessing="test", version="v1")
    index.server_catalog = {"contract": "c", "index_id": "i", "publication_plan_ids": [], "delta_path": "d", "delta_version": 1,
                            "bindings": {n: {"image_uuid": n, "index_id": "i", "index_manifest_checksum": "0" * 64} for n in names}}
    index.live_guard = guard
    return index


def test_rank_keeps_order_and_records_exclusions(tmp_path):
    guard = FakeGuard(stale={"b"})
    result = server_index(tmp_path, list("abcde"), guard).rank(
        [1, 0], RecommendationContext(decision="ACCEPTED", category_code="CHAIR"), limit=3)
    assert [i["image_id"] for i in result["items"]] == ["a", "c", "d"]
    assert all(i["server_binding"]["image_uuid"] == i["image_id"] for i in result["items"])
    assert result["guard_excluded"]["count"] == 1
    assert result["guard_excluded"]["reasons"] == {"CURRENT_IMAGE_NOT_ELIGIBLE": 1}
    assert len(guard.checked) == 1


def test_rank_fails_whole_request_when_index_changed(tmp_path):
    index = server_index(tmp_path, list("ab"), FakeGuard(error=RuntimeError("CURRENT_INDEX_CHANGED")))
    with pytest.raises(RuntimeError, match="CURRENT_INDEX_CHANGED"):
        index.rank([1, 0], RecommendationContext(decision="ACCEPTED", category_code="CHAIR"))


def test_rank_without_candidates_still_checks_index(tmp_path):
    guard = FakeGuard()
    result = server_index(tmp_path, list("ab"), guard).rank([1, 0], RecommendationContext(decision="ACCEPTED", category_code="SOFA"))
    assert result["items"] == [] and guard.index_checks == 1 and result["guard_excluded"]["count"] == 0


def test_stale_best_image_falls_back_to_the_same_products_next_image():
    items = [{"image_id": "a1", "product_id": "A"}, {"image_id": "b1", "product_id": "B"},
             {"image_id": "a2", "product_id": "A"}, {"image_id": "c1", "product_id": "C"}]
    check = Verifier(stale={"a1"})
    chosen, excluded = guarded_selection({"items": items}, 2, check)
    # a2 is not checked while a1 is pending; after a1 fails, A comes back with its next image.
    assert check.calls[0] == ["a1", "b1", "c1"]
    # The window already filled both slots, so A's alternate is not needed (alternates fill missing slots).
    assert [i["image_id"] for i in chosen["items"]] == ["b1", "c1"]
    assert [e["image_id"] for e in excluded] == ["a1"]
    # Each product at most once.
    assert len({i["product_id"] for i in chosen["items"]}) == len(chosen["items"])


def test_product_with_only_alternate_current_image_is_kept(tmp_path):
    guard = FakeGuard(stale={"a"})
    index = server_index(tmp_path, ["a", "a-alt", "b"], guard, products={"a-alt": "a"})
    result = index.rank([1, 0], RecommendationContext(decision="ACCEPTED", category_code="CHAIR"), limit=2)
    assert [(i["product_id"], i["image_id"]) for i in result["items"]] == [("a", "a-alt"), ("b", "b")]
    assert result["guard_excluded"]["reasons"] == {"CURRENT_IMAGE_NOT_ELIGIBLE": 1}
