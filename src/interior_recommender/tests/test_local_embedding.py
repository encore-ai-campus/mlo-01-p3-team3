"""Local open_clip embedding: adapter, routing, query text and snapshot re-embedding (fakes only).

The real model is exercised only by ``test_real_model_*`` when LOCAL_EMBEDDING_MODEL_TESTS=1.
"""
import asyncio
import io
import os

import numpy as np
import pytest
from PIL import Image

torch = pytest.importorskip("torch")  # optional local-embedding dependency

from interior_recommender.adapters import router
from interior_recommender.adapters.open_clip import OpenClipAdapter, fit_text, is_local_embedding, parse_model, prepare_image
from interior_recommender.application.direct import GEMINI_QUERY_PREFIX, STYLE_COLORS_V2, embedding_query
from interior_recommender.assets import checksum, read_json, write_json
from interior_recommender.catalog.local_embeddings import plan, reembed
from interior_recommender.config import GEMINI_EMBEDDING, Settings
from interior_recommender.domain.recommendation import ProductIndex


class Tokenizer:
    """Word-count tokenizer: one token per word plus start/end markers."""
    context_length = 8

    def encode(self, text):
        return text.split()

    def __call__(self, texts):
        return torch.tensor([[len(t.split())] for t in texts], dtype=torch.float32)


class Network:
    def encode_image(self, batch):
        return torch.ones((batch.shape[0], 512)) * 2

    def encode_text(self, tokens):
        values = torch.zeros((tokens.shape[0], 512))
        values[:, 0] = tokens[:, 0]
        values[:, 1] = 1
        return values


def fake_loader(model):
    parse_model(model)
    return Network(), lambda image: torch.zeros((3, 4, 4)), Tokenizer()


def png(color="white", size=(8, 6)):
    output = io.BytesIO()
    Image.new("RGB", size, color).save(output, format="PNG")
    return output.getvalue()


def test_model_identifier_selects_local_provider_only_for_embeddings():
    local, gemini = Settings(), Settings(**GEMINI_EMBEDDING)
    assert is_local_embedding(local.embedding_model) and local.dimension == 512
    assert parse_model(local.embedding_model) == ("ViT-B-32", "laion2b_s34b_b79k")
    assert router.provider_for(local, "embed_text") == router.provider_for(local, "embed") == "open_clip"
    assert router.provider_for(local, "direct_context") == "gemini"
    assert router.provider_for(gemini, "embed_text") == "gemini"
    with pytest.raises(ValueError):
        parse_model("open_clip:ViT-B-32")


def test_router_creates_a_later_kind_provider_after_preparing_the_first(monkeypatch):
    created = []

    class Context:
        def __init__(self, settings):
            created.append("gemini")

        async def acall(self, *args):
            return {"payload": {"text": "{}"}}

    class Local(Context):
        def __init__(self, settings):
            created.append("open_clip")

        async def acall(self, *args):
            return {"payload": {"values": [1.0]}}

    monkeypatch.setattr(router, "GeminiAdapter", Context)
    monkeypatch.setattr(router, "OpenClipAdapter", Local)
    adapter = router.ModelAdapter(Settings())
    adapter.prepare_async("direct_context")
    assert asyncio.run(adapter.acall("embed_text", "query", []))["payload"]["values"] == [1.0]
    assert created == ["gemini", "open_clip"]


def test_fit_text_drops_hangul_then_trailing_segments_but_keeps_the_first():
    count = lambda text: len(text.split()) + 2
    used, dropped, tokens = fit_text("CHAIR | wooden chair | 원목 의자 | bright room with large windows", count, 6)
    assert used == "CHAIR | wooden chair"
    assert dropped == ["원목 의자", "bright room with large windows"]
    assert tokens == 6
    used, dropped, tokens = fit_text("CHAIR many words that never fit at all", count, 4)
    assert used == "CHAIR many words that never fit at all" and dropped == [] and tokens > 4


def test_adapter_text_and_image_vectors_are_l2_normalized_and_report_fitting():
    adapter = OpenClipAdapter(Settings(), loader=fake_loader)
    text = adapter.call("embed_text", "SOFA | beige sofa | 베이지 | living room with many plants", [])["payload"]
    assert text["embedded_text"] == "SOFA | beige sofa"
    assert text["dropped_segments"] == ["베이지", "living room with many plants"]
    assert text["truncated"] is False
    assert np.isclose(np.linalg.norm(text["values"]), 1)
    image = adapter.call("embed", "", [png()])["payload"]["values"]
    assert len(image) == 512 and np.isclose(np.linalg.norm(image), 1)
    assert asyncio.run(adapter.acall("embed_text", "SOFA", []))["payload"]["embedded_text"] == "SOFA"
    batch = adapter.embed_batch([png(), png("black")])
    assert batch.shape == (2, 512) and np.allclose(np.linalg.norm(batch, axis=1), 1)
    with pytest.raises(ValueError):
        adapter.call("embed", "", [])
    with pytest.raises(ValueError):
        adapter.call("direct_context", "", [])


def test_images_are_fitted_to_1024_like_the_api_path_before_model_preprocessing():
    large, small = io.BytesIO(), io.BytesIO()
    Image.new("L", (2048, 1000), 128).save(large, format="PNG")
    Image.new("RGB", (550, 400), "white").save(small, format="JPEG")
    fitted = prepare_image(large.getvalue())
    assert (fitted.size, fitted.mode) == ((1024, 500), "RGB")
    assert prepare_image(small.getvalue()).size == (550, 400)
    assert Settings().preprocessing_version == "exif-rgb-fit1024-openclip-default-l2-v1"


def test_adapter_rejects_dimension_that_differs_from_settings():
    adapter = OpenClipAdapter(Settings(dimension=768), loader=fake_loader)
    with pytest.raises(ValueError, match="dimension"):
        adapter.call("embed_text", "SOFA", [])


def test_query_prefix_is_gemini_only_and_style_phrases_are_english():
    assert embedding_query("CHAIR | chair", Settings()) == "CHAIR | chair"
    assert embedding_query("CHAIR | chair", Settings(**GEMINI_EMBEDDING)) == GEMINI_QUERY_PREFIX + "CHAIR | chair"
    for _, phrase in STYLE_COLORS_V2.values():
        assert phrase.isascii()


def snapshot(tmp_path):
    source = tmp_path / "source"
    (source / "images").mkdir(parents=True)
    rows = []
    for n, color in enumerate(("white", "black")):
        data = png(color)
        name = f"images/{n}.png"
        (source / name).write_bytes(data)
        rows.append({"image_id": f"p{n}:img", "product_id": f"p{n}", "name": f"product {n}", "image": name,
                     "image_checksum": checksum(data), "category_code": "CHAIR",
                     "metadata_source": "test fixture"})
    rows.append({**rows[0], "image_id": "p2:img", "product_id": "p2"})  # shared image file
    np.save(source / "vectors.npy", np.eye(3, 768, dtype=np.float32), allow_pickle=False)
    write_json(source / "products.json", {"test_only": True, **GEMINI_EMBEDDING, "products": rows,
               "vectors_file": "vectors.npy", "vectors_checksum": checksum((source / "vectors.npy").read_bytes())})
    write_json(source / "manifest.json", {"contract": "offline-local-demo-v1", "created_at": "2026-10-19T00:00:00+00:00"})
    return source


def test_plan_groups_rows_by_image_and_keeps_every_path_of_identical_content(tmp_path):
    rows = read_json(snapshot(tmp_path) / "products.json")["products"]
    images = plan(rows)
    assert sorted(len(e["rows"]) for e in images.values()) == [1, 2]
    duplicate = plan([rows[0], {**rows[0], "image": "images/other.png"}])
    assert list(duplicate.values()) == [{"images": [rows[0]["image"], "images/other.png"], "rows": [0, 1]}]


def test_reembed_writes_a_loadable_snapshot_once_per_image(tmp_path):
    source = snapshot(tmp_path)
    calls = []

    class Fake:
        def embed_batch(self, images):
            calls.append(len(images))
            vectors = np.zeros((len(images), 512))
            for n, data in enumerate(images):
                vectors[n, 0 if data == (source / "images/0.png").read_bytes() else 1] = 3
            return vectors

        def close(self):
            calls.append("close")

    output = tmp_path / "clip"
    result = reembed(source, output, Settings(), adapter=Fake(), batch_size=1, progress=lambda _: None)
    assert result["unique_images"] == 2 and result["api_calls"] == 0
    assert calls == [1, 1, "close"]
    index = ProductIndex.load(output / "products.json")
    index.validate_settings(Settings())
    assert np.allclose(index.vectors[0], index.vectors[2]) and np.isclose(np.linalg.norm(index.vectors[1]), 1)
    assert read_json(output / "manifest.json")["embedding_model"] == Settings().embedding_model
    assert not (source / "products.json").read_text(encoding="utf-8").count(Settings().embedding_model)
    with pytest.raises(ValueError, match="already exists"):
        reembed(source, output, Settings(), adapter=Fake(), progress=lambda _: None)


def test_reembed_accepts_exported_catalogs_with_duplicate_files_and_no_manifest(tmp_path):
    source = snapshot(tmp_path)
    (source / "manifest.json").unlink()
    data = read_json(source / "products.json")
    (source / "images/2.png").write_bytes((source / "images/0.png").read_bytes())
    data["products"][2]["image"] = "images/2.png"  # same bytes as row 0, own file (catalog.export layout)
    write_json(source / "products.json", data)
    calls = []

    class Fake:
        def embed_batch(self, images):
            calls.append(len(images))
            return np.eye(len(images), 512)

        def close(self):
            pass

    result = reembed(source, tmp_path / "clip", Settings(), adapter=Fake(), progress=lambda _: None)
    assert result["unique_images"] == 2 and calls == [2]
    index = ProductIndex.load(tmp_path / "clip" / "products.json")
    assert np.allclose(index.vectors[0], index.vectors[2])
    assert (tmp_path / "clip" / "images/2.png").is_file()
    assert read_json(tmp_path / "clip" / "manifest.json")["source_contract"] is None


def test_reembed_refuses_api_models_and_cleans_up_failed_runs(tmp_path):
    source = snapshot(tmp_path)
    with pytest.raises(ValueError, match="local open_clip"):
        reembed(source, tmp_path / "gemini", Settings(**GEMINI_EMBEDDING))

    class Broken:
        def embed_batch(self, images):
            raise RuntimeError("model failure")

        def close(self):
            pass

    with pytest.raises(RuntimeError):
        reembed(source, tmp_path / "broken", Settings(), adapter=Broken(), progress=lambda _: None)
    assert not (tmp_path / "broken").exists() and not (tmp_path / "broken.partial").exists()
    leftover = tmp_path / "again.partial"
    (leftover / "keep").mkdir(parents=True)
    with pytest.raises(ValueError, match="partial"):
        reembed(source, tmp_path / "again", Settings(), adapter=Broken(), progress=lambda _: None)
    assert (leftover / "keep").is_dir()


real = pytest.mark.skipif(os.environ.get("LOCAL_EMBEDDING_MODEL_TESTS") != "1",
                          reason="set LOCAL_EMBEDDING_MODEL_TESTS=1 to load the real open_clip model")


@real
def test_real_model_matches_text_and_image_of_the_same_concept():
    adapter = OpenClipAdapter(Settings())
    red = np.array(adapter.call("embed", "", [png("red", (224, 224))])["payload"]["values"])
    texts = [np.array(adapter.call("embed_text", t, [])["payload"]["values"]) for t in ("a red square", "a blue square")]
    assert red @ texts[0] > red @ texts[1]


def test_local_query_puts_style_color_before_room_description_and_drops_the_gemini_prefix(tmp_path):
    from uuid import uuid4
    from interior_recommender.application.direct import DirectDemoAdapter, DirectStudio
    from interior_recommender.tests.test_pipeline import image_bytes
    from interior_recommender.tests.test_recommendation import context
    from interior_recommender.tests.test_web_workflow import wait
    seen = {}

    class Adapter(DirectDemoAdapter):
        def call(self, kind, prompt, images, schema=None):
            seen[kind] = prompt
            if kind == "direct_context":
                return {"payload": {"text": context(search_terms=["wooden chair"],
                                                    room_context="bright room").model_dump_json()}}
            return super().call(kind, prompt, images, schema)

    service = DirectStudio(tmp_path, demo=True, adapter_factory=Adapter)
    owner = str(uuid4())
    try:
        run = service.submit(image_bytes(), None, "의자", [], None, owner, str(uuid4()),
                             project_metadata={"style_policy": "color-first-v2", "style_preferences": ["오크 우드"]})
        service.launch(run, owner, "prepare")
        assert wait(service, run, owner)["status"] == "COMPLETED"
    finally:
        service.pool.shutdown(wait=True)
    query = seen["embed_text"]
    assert not query.startswith(GEMINI_QUERY_PREFIX)
    assert query.startswith("CHAIR | wooden chair | light brown beige color, natural tone | bright room")
