"""Local open_clip embedding adapter (infrastructure). No network request is made per call.

The model identifier is ``open_clip:<architecture>/<pretrained tag>`` (for example
``open_clip:ViT-B-32/laion2b_s34b_b79k``). Weights load once per process, lazily and under a lock,
and are shared by every adapter instance. torch/open_clip are optional dependencies
(``requirements-local-embedding.lock.txt``).
"""
import asyncio
import io
import os
import re
import threading

PREFIX = "open_clip:"
SEGMENT_SEPARATOR = " | "
HANGUL = re.compile("[ᄀ-ᇿ㄰-㆏가-힯]")

_models = {}
_guard = threading.Lock()


def is_local_embedding(model):
    return isinstance(model, str) and model.startswith(PREFIX)


def parse_model(model):
    if not is_local_embedding(model):
        raise ValueError("Not a local open_clip embedding model: " + str(model))
    architecture, _, tag = model[len(PREFIX):].partition("/")
    if not architecture or not tag:
        raise ValueError("Local embedding model must be open_clip:<architecture>/<pretrained tag>")
    return architecture, tag


def thread_count():
    """Same default as the worker BLAS policy: RECOMMENDATION_BLAS_THREADS, else 1."""
    value = os.environ.get("AI_EMBEDDING_THREADS") or os.environ.get("RECOMMENDATION_BLAS_THREADS") or "1"
    count = int(value)
    if count < 1:
        raise ValueError("AI_EMBEDDING_THREADS must be a positive integer")
    return count


def load_model(model):
    """Return (model, preprocess, tokenizer) for the identifier, loading it at most once per process."""
    key = parse_model(model)
    with _guard:
        if key not in _models:
            try:
                import open_clip
                import torch
            except ImportError as error:
                raise RuntimeError("Local embedding requires torch and open_clip_torch; install "
                                   "interior_recommender/requirements-local-embedding.lock.txt") from error
            torch.set_num_threads(thread_count())
            network, _, preprocess = open_clip.create_model_and_transforms(key[0], pretrained=key[1])
            network.eval()
            _models[key] = (network, preprocess, open_clip.get_tokenizer(key[0]))
        return _models[key]


def fit_text(text, count_tokens, limit):
    """English-only text encoder input: drop Hangul segments, then trailing segments, until it fits.

    ``count_tokens`` returns the full token count including start/end markers. The first remaining
    segment (category/search terms) is kept even if alone it is too long; the tokenizer then truncates it.
    """
    segments = [s for s in text.split(SEGMENT_SEPARATOR) if s.strip()]
    kept = [s for s in segments if not HANGUL.search(s)] or segments[:1]
    dropped = [s for s in segments if s not in kept]
    while len(kept) > 1 and count_tokens(SEGMENT_SEPARATOR.join(kept)) > limit:
        dropped.append(kept.pop())
    used = SEGMENT_SEPARATOR.join(kept)
    return used, dropped, count_tokens(used)


FIT_SIZE = (1024, 1024)


def prepare_image(data):
    """Same source normalization as the API path (assets.png_bytes resize=True): EXIF, RGB, fit 1024."""
    from PIL import Image, ImageOps
    with Image.open(io.BytesIO(data)) as source:
        image = ImageOps.exif_transpose(source).convert("RGB")
    image.thumbnail(FIT_SIZE, Image.Resampling.LANCZOS)
    return image


class OpenClipAdapter:
    def __init__(self, settings, loader=load_model):
        self.settings = settings
        self.loader = loader

    def close(self):
        pass

    async def aclose(self):
        pass

    def _encode(self, kind, prompt, images):
        import torch
        network, preprocess, tokenizer = self.loader(self.settings.embedding_model)
        with torch.inference_mode():
            if kind == "embed":
                if len(images) != 1:
                    raise ValueError("Embed exactly one image per request")
                vector = network.encode_image(preprocess(prepare_image(images[0])).unsqueeze(0))
                extra = {}
            else:
                limit = int(getattr(tokenizer, "context_length", 77))
                used, dropped, tokens = fit_text(prompt, lambda value: len(tokenizer.encode(value)) + 2, limit)
                vector = network.encode_text(tokenizer([used]))
                extra = {"embedded_text": used, "dropped_segments": dropped, "token_count": tokens,
                         "truncated": tokens > limit}
            vector = vector / vector.norm(dim=-1, keepdim=True)
        values = vector[0].float().tolist()
        if len(values) != self.settings.dimension:
            raise ValueError("Local embedding dimension differs from settings")
        return {"payload": {"values": values, **extra}, "usage_json": {"local_model": self.settings.embedding_model},
                "provider_request_id": None}

    def embed_batch(self, images):
        """Embed several image files in one forward pass (offline catalog preparation)."""
        import torch
        network, preprocess, _ = self.loader(self.settings.embedding_model)
        tensors = [preprocess(prepare_image(data)) for data in images]
        with torch.inference_mode():
            vectors = network.encode_image(torch.stack(tensors))
            vectors = vectors / vectors.norm(dim=-1, keepdim=True)
        if vectors.shape != (len(images), self.settings.dimension):
            raise ValueError("Local embedding dimension differs from settings")
        return vectors.float().numpy()

    def call(self, kind, prompt, images, schema=None):
        if kind not in {"embed", "embed_text"}:
            raise ValueError("Local embedding adapter supports embed and embed_text only")
        return self._encode(kind, prompt, images)

    async def acall(self, kind, prompt, images, schema=None):
        # CPU-bound: keep the worker event loop responsive.
        return await asyncio.to_thread(self.call, kind, prompt, images, schema)
