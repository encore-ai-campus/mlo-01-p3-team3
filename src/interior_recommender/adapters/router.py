from .cloudflare import CloudflareAdapter
from .gemini import GeminiAdapter
from .open_clip import OpenClipAdapter, is_local_embedding


def provider_for(settings, kind):
    if kind == "generate":
        return settings.image_provider
    if kind in {"embed", "embed_text"} and is_local_embedding(settings.embedding_model):
        return "open_clip"
    return "gemini"


GEMINI_QUERY_PREFIX = "task: search result | query: "


def embedding_query(query_text, settings):
    """Gemini keeps its task prefix; open_clip receives the segments, fitted by the adapter."""
    return query_text if is_local_embedding(settings.embedding_model) else GEMINI_QUERY_PREFIX + query_text


def factory(provider):
    # Resolved at call time so tests can replace a provider class on this module.
    return {"cloudflare": CloudflareAdapter, "gemini": GeminiAdapter, "open_clip": OpenClipAdapter}[provider]


class ModelAdapter:
    """Instantiate each provider only when its own operation is requested."""
    def __init__(self, settings):
        self.settings = settings
        self.providers = {}

    def _provider(self, kind):
        provider = provider_for(self.settings, kind)
        if provider not in self.providers:
            self.providers[provider] = factory(provider)(self.settings)
        return self.providers[provider]

    def call(self, kind, prompt, images, schema=None):
        return self._provider(kind).call(kind, prompt, images, schema)

    def close(self):
        for adapter in self.providers.values():
            adapter.close()

    def prepare_async(self, kind="direct_context"):
        # Called in the shared synchronous pool before entering the event loop.
        self._provider(kind)

    async def acall(self, kind, prompt, images, schema=None):
        if kind not in {"direct_context", "embed_text", "generate"}:
            raise ValueError("Unsupported asynchronous recommendation operation")
        # The worker prepares the first kind only; a later kind may need another (cheap, lazy) provider.
        return await self._provider(kind).acall(kind, prompt, images, schema)

    async def aclose(self):
        for adapter in self.providers.values():
            if hasattr(adapter, "aclose"):
                await adapter.aclose()
