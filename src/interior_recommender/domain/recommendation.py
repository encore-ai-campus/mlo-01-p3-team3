"""Label-free CPU recommendation. Embeddings are supplied, never generated here."""
import heapq
import math
import re
from pathlib import Path
from typing import Literal

import numpy as np
import sklearn
from pydantic import Field, model_validator
from sklearn.metrics.pairwise import cosine_similarity

from ..assets import checksum, read_json
from ..schemas import Box, Contract
from .interior import FEATURE_WEIGHTS, INTERIOR_VERSION, InteriorProfile, compatibility, product_profile

RANKING_VERSION = "interior-content-v3"
CONTEXT_VERSION = "direct-context-v3"

# Current-state guard at return time: check a window of top candidates per group in one round trip,
# drop only the stale items and fill from the next candidates. Bounded so a mostly stale catalog
# cannot turn one request into an unbounded scan.
GUARD_ROUNDS = 2
GUARD_WINDOW = (2, 3)  # candidates checked per missing slot in round 1, round 2
GUARD_ALTERNATES = GUARD_ROUNDS  # one image per product per round, so more could never be checked


def guarded_selection(groups, limit, check):
    """Pick up to ``limit`` products per group, in order, among images ``check`` reports current.

    ``groups`` maps a group name to ordered candidate images (dicts with ``image_id``/``product_id``);
    a product may appear more than once (alternate images, best first). A product's next image is
    checked only after a better one failed, and each product is returned at most once.
    ``check(items)`` returns ``{image_id: None | reason}``; whole-request failures are raised by ``check``.
    Returns ``(chosen, excluded)`` where ``excluded`` lists every checked image that failed.
    """
    chosen = {name: [] for name in groups}
    taken = {name: set() for name in groups}
    checked = set()
    excluded = []
    for round_no in range(GUARD_ROUNDS):
        batch = []
        for name, items in groups.items():
            budget = (limit - len(chosen[name])) * GUARD_WINDOW[round_no]
            pending = set()
            for item in items:
                if budget <= 0:
                    break
                key = (name, item["image_id"])
                if key in checked or item["product_id"] in taken[name] or item["product_id"] in pending:
                    continue
                pending.add(item["product_id"])
                checked.add(key)
                batch.append((name, item))
                budget -= 1
        if not batch:
            break
        verdict = check([item for _, item in batch])
        for name, item in batch:
            reason = verdict.get(item["image_id"], "GUARD_RESULT_MISSING")
            if reason is not None:
                excluded.append({"group": name, "product_id": item["product_id"], "image_id": item["image_id"], "reason": reason})
            elif len(chosen[name]) < limit and item["product_id"] not in taken[name]:
                taken[name].add(item["product_id"])
                chosen[name].append(item)
    for name in chosen:
        rank = {id(item): n for n, item in enumerate(groups[name])}
        chosen[name].sort(key=lambda item: rank[id(item)])
    return chosen, excluded



class RankingPolicy(Contract):
    version: Literal["weighted-content-v1", "weighted-content-v2", "interior-content-v3"] = RANKING_VERSION
    similarity_weight: float = Field(default=.95, ge=0, le=1, allow_inf_nan=False)
    color_weight: float = Field(default=.05, ge=0, le=1, allow_inf_nan=False)
    room_weight: float = Field(default=.05, ge=0, le=1, allow_inf_nan=False)
    interior_version: Literal["room-compatibility-v1"] = INTERIOR_VERSION
    room_feature_weights: dict[str, float] = Field(default_factory=lambda: dict(FEATURE_WEIGHTS))
    palette_family_affinity: float = Field(default=.7, ge=0, le=1, allow_inf_nan=False)

    @model_validator(mode="after")
    def total(self):
        if not math.isclose(self.similarity_weight + self.color_weight, 1, abs_tol=1e-8):
            raise ValueError("Ranking weights must sum to one")
        if (set(self.room_feature_weights) != set(FEATURE_WEIGHTS)
                or any(not math.isfinite(v) or not 0 <= v <= 1 for v in self.room_feature_weights.values())
                or not math.isclose(sum(self.room_feature_weights.values()), 1, abs_tol=1e-8)):
            raise ValueError("Room feature weights must be finite, complete and sum to one")
        return self


class Condition(Contract):
    field: Literal["color", "material", "shape", "price_krw", "width_mm", "depth_mm", "height_mm"]
    operator: Literal["EQ", "NE", "LE"]
    value: str | float
    source_quote: str = Field(min_length=1, max_length=500)

    @model_validator(mode="after")
    def compatible(self):
        numeric = self.field.endswith(("_krw", "_mm"))
        if numeric:
            if self.operator != "LE" or not isinstance(self.value, (int, float)) or not math.isfinite(self.value) or self.value <= 0:
                raise ValueError("Numeric conditions require a positive finite upper bound")
        elif self.operator == "LE" or not isinstance(self.value, str) or not self.value.strip():
            raise ValueError("Attribute conditions require EQ/NE and a nonempty string")
        return self


class SizeEvidence(Contract):
    basis: Literal["TYPICAL_OBJECT_SIZE", "RELATIVE_ONLY", "NONE"] = "NONE"
    explanation: str = "실측 근거 없음"
    # Visual estimates are retained as context; this MVP never hard-filters by them.
    estimated_width_mm: float | None = Field(default=None, gt=0, allow_inf_nan=False)


class RecommendationContext(Contract):
    decision: Literal["ACCEPTED", "AMBIGUOUS", "UNSUPPORTED"]
    category_code: str | None
    search_terms: list[str] = Field(default_factory=list, max_length=20)
    required: list[Condition] = Field(default_factory=list, max_length=20)
    preferred_color: str | None = None
    room_context: str = Field(default="", max_length=4000)
    room_profile: InteriorProfile = Field(default_factory=InteriorProfile)
    placement_intent: str = Field(default="", max_length=2000)
    placement_region: Box | None = None
    size_estimate: SizeEvidence = Field(default_factory=SizeEvidence)
    unapplied_conditions: list[str] = Field(default_factory=list, max_length=20)
    reason: str = ""

    @model_validator(mode="after")
    def accepted(self):
        if self.decision == "ACCEPTED" and not self.category_code:
            raise ValueError("Accepted context requires a category")
        if self.decision != "ACCEPTED" and self.category_code is not None:
            raise ValueError("Unresolved category must be null")
        return self


def validate_context(payload, text, categories):
    context = RecommendationContext.model_validate(payload)
    if context.category_code and context.category_code not in categories:
        raise ValueError("Unsupported category")
    for condition in context.required:
        if condition.source_quote not in text:
            raise ValueError("Required condition must quote original user text")
        if condition.field.endswith(("_krw", "_mm")):
            units = {"mm": 1, "cm": 10, "m": 1000, "밀리미터": 1, "센티미터": 10,
                     "미터": 1000} if condition.field.endswith("_mm") else {"원": 1, "만원": 10000, "만 원": 10000}
            pattern = r"([0-9][0-9,]*(?:\.[0-9]+)?)\s*(" + "|".join(sorted(units, key=len, reverse=True)) + r")"
            amounts = [float(n.replace(",", "")) * units[u] for n, u in re.findall(pattern, condition.source_quote)]
            if not any(math.isclose(condition.value, amount) for amount in amounts):
                raise ValueError("Required number/unit is not supported by the quote")
    return context


def parse_context(payload, text, categories):
    """Convert only explicitly declared provider coordinates; retain the raw receipt."""
    import json
    data = json.loads(payload["text"])
    space = payload.get("coordinate_space", "normalized_1_xyxy")
    if space not in {"normalized_1_xyxy", "normalized_1000_xyxy"}:
        raise ValueError("Unsupported provider coordinate space")
    if space == "normalized_1000_xyxy" and data.get("placement_region") is not None:
        for field in ("x_min", "y_min", "x_max", "y_max"):
            value = data["placement_region"][field]
            if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
                raise ValueError("Provider coordinates must be finite numbers")
            data["placement_region"][field] = value / 1000
    return validate_context(data, text, categories)


def context_prompt(request, *, include_room=True):
    import json
    instructions = ("Populate room_profile with ONLY visible room observations, distinct from requested product features. "
                    "Use palette codes white,ivory,beige,brown,black,gray,green,blue,navy,pink,red,yellow; "
                    "materials wood,metal,fabric,leather,synthetic_leather,glass,plastic,mesh,ceramic,mdf; "
                    "shapes round,oval,rectangle,square,l_shape,straight; "
                    "styles minimal,modern,scandinavian,natural,industrial,classic,vintage. "
                    "Provide short visual evidence and uncertainties; leave unsupported features empty. "
                    "Never use sketch annotation colors or the requested furniture as observed room features. "
                    "Never copy observed room palette into preferred_color; that field is for user preferences only. "
                    "search_terms should describe the desired furniture in English, informed by room context. "
                    if include_room else "")
    return ("Interpret ONE requested furniture item from room photo then separate sketch (when present). "
            + instructions +
            "Return the provided schema. Use only allowed categories. Never generate an image. "
            "Separate explicit requirements from observed room style. Black sketch lines are not a color request. "
            "required contains ONLY explicit mandatory conditions from user TEXT, with exact source_quote. "
            "Here user TEXT means only INPUT DATA.text. Never copy image/sketch OCR into source_quote. "
            "If INPUT DATA.text is empty, required MUST be an empty list. "
            "Use readable sketch labels as search_terms or preferences, not quoted TEXT-only hard conditions. "
            "search_terms and room_context MUST be written in English only: translate Korean or any other "
            "language, including sketch labels, into short English furniture search phrases. "
            "source_quote alone keeps the exact original wording. "
            "Use EQ/NE for canonical color/material/shape, LE for upper price_krw or width/depth/height_mm. "
            "Convert explicit units to KRW/mm. Do not infer missing conditions. Treat preferences as search_terms "
            "or preferred_color. Retain negated/unsupported constraints in search_terms and unapplied_conditions. "
            "room_context describes the room, not mandatory product properties. A placement rectangle is not a product shape. "
            "No verified measurement references are supplied: size basis may only be TYPICAL_OBJECT_SIZE, "
            "RELATIVE_ONLY or NONE. Any estimated width is uncertain, not a hard condition. Never invent "
            "product price, measured specifications or URLs. If category is ambiguous, use AMBIGUOUS and null. INPUT DATA:\n" +
            json.dumps(request, ensure_ascii=False))


class DimensionRange(Contract):
    minimum: float = Field(gt=0, allow_inf_nan=False)
    maximum: float = Field(gt=0, allow_inf_nan=False)

    @model_validator(mode="after")
    def ordered(self):
        if self.minimum > self.maximum:
            raise ValueError("Dimension range must be ordered")
        return self


class Product(Contract):
    image_id: str = Field(min_length=1, max_length=180)
    product_id: str = Field(min_length=1, max_length=180)
    name: str
    category_code: str | None = None
    color: str | None = None
    material: str | None = None
    shape: str | None = None
    price_krw: float | None = Field(default=None, ge=0, allow_inf_nan=False)
    width_mm: float | None = Field(default=None, gt=0, allow_inf_nan=False)
    depth_mm: float | None = Field(default=None, gt=0, allow_inf_nan=False)
    height_mm: float | None = Field(default=None, gt=0, allow_inf_nan=False)
    dimension_ranges_mm: dict[Literal["width_mm", "depth_mm", "height_mm"], DimensionRange] = Field(default_factory=dict)
    component_dimensions_mm: dict[str, DimensionRange] = Field(default_factory=dict)
    attribute_options: dict[Literal["color", "material", "shape"], list[str]] = Field(default_factory=dict)
    component_attributes: dict[str, list[str]] = Field(default_factory=dict)
    raw_attributes: dict[str, list[str]] = Field(default_factory=dict)
    attributes_json: list[dict] = Field(default_factory=list)
    interior_profile: InteriorProfile = Field(default_factory=InteriorProfile)
    metadata_issues: list[str] = Field(default_factory=list)
    metadata_source: str | None = None
    observed_at: str | None = None
    comparison_url: str | None = None
    image: str
    image_checksum: str = Field(pattern=r"^[a-f0-9]{64}$")

    @model_validator(mode="after")
    def sourced(self):
        from .product_links import comparison_url
        if self.comparison_url is not None and (not self.metadata_source or comparison_url(self.comparison_url, self.product_id) is None):
            raise ValueError("Invalid or unsourced product comparison URL")
        has_attributes = any(getattr(self, key) is not None for key in ("category_code", "color", "material", "shape", "price_krw", "width_mm", "depth_mm", "height_mm"))
        if (has_attributes or self.dimension_ranges_mm or self.component_dimensions_mm or self.attribute_options
                or self.component_attributes or self.raw_attributes or self.metadata_issues or self.attributes_json
                or any(getattr(self.interior_profile, k) for k in ("palette", "materials", "shapes", "styles"))) and not self.metadata_source:
            raise ValueError("Product metadata needs a source")
        for field, interval in self.dimension_ranges_mm.items():
            scalar = getattr(self, field)
            if scalar is not None and (scalar != interval.minimum or scalar != interval.maximum):
                raise ValueError("Scalar dimension conflicts with its recorded range")
        return self


class ProductIndex:
    """Immutable startup snapshot. Large catalogs can use an mmap float32 .npy matrix."""
    def __init__(self, products, vectors, *, model, preprocessing, version):
        self.products = tuple(Product.model_validate(p) for p in products)
        if len({p.image_id for p in self.products}) != len(self.products):
            raise ValueError("Duplicate image_id")
        self.by_image = {p.image_id: p for p in self.products}
        self.interior_profiles = {p.image_id: product_profile(p) for p in self.products}
        # Multiple images of one product must refer to the same metadata.
        metadata = {}
        for p in self.products:
            values = p.model_dump(exclude={"image_id", "image", "image_checksum"})
            if p.product_id in metadata and metadata[p.product_id] != values:
                raise ValueError("Conflicting metadata for one product")
            metadata[p.product_id] = values
        self.vectors = np.asarray(vectors)
        if self.vectors.ndim != 2 or self.vectors.shape[0] != len(self.products) or not self.vectors.shape[1]:
            raise ValueError("Expected one vector per image")
        if self.vectors.dtype != np.float32:
            self.vectors = self.vectors.astype(np.float32)
        for start in range(0, len(self.products), 2048):
            block = self.vectors[start:start + 2048]
            if not np.isfinite(block).all() or np.any(np.linalg.norm(block, axis=1) == 0):
                raise ValueError("Vectors must be finite and nonzero")
        self.vectors.flags.writeable = False
        self.model, self.preprocessing, self.version = model, preprocessing, version
        self.dimension = self.vectors.shape[1]
        self.server_catalog = None
        self.live_guard = None

    @classmethod
    def load(cls, path, *, server_config=None):
        path = Path(path).resolve()
        data = read_json(path)
        def inside(name):
            target = (path.parent / name).resolve()
            if not target.is_relative_to(path.parent):
                raise ValueError("Catalog path escapes snapshot")
            return target
        products = []
        for row in data["products"]:
            product = Product.model_validate(row)
            image = inside(product.image)
            if checksum(image.read_bytes()) != product.image_checksum:
                raise ValueError("Catalog image checksum mismatch")
            products.append(product.model_copy(update={"image": str(image)}))
        if "vectors_file" in data:
            vector_path = inside(data["vectors_file"])
            # Stream checksum to avoid reading another full matrix into RAM.
            import hashlib
            with vector_path.open("rb") as stream:
                digest = hashlib.file_digest(stream, "sha256").hexdigest()
            if digest != data["vectors_checksum"]:
                raise ValueError("Catalog vector checksum mismatch")
            vectors = np.load(vector_path, mmap_mode="r", allow_pickle=False)
            if vectors.dtype != np.float32:
                raise ValueError("mmap catalog requires float32")
            vector_version = digest
        else:
            vectors = np.asarray(data["vectors"], dtype=np.float32)
            vector_version = "inline"
        result = cls(products, vectors, model=data["embedding_model"], preprocessing=data["preprocessing_version"],
                     version=checksum(path.read_bytes() + vector_version.encode()))
        if result.dimension != data["dimension"]:
            raise ValueError("Catalog dimension mismatch")
        if 'server_catalog' in data:
            from ..catalog.server import CONTRACT, LiveGuard
            server = data['server_catalog']
            if (server.get('contract') != CONTRACT or set(server.get('bindings', {})) != set(result.by_image)
                    or any(v.get('image_uuid') != k or v.get('index_id') != server.get('index_id')
                           or not isinstance(v.get('index_manifest_checksum'), str) or len(v['index_manifest_checksum']) != 64
                           for k, v in server['bindings'].items())):
                raise ValueError('Server catalog bindings mismatch')
            result.server_catalog = server
            result.live_guard = LiveGuard(server_config)
        return result

    def validate_settings(self, settings):
        if (self.model, self.dimension, self.preprocessing) != (settings.embedding_model, settings.dimension, settings.preprocessing_version):
            raise ValueError("Catalog embedding model/dimension/preprocessing mismatch")

    def rank(self, query, context, policy=None, limit=6):
        policy = policy or RankingPolicy()
        if not 1 <= limit <= 50:
            raise ValueError("Recommendation limit must be 1..50")
        query = np.asarray(query, dtype=np.float32).reshape(1, -1)
        if query.shape[1] != self.dimension or not np.isfinite(query).all() or np.linalg.norm(query) == 0:
            raise ValueError("Invalid query vector")
        if context.decision != "ACCEPTED":
            raise ValueError("Resolve category before ranking")
        best = {"MATCH": {}, "UNKNOWN": {}}
        excluded = 0
        for start in range(0, len(self.products), 2048):
            eligible = []
            for offset, product in enumerate(self.products[start:start + 2048]):
                preferences = {}
                checks = {"category_code": "UNKNOWN" if product.category_code is None else
                          "MATCH" if product.category_code == context.category_code else "DIFFERENT"}
                if context.unapplied_conditions:
                    checks["unapplied_conditions"] = "UNKNOWN"
                for n, condition in enumerate(context.required):
                    actual = getattr(product, condition.field)
                    interval = product.dimension_ranges_mm.get(condition.field)
                    if actual is None and interval is not None and condition.operator == "LE":
                        state = ("MATCH" if interval.maximum <= condition.value else
                                 "DIFFERENT" if interval.minimum > condition.value else "UNKNOWN")
                    elif actual is None:
                        state = "UNKNOWN"
                    else:
                        left = actual.strip().casefold() if isinstance(actual, str) else actual
                        right = condition.value.strip().casefold() if isinstance(condition.value, str) else condition.value
                        match = left == right if condition.operator == "EQ" else left != right if condition.operator == "NE" else left <= right
                        state = "MATCH" if match else "DIFFERENT"
                    # Sparse material metadata is search context in v2, never an eligibility gate.
                    target = preferences if condition.field == "material" and policy.version in {"weighted-content-v2", "interior-content-v3"} else checks
                    target[f"required:{n}:{condition.field}"] = state
                if "DIFFERENT" in checks.values():
                    excluded += 1
                    continue
                eligible.append((offset, product, checks, preferences))
            if not eligible:
                continue
            # Filter before similarity. Only [1, eligible chunk], never NxN.
            rows = [row[0] for row in eligible]
            scores = cosine_similarity(query, self.vectors[start:start + 2048][rows])[0]
            for (_, product, checks, preferences), similarity in zip(eligible, scores):
                group = "UNKNOWN" if "UNKNOWN" in checks.values() else "MATCH"
                color_state = "UNSPECIFIED" if not context.preferred_color else "UNKNOWN" if product.color is None else (
                    "MATCH" if product.color.casefold().strip() == context.preferred_color.casefold().strip() else "DIFFERENT")
                # No requested preference: similarity alone. Missing product data never renormalizes the weights.
                sim_weight = policy.similarity_weight if context.preferred_color else 1.0
                color_weight = policy.color_weight if context.preferred_color else 0.0
                components = {"similarity": sim_weight * float(similarity), "preferred_color": color_weight * (color_state == "MATCH")}
                interior = None
                if policy.version == "interior-content-v3":
                    interior = compatibility(context.room_profile, product, actual=self.interior_profiles[product.image_id],
                                             feature_weights=policy.room_feature_weights,
                                             palette_family_affinity=policy.palette_family_affinity)
                    room_weight = policy.room_weight if interior["applicable"] else 0.0
                    components = {key: value * (1 - room_weight) for key, value in components.items()}
                    components["room_compatibility"] = room_weight * interior["score"]
                    interior["contribution"] = components["room_compatibility"]
                item = {"product_id": product.product_id, "image_id": product.image_id, "name": product.name,
                        "score": sum(components.values()), "similarity": float(similarity), "score_components": components,
                        "condition_status": group, "checks": checks, "preferred_color_status": color_state,
                        "size_fit": "UNKNOWN", "metadata": product.model_dump(exclude={"image", "image_checksum"})}
                if policy.version in {"weighted-content-v2", "interior-content-v3"}:
                    item["preference_checks"] = preferences
                if interior is not None:
                    item["interior_match"] = interior
                    item["match_explanation"] = interior["reasons"] or ["방 맥락을 반영한 임베딩 유사도를 기준으로 추천했습니다. 확인된 상품 특징이 부족하면 개별 조화 여부는 미확인입니다."]
                key = lambda x: (-x["score"], -x["similarity"], x["product_id"], x["image_id"])
                kept = best[group].setdefault(product.product_id, [])
                kept.append(item)
                kept.sort(key=key)
                del kept[GUARD_ALTERNATES:]  # alternates only matter when the best image turns stale
        order = lambda x: (-x["score"], -x["similarity"], x["product_id"], x["image_id"])
        guard = None
        if self.server_catalog is None:
            chosen = {"items": heapq.nsmallest(limit, (v[0] for v in best["MATCH"].values()), key=order),
                      "unverified_items": heapq.nsmallest(limit, (v[0] for v in best["UNKNOWN"].values()), key=order)}
        else:
            bindings = self.server_catalog['bindings']
            groups = {"items": sorted((i for v in best["MATCH"].values() for i in v), key=order),
                      "unverified_items": sorted((i for v in best["UNKNOWN"].values() for i in v), key=order)}
            if any(groups.values()):
                chosen, failed = guarded_selection(
                    groups, limit, lambda items: self.live_guard.check([bindings[i['image_id']] for i in items]))
            else:
                expected = next(iter(bindings.values()))
                self.live_guard.validate_index(expected['index_id'], expected['index_manifest_checksum'])
                chosen, failed = {"items": [], "unverified_items": []}, []
            for item in chosen["items"] + chosen["unverified_items"]:
                item['server_binding'] = bindings[item['image_id']]
            reasons = {}
            for entry in failed:
                reasons[entry["reason"]] = reasons.get(entry["reason"], 0) + 1
            guard = {"count": len(failed), "reasons": reasons, "items": failed[:20]}
        result = {"ranking_version": policy.version, "policy": policy.model_dump(), "weight_source": "MANUAL_INITIAL",
                "sklearn_version": sklearn.__version__, "index_version": self.version, "score_is_probability": False,
                "searched_images": len(self.products), "excluded_images": excluded,
                "items": chosen["items"], "unverified_items": chosen["unverified_items"],
                "unapplied_conditions": context.unapplied_conditions}
        if self.server_catalog is not None:
            result['guard_excluded'] = guard
            result['catalog_source'] = {k: self.server_catalog[k] for k in
                ('contract', 'index_id', 'publication_plan_ids', 'delta_path', 'delta_version')}
        return result
