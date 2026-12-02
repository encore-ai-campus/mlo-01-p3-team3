"""Read back only the service rows referenced by one immutable publication."""
from datetime import datetime
from decimal import Decimal
import json

from ..domain.contracts import digest, Invalid

# Tables publication no longer writes. Their records in earlier completion proofs are skipped, so
# those proofs still verify once the rows are truncated (docs/publication-storage-cleanup.md §3.2).
RETIRED = frozenset({'offer_snapshots'})

# Fields other jobs own after publication: the image usage policy job (approvals) and the
# recommendation readiness job. Publication writes only their first value, so the readback
# proof leaves them out (hash_version 2) and their later changes are not a service row change.
# Those jobs must not touch updated_at or any other field, which the proof still covers.
HASH_VERSION = 2
OPERATOR_FIELDS = {
    'products': frozenset({'recommendation_ready'}),
    'assets': frozenset({'usage_policy_json'}),
    'product_images': frozenset({'usage_review_json', 'gold_recommendation_approved', 'gold_review_snapshot_hash'}),
}
# The values publication first wrote (publication.py), which proofs before hash_version 2 hashed.
PUBLISHED_VALUES = {
    'products': dict(recommendation_ready=False),
    'assets': dict(usage_policy_json='{"policy_version":"direct-catalog-1","workflow":"DIRECT_ETL"}'),
    'product_images': dict(usage_review_json='{"review_required":false,"workflow":"DIRECT_ETL"}',
                           gold_recommendation_approved=False, gold_review_snapshot_hash=None),
}


def row_hash(table, value):
    """The proof hash of one service row, without the fields other jobs own."""
    owned = OPERATOR_FIELDS.get(table, ())
    return digest(normalized({k: v for k, v in value.items() if k not in owned}))


def _published_hash(table, value):
    """A proof before hash_version 2 hashed the whole row while it still held the values
    publication wrote; put those back in place of whatever the owning jobs wrote since."""
    restored = dict(value)
    for name, first in PUBLISHED_VALUES.get(table, {}).items():
        if name in restored:
            current = restored[name]
            restored[name] = type(current)(first) if isinstance(first, bool) and isinstance(current, int) else first
    return digest(normalized(restored))


def normalized(value):
    if isinstance(value,datetime):return value.isoformat(timespec='milliseconds')
    if isinstance(value,Decimal):return format(value.normalize(),'f')
    if isinstance(value,dict):
        return {k:normalized(json.loads(v) if k.endswith('_json') and isinstance(v,str) else v) for k,v in value.items()}
    if isinstance(value,(list,tuple)):return [normalized(v) for v in value]
    return value


def service_rows(db, group, key):
    result=[]
    def collect(table, identity):
        value=db.get(table,identity,locking=False)
        if value is None:raise Invalid('SQL_SERVICE_ROW_MISSING')
        result.append(dict(table=table,identity=identity,hash=row_hash(table,value),hash_version=HASH_VERSION))
        return value
    product=collect('products',dict(product_key=group['product_key']))
    collect('pipeline_product_versions',dict(product_key=group['product_key']))
    for image in group['images']:
        collect('assets',dict(bucket=image['bucket'],object_key=image['object_key']))
        collect('product_images',dict(product_id=product['id'],source_code=group['source_code'],
            source_product_id=group['source_product_id'],image_variant=image['image_slot'],
            raw_document_id=image['raw_document_id'],source_version=image['source_version']))
    offers={o['identity']['offer_key'] for o in group['offers']}
    for offer in sorted(offers):collect('offers',dict(offer_key=offer))
    for link in group['links']:
        collect('product_link_observations',dict(product_id=product['id'],link_observation_key=link['link_observation_key'],gold_evaluation_key=key))
    return result


def service_rows_many(db, items):
    """`service_rows` for many published products at once: one read per table (two rounds, the
    second keyed by the product ids the first returns) instead of one per row. Records and
    their order are the same as `service_rows` gives for each product."""
    from ..domain.contracts import canonical

    def fetch(wanted):
        found = {}
        for table, keys in wanted.items():
            unique = list({canonical(k):k for k in keys}.values())
            if hasattr(db,'fetch_many'):
                rows = db.fetch_many(table,unique)
            else:
                rows = {canonical(k):db.get(table,k,locking=False) for k in unique}
            found.update({(table,k):v for k,v in rows.items()})
        return found

    def offers_of(group):
        return {o['identity']['offer_key'] for o in group['offers']}
    first = {}
    for group, _ in items:
        first.setdefault('products',[]).append(dict(product_key=group['product_key']))
        first.setdefault('pipeline_product_versions',[]).append(dict(product_key=group['product_key']))
        for image in group['images']:
            first.setdefault('assets',[]).append(dict(bucket=image['bucket'],object_key=image['object_key']))
        first.setdefault('offers',[]).extend(dict(offer_key=o) for o in offers_of(group))
    rows = fetch(first)

    def row(table, identity):
        value = rows.get((table,canonical(identity)))
        if value is None:raise Invalid('SQL_SERVICE_ROW_MISSING')
        return value
    second, ids = {}, {}
    for group, key in items:
        product = row('products',dict(product_key=group['product_key']))
        ids[group['product_key']] = product['id']
        for image in group['images']:
            second.setdefault('product_images',[]).append(dict(product_id=product['id'],source_code=group['source_code'],
                source_product_id=group['source_product_id'],image_variant=image['image_slot'],
                raw_document_id=image['raw_document_id'],source_version=image['source_version']))
        for link in group['links']:
            second.setdefault('product_link_observations',[]).append(dict(product_id=product['id'],
                link_observation_key=link['link_observation_key'],gold_evaluation_key=key))
    rows.update(fetch(second))
    result = []
    for group, key in items:
        records = []
        def collect(table, identity):
            records.append(dict(table=table,identity=identity,hash=row_hash(table,row(table,identity)),hash_version=HASH_VERSION))
        product_id = ids[group['product_key']]
        collect('products',dict(product_key=group['product_key']))
        collect('pipeline_product_versions',dict(product_key=group['product_key']))
        for image in group['images']:
            collect('assets',dict(bucket=image['bucket'],object_key=image['object_key']))
            collect('product_images',dict(product_id=product_id,source_code=group['source_code'],
                source_product_id=group['source_product_id'],image_variant=image['image_slot'],
                raw_document_id=image['raw_document_id'],source_version=image['source_version']))
        for offer in sorted(offers_of(group)):collect('offers',dict(offer_key=offer))
        for link in group['links']:
            collect('product_link_observations',dict(product_id=product_id,link_observation_key=link['link_observation_key'],gold_evaluation_key=key))
        result.append(records)
    return result


def verify_service(db, records):
    for proof in records:
        if proof['table'] in RETIRED:
            continue
        actual=db.get(proof['table'],proof['identity'],locking=False)
        if actual is None:raise Invalid('SQL_SERVICE_READBACK_CHANGED')
        if proof.get('hash_version')==HASH_VERSION:
            same=row_hash(proof['table'],actual)==proof['hash']
        else:
            same=proof['hash'] in {digest(normalized(actual)),_published_hash(proof['table'],actual)}
        if not same:raise Invalid('SQL_SERVICE_READBACK_CHANGED')
