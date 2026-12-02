"""Image usage policy job: apply the bulk image usage decision to published product images.

Publication writes the usage JSON only when it first creates an `assets` or `product_images` row
(publication.py), and a completed plan is never published again, so the decision is applied here,
apart from publication (docs/design/14-product-image-usage.md, feature/#45 2a5939d).

- Only Danawa product images: the decision names that source and no other.
- Updated: rows still holding publication's first value, or an earlier bulk approval
  (review_mode=BULK_POLICY, decision=APPROVED) that differs from the current decision.
- Kept: every other value, in particular review_mode=OPERATOR and decision REVOKED/REJECTED.
- Revocation is inherited: an asset with a REVOKED/REJECTED decision on itself or on any of its
  image links gets no new approval, on the asset or on any link (a new source version included),
  and an earlier bulk approval on it or on its other links returns to publication's first value.
  Once the withdrawal is lifted, a later run approves again.
- Only the usage JSON column changes; updated_at and every other field stay, because the
  publication readback proof still covers them (adapters/sql_audit.py OPERATOR_FIELDS).
- Writes go per batch of assets in one transaction that locks the assets and all their links and
  decides again on the locked values, so a withdrawal an operator commits meanwhile is either seen
  or waits for it; UPDATEs are compare-and-set and transactions small (row binlog, MySQL01 tmpdir)."""
import json
import re

from ..domain.contracts import canonical, Invalid

POLICY_VERSION = 'product-image-usage-2026-11-04'
SCOPES = ('RECOMMENDATION', 'EMBEDDING')
VALID_FROM = '2026-11-04T00:00:00+09:00'
EVIDENCE_PATH = 'docs/design/14-product-image-usage.md'
SOURCE_CODE = 'danawa'
# Publication's first values (publication.py); sql_audit.PUBLISHED_VALUES hashes the same ones.
ASSET_PLACEHOLDER = dict(workflow='DIRECT_ETL', policy_version='direct-catalog-1')
IMAGE_PLACEHOLDER = dict(workflow='DIRECT_ETL', review_required=False)
WITHDRAWN = frozenset({'REVOKED', 'REJECTED'})
BATCH = 500
# The evidence names the decision document at a commit: path@<commit hash>#결정.
EVIDENCE = re.compile(re.escape(EVIDENCE_PATH) + r'@[0-9a-f]{7,40}#결정')
COLUMNS = {'assets': 'usage_policy_json', 'product_images': 'usage_review_json'}
FIRST = {'assets': ASSET_PLACEHOLDER, 'product_images': IMAGE_PLACEHOLDER}


def decision(evidence_ref):
    if not isinstance(evidence_ref, str) or not EVIDENCE.fullmatch(evidence_ref):
        raise Invalid('IMAGE_USAGE_EVIDENCE_INVALID')
    return dict(workflow='DIRECT_ETL', review_mode='BULK_POLICY', policy_version=POLICY_VERSION,
                scopes=list(SCOPES), decision='APPROVED', evidence_ref=evidence_ref, valid_from=VALID_FROM)


def _parsed(value):
    if value is None:
        return None
    if isinstance(value, (bytes, str)):
        try:
            return json.loads(value)
        except ValueError:
            return None
    return value


def _decision(value):
    # A decision that is not a string is malformed: it matches nothing, and the row is left alone.
    found = value.get('decision')
    return found if isinstance(found, str) else None


def withdrawn(value):
    value = _parsed(value)
    return isinstance(value, dict) and _decision(value) in WITHDRAWN


def bulk_approved(value):
    value = _parsed(value)
    return isinstance(value, dict) and value.get('review_mode') == 'BULK_POLICY' and _decision(value) == 'APPROVED'


def replaceable(value, placeholder, target):
    """True when the bulk decision may overwrite this value."""
    value = _parsed(value)
    if not isinstance(value, dict) or value == target:
        return False
    return value == placeholder or bulk_approved(value)


def plan(assets, images, target, sourced=None):
    """assets: {id: usage_policy_json}; images: [(id, asset_id, usage_review_json)], links of those
    assets; sourced: the link ids this job may write (the source's), all when None.
    Returns ({'approve'|'withdraw': {table: {current value: [ids]}}}, report)."""
    blocked = {i for i, value in assets.items() if withdrawn(value)}
    blocked |= {asset for _, asset, value in images if asset in assets and withdrawn(value)}
    changes = {action: {'assets': {}, 'product_images': {}} for action in ('approve', 'withdraw')}
    report = dict(assets=len(assets), product_images=0, blocked_assets=len(blocked),
                  assets_to_approve=0, images_to_approve=0, assets_to_withdraw=0, images_to_withdraw=0,
                  assets_kept=0, images_kept=0, assets_current=0, images_current=0)

    def sort(table, row_id, value, placeholder, kind, open_):
        parsed = _parsed(value)
        if not open_:
            if bulk_approved(value):
                changes['withdraw'][table].setdefault(canonical(parsed), []).append(row_id)
                report[kind + '_to_withdraw'] += 1
            else:
                report[kind + '_kept'] += 1
        elif parsed == target:
            report[kind + '_current'] += 1
        elif replaceable(value, placeholder, target):
            changes['approve'][table].setdefault(canonical(parsed), []).append(row_id)
            report[kind + '_to_approve'] += 1
        else:
            report[kind + '_kept'] += 1
    for row_id, value in sorted(assets.items()):
        sort('assets', row_id, value, ASSET_PLACEHOLDER, 'assets', row_id not in blocked)
    for row_id, asset, value in sorted(images):
        if asset not in assets or (sourced is not None and row_id not in sourced):
            continue
        report['product_images'] += 1
        sort('product_images', row_id, value, IMAGE_PLACEHOLDER, 'images', asset not in blocked)
    return changes, report


def read(db):
    """Pre-scan: the source's product image links (by the link's own source, so another
    source's link on the same product is not approved), their product image assets, and every
    other link of those assets (any source), whose withdrawals count too. Returns (assets, links,
    the source's link ids)."""
    rows = db.all('SELECT pi.id AS id, pi.asset_id AS asset_id, pi.usage_review_json AS review '
                  'FROM product_images pi WHERE pi.source_code = %s', (SOURCE_CODE,))
    sourced = {r['id'] for r in rows}
    links = {r['id']: (r['id'], r['asset_id'], r['review']) for r in rows}
    wanted = sorted({r['asset_id'] for r in rows})
    assets = {}
    for start in range(0, len(wanted), BATCH):
        part = wanted[start:start + BATCH]
        marks = ','.join(['%s'] * len(part))
        found = db.all('SELECT id, usage_policy_json AS policy FROM assets WHERE kind = %s AND id IN (' + marks + ')',
                       ('PRODUCT_IMAGE', *part))
        assets.update({r['id']: r['policy'] for r in found})
        for r in db.all('SELECT id, asset_id, usage_review_json AS review FROM product_images WHERE asset_id IN ('
                        + marks + ')', tuple(part)):
            links.setdefault(r['id'], (r['id'], r['asset_id'], r['review']))
    return assets, [link for link in links.values() if link[1] in assets], sourced


def _locked(db, ids):
    """Inside the transaction: the assets and every link of them (any source), locked and read as
    committed now. An operator's withdrawal on any of them waits for this transaction or is seen."""
    marks = ','.join(['%s'] * len(ids))
    assets = {r['id']: r['policy'] for r in db.all(
        'SELECT id, usage_policy_json AS policy FROM assets WHERE kind = %s AND id IN (' + marks + ') FOR UPDATE',
        ('PRODUCT_IMAGE', *ids))}
    images = [(r['id'], r['asset_id'], r['review']) for r in db.all(
        'SELECT id, asset_id, usage_review_json AS review FROM product_images WHERE asset_id IN (' + marks + ') FOR UPDATE',
        tuple(ids))]
    return assets, images


def apply(db, candidates, sourced, target):
    """Per BATCH assets, one transaction: lock, decide again on the locked values, and write only
    the usage JSON column with compare-and-set UPDATEs."""
    written = dict(assets_written=0, images_written=0, assets_withdrawn=0, images_withdrawn=0)
    values = {'approve': {t: canonical(target) for t in COLUMNS},
              'withdraw': {t: canonical(FIRST[t]) for t in COLUMNS}}
    counters = {'approve': ('assets_written', 'images_written'), 'withdraw': ('assets_withdrawn', 'images_withdrawn')}
    for start in range(0, len(candidates), BATCH):
        part = candidates[start:start + BATCH]
        with db.transaction():
            assets, images = _locked(db, part)
            changes, _ = plan(assets, images, target, sourced)
            for action in ('approve', 'withdraw'):
                for table, counter in zip(('assets', 'product_images'), counters[action]):
                    column = COLUMNS[table]
                    for current, ids in sorted(changes[action][table].items()):
                        written[counter] += db.execute(
                            'UPDATE ' + table + ' SET ' + column + ' = CAST(%s AS JSON) WHERE ' + column
                            + ' = CAST(%s AS JSON) AND id IN (' + ','.join(['%s'] * len(ids)) + ')',
                            (values[action][table], current, *ids))
    return written


def run(db, evidence_ref, *, write=False):
    """Plan from a pre-scan; with write, apply per asset batch under row locks."""
    target = decision(evidence_ref)
    assets, images, sourced = read(db)
    changes, report = plan(assets, images, target, sourced)
    report.update(policy_version=POLICY_VERSION, evidence_ref=evidence_ref, source_code=SOURCE_CODE, applied=write)
    if write:
        # Every scanned asset is decided again under the locks, the ones already approved included:
        # a withdrawal committed after the scan takes their approval back in this run. Fewer rows
        # than planned means an operator changed them meanwhile, and their value stands.
        report.update(apply(db, sorted(assets), sourced, target))
    return report
