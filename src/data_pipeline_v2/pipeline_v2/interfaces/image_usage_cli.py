"""Image usage policy job (adapters/image_usage.py), apart from publication.

    python -m pipeline_v2.interfaces.image_usage_cli --mysql-config <mysql.json> \
        --evidence-ref 'docs/design/14-product-image-usage.md@<commit>#결정' [--apply]

Without --apply it only reads and reports what it would change. The MySQL settings file has the
same form as the publication's `mysql` section; its account needs UPDATE on assets.usage_policy_json
and product_images.usage_review_json. Run it after every load: a new crawl links its photos through
new product_images rows that start with publication's first value."""
import argparse
import json
import sys

from ..adapters import image_usage
from ..adapters.files import read
from ..domain.contracts import Invalid
from ..legacy.errors import PipelineError
from ..legacy.publication.mysql import MySQL


def main(argv=None, connect=MySQL):
    parser = argparse.ArgumentParser(prog='image-usage')
    parser.add_argument('--mysql-config', required=True)
    parser.add_argument('--evidence-ref', required=True)
    parser.add_argument('--apply', action='store_true')
    args = parser.parse_args(argv)
    try:
        settings = read(args.mysql_config)
        db = connect(settings.get('mysql', settings))
        try:
            report = image_usage.run(db, args.evidence_ref, write=args.apply)
        finally:
            close = getattr(getattr(db, 'connection', None), 'close', None)
            if close:
                close()
    except (Invalid, PipelineError) as exc:
        print(json.dumps(dict(status='FAILED', error_code=exc.args[0] if exc.args else type(exc).__name__),
                         ensure_ascii=False))
        return 2
    print(json.dumps(dict(status='APPLIED' if args.apply else 'PLANNED', **report), ensure_ascii=False, sort_keys=True))
    return 0


if __name__ == '__main__':
    sys.exit(main())
