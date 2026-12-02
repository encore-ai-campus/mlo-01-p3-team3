"""Sealed photos are hard links to the collector's media (same filesystem), copies otherwise."""
import os
from pathlib import Path
import shutil
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
from ingest_fixture import fixture, png
from pipeline_v2.legacy import snapshot as snap
from pipeline_v2.legacy.errors import PipelineError
from pipeline_v2.legacy.files import rows
from pipeline_v2.legacy.snapshot import prepare, verify


def linkable(directory):
    probe = Path(directory) / 'probe'
    probe.write_bytes(b'x')
    try:
        os.link(probe, Path(directory) / 'probe-link')
        return True
    except OSError:
        return False


class SnapshotLinkTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.export, self.media = fixture(self.root)
        if not linkable(self.root):
            self.skipTest('hard links are not supported on this filesystem')

    def tearDown(self):
        self.temp.cleanup()

    def images(self, directory):
        return sorted(p for p in (directory / 'images').rglob('*') if p.is_file())

    def sources(self):
        return sorted(p for p in (self.media.parent / 'categories').rglob('*.png'))

    def test_photos_are_linked_not_copied_and_verify_passes(self):
        manifest = prepare(self.export, self.root / 'snap', self.media)
        linked = self.images(self.root / 'snap')
        self.assertTrue(linked)
        source_inodes = {os.stat(p).st_ino for p in self.sources()}
        for path in linked:
            self.assertIn(os.stat(path).st_ino, source_inodes)
            self.assertGreaterEqual(os.stat(path).st_nlink, 2)
        self.assertEqual(verify(self.root / 'snap')['snapshot_id'], manifest['snapshot_id'])

    def test_snapshot_id_and_rows_match_the_copying_seal(self):
        linked = prepare(self.export, self.root / 'linked', self.media)
        with mock.patch.object(snap.os, 'link', side_effect=OSError(18, 'EXDEV')):
            copied = prepare(self.export, self.root / 'copied', self.media)
        self.assertEqual(linked['snapshot_id'], copied['snapshot_id'])
        self.assertEqual(linked['files'], copied['files'])
        self.assertEqual((self.root / 'linked/observations.jsonl').read_bytes(),
                         (self.root / 'copied/observations.jsonl').read_bytes())

    def test_a_link_error_falls_back_to_a_plain_copy(self):
        with mock.patch.object(snap.os, 'link', side_effect=OSError(18, 'EXDEV')):
            prepare(self.export, self.root / 'snap', self.media)
        for path in self.images(self.root / 'snap'):
            self.assertEqual(os.stat(path).st_nlink, 1)
        verify(self.root / 'snap')
        self.assertEqual([p for p in (self.root / 'snap/images').rglob('*.tmp-*')], [])

    def test_a_path_replaced_after_the_read_is_copied_from_the_checked_bytes(self):
        real_link = os.link

        def swap_then_link(source, temp):
            if '.tmp-' not in Path(temp).name:
                return real_link(source, temp)  # a run input file, not a photo
            # The collector renamed a different file into place between the read and the link.
            other = Path(source).with_name('other')
            other.write_bytes(png('blue'))
            os.replace(other, source)
            return real_link(source, temp)

        with mock.patch.object(snap.os, 'link', side_effect=swap_then_link):
            prepare(self.export, self.root / 'snap', self.media)
        for path in self.images(self.root / 'snap'):
            self.assertEqual(os.stat(path).st_nlink, 1)
            self.assertEqual(path.read_bytes(), png())
        verify(self.root / 'snap')

    def test_bytes_changed_in_place_after_the_seal_check_are_refused(self):
        real_link_image = snap._link_image

        def link_then_corrupt(source, read_stat, target):
            done = real_link_image(source, read_stat, target)
            with open(target, 'r+b') as stream:  # an in-place rewrite the collector never does
                stream.write(b'\0')
            return done

        with mock.patch.object(snap, '_link_image', side_effect=link_then_corrupt):
            with self.assertRaises(PipelineError) as raised:
                prepare(self.export, self.root / 'snap', self.media)
        self.assertEqual(raised.exception.code, 'IMAGE_CHANGED_DURING_PREPARE')
        self.assertFalse((self.root / 'snap').exists())

    def test_pruning_the_media_keeps_the_snapshot_and_removing_the_snapshot_keeps_the_media(self):
        prepare(self.export, self.root / 'snap', self.media)
        prepare(self.export, self.root / 'snap2', self.media)
        shutil.rmtree(self.root / 'snap2')  # handoff finish(): rmtree of the sent snapshot
        for path in self.sources():
            self.assertEqual(path.read_bytes(), png())
        shutil.rmtree(self.media.parent / 'categories')  # crawler prune of a loaded run's media
        verify(self.root / 'snap')
        for path in self.images(self.root / 'snap'):
            self.assertEqual(path.read_bytes(), png())

    def test_one_link_per_sha_even_when_products_share_a_photo(self):
        prepare(self.export, self.root / 'snap', self.media)
        images = self.images(self.root / 'snap')
        self.assertEqual(len(images), 1)  # every fixture photo has the same bytes
        sealed = [i['object_key'] for r in rows(self.root / 'snap/observations.jsonl') for i in r['images']]
        self.assertEqual(set(sealed), {images[0].relative_to(self.root / 'snap').as_posix()})

    def input_pairs(self, snapshot):
        pairs = {'product_raw.jsonl': self.export / 'product_raw.jsonl',
                 'products.jsonl': self.export / 'products.jsonl', 'media_manifest.jsonl': self.media}
        for name in ('run_report.json', 'gallery_report.json'):
            if (self.export / name).is_file():
                pairs[name] = self.export / name
        return {snapshot / 'input' / name: source for name, source in pairs.items()}

    def test_run_inputs_are_linked_and_a_replaced_source_leaves_the_sealed_copy(self):
        prepare(self.export, self.root / 'snap', self.media)
        pairs = self.input_pairs(self.root / 'snap')
        for sealed, source in pairs.items():
            self.assertEqual(os.stat(sealed).st_ino, os.stat(source).st_ino, sealed.name)
        # The collector rewrites a whole file under a temporary name and renames it into place.
        raw = self.export / 'product_raw.jsonl'
        sealed_bytes = (self.root / 'snap/input/product_raw.jsonl').read_bytes()
        other = raw.with_name('product_raw.jsonl.tmp')
        other.write_bytes(sealed_bytes + b'\n')
        os.replace(other, raw)
        self.assertEqual((self.root / 'snap/input/product_raw.jsonl').read_bytes(), sealed_bytes)
        verify(self.root / 'snap')

    def test_run_inputs_fall_back_to_copies_with_the_same_seal(self):
        linked = prepare(self.export, self.root / 'linked', self.media)
        with mock.patch.object(snap.os, 'link', side_effect=OSError(18, 'EXDEV')):
            copied = prepare(self.export, self.root / 'copied', self.media)
        for sealed in self.input_pairs(self.root / 'copied'):
            self.assertEqual(os.stat(sealed).st_nlink, 1, sealed.name)
        self.assertEqual(linked['snapshot_id'], copied['snapshot_id'])

    def test_an_input_replaced_between_hash_and_link_is_refused(self):
        real_link = os.link

        def replace_then_link(source, target):
            if Path(source).name == 'products.jsonl':
                other = Path(source).with_name('products.jsonl.tmp')
                other.write_bytes(Path(source).read_bytes() + b'\n')
                os.replace(other, source)
            return real_link(source, target)

        with mock.patch.object(snap.os, 'link', side_effect=replace_then_link):
            with self.assertRaises(PipelineError) as raised:
                prepare(self.export, self.root / 'snap', self.media)
        self.assertEqual(raised.exception.args[0], 'INPUT_CHANGED_DURING_COPY')
        self.assertFalse((self.root / 'snap').exists())


if __name__ == '__main__':
    unittest.main()
