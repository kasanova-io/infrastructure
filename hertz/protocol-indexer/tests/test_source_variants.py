"""The new collector's immutable binding stays compatible with all retained sources."""
import copy
import importlib.util
import json
from pathlib import Path
import unittest

from protocol_indexer.cli import validate_binding
from protocol_indexer import source

_spec = importlib.util.spec_from_file_location("source_variant_host", Path(__file__).parents[1] / "bind-source.py")
host = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(host)


class SourceVariantTests(unittest.TestCase):
    def setUp(self):
        self.lock = json.loads((Path(__file__).parents[1] / "SOURCE.lock").read_text())
        self.labels = {
            "io.kasanova.simply-upstream-revision": source.SIMPLY_REVISION,
            "io.kasanova.simply-journal-patch": source.SIMPLY_JOURNAL_PATCH_SHA256,
            "io.kasanova.simply-memory-patch": source.SIMPLY_MEMORY_PATCH_SHA256,
        }
        self.opt_in = {"KASANOVA_ACCEPTED_CHAIN_JOURNAL": "true"}

    def test_legacy_journal_and_memory_sources_validate_for_both_networks(self):
        for network in ("mainnet", "testnet-10"):
            for image in (source.SIMPLY_JOURNAL_IMAGE_REF, source.SIMPLY_MEMORY_IMAGE_REF):
                with self.subTest(network=network, image=image):
                    caps = host.validate_source_variant(image, self.lock, self.labels, self.opt_in, self.opt_in)
                    identity = {"host": "database", "port": 5432, "name": "protocol", "system_identifier": "1", "oid": 16384}
                    binding = {"schema_version": 1, "network": network, "source_revision": source.SIMPLY_REVISION,
                               "source_image_ref": image, "source_image_id": image, "source_container": "ab" * 32,
                               "metrics_url": "http://indexer:8501/api/metrics", "database": identity, "capabilities": caps}
                    validate_binding(binding, network, identity, binding["metrics_url"], require_archive_import=True)
                    with self.assertRaisesRegex(ValueError, "immutable image"):
                        validate_binding({**binding, "source_image_id": "sha256:" + "00" * 32}, network,
                                         identity, binding["metrics_url"], require_archive_import=True)

    def test_new_variant_needs_both_unchanged_journal_and_memory_provenance(self):
        for key in ("image", "upstream_revision", "patch_sha256", "memory_patch_sha256"):
            changed = copy.deepcopy(self.lock)
            changed["simply_memory"][key] = "unreviewed"
            with self.subTest(key=key), self.assertRaises(ValueError):
                host.validate_source_variant(source.SIMPLY_MEMORY_IMAGE_REF, changed, self.labels, self.opt_in, self.opt_in)
        for key in self.labels:
            changed = {**self.labels, key: "unreviewed"}
            with self.subTest(label=key), self.assertRaises(ValueError):
                host.validate_source_variant(source.SIMPLY_MEMORY_IMAGE_REF, self.lock, changed, self.opt_in, self.opt_in)

    def test_image_variant_cannot_borrow_the_other_source_lock(self):
        changed = copy.deepcopy(self.lock)
        changed["simply_memory"] = changed["simply_journal"]
        with self.assertRaises(ValueError):
            host.validate_source_variant(source.SIMPLY_MEMORY_IMAGE_REF, changed, self.labels, self.opt_in, self.opt_in)
        changed = copy.deepcopy(self.lock)
        changed["simply_journal"] = changed["simply_memory"]
        with self.assertRaises(ValueError):
            host.validate_source_variant(source.SIMPLY_JOURNAL_IMAGE_REF, changed, self.labels, self.opt_in, self.opt_in)

    def test_both_active_and_committed_opt_in_are_required(self):
        for active, configured in (({}, self.opt_in), (self.opt_in, {}),
                                    ({"KASANOVA_ACCEPTED_CHAIN_JOURNAL": "false"}, self.opt_in)):
            for image in (source.SIMPLY_JOURNAL_IMAGE_REF, source.SIMPLY_MEMORY_IMAGE_REF):
                with self.subTest(image=image, active=active, configured=configured), self.assertRaises(ValueError):
                    host.validate_source_variant(image, self.lock, self.labels, active, configured)

    def test_baseline_and_unreviewed_images_cannot_claim_the_new_capability(self):
        self.assertEqual(source.source_capabilities(source.SIMPLY_IMAGE_REF), {})
        with self.assertRaises(ValueError):
            host.validate_source_variant(source.SIMPLY_IMAGE_REF, self.lock, self.labels, self.opt_in, self.opt_in)
        for image in ("sha256:" + "00" * 32, "simply:latest", None):
            with self.subTest(image=image), self.assertRaises(ValueError):
                source.source_capabilities(image)

    def test_legacy_lock_stays_frozen_and_does_not_require_new_memory_label(self):
        self.assertEqual(self.lock["simply_journal"]["image"],
                         "sha256:045bb7ada09559048cb867bc5312fba9ac8523f39f025ad507cd924d9097f3d7")
        self.assertEqual(self.lock["simply_journal"]["patch_sha256"],
                         "760989b4c58c41868c25579260f04a170d81794604adac1058d409026d228e35")
        labels = {key: value for key, value in self.labels.items() if key != "io.kasanova.simply-memory-patch"}
        self.assertEqual(host.validate_source_variant(source.SIMPLY_JOURNAL_IMAGE_REF, self.lock, labels,
                                                      self.opt_in, self.opt_in), source.source_capabilities(source.SIMPLY_JOURNAL_IMAGE_REF))
