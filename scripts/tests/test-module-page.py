#!/usr/bin/env python3
"""Keep the Model Runner's documentation page in step with broca's settings schema.

The apps' "?" on a setting opens docs.cortexkit.io/modules/broca#<key>, where the key is the
setting's JSON pointer with every segment the person chooses dropped: array indices and map
keys. A oneOf variant adds nothing to the pointer, so its fields are named as if they sat on the
setting itself. A map or array whose entries aren't objects is one setting. Every such leaf
needs a `### `/...`` heading on the page, or that link lands nowhere.
"""
import json
from pathlib import Path
import re
import unittest

ROOT = Path(__file__).resolve().parents[2]
SCHEMA = ROOT / 'crates/broca-module-serve/src/settings/schema.json'
PAGE = ROOT / 'docs/module/broca.md'
HEADING = re.compile(r'^### `(/[^`]*)`$', re.M)


def anchors(schema):
    """The setting anchors a schema produces: (leaves, groups)."""
    leaves, groups = set(), set()

    def walk(node, pointer):
        fields = dict(node.get('properties', {}))
        for variant in node.get('oneOf', []) + node.get('anyOf', []):
            for name, child in variant.get('properties', {}).items():
                fields.setdefault(name, child)
        if node.get('type') == 'array':
            item = node.get('items', {})
            if 'properties' in item or 'oneOf' in item:
                groups.add(pointer)
                walk(item, pointer)
            else:
                leaves.add(pointer)
            return
        entries = list(node.get('patternProperties', {}).values())
        extra = node.get('additionalProperties')
        if isinstance(extra, dict):
            entries.append(extra)
        if not fields and not entries:
            leaves.add(pointer)
            return
        groups.add(pointer)
        for name, child in fields.items():
            walk(child, f'{pointer}/{name}')
        for entry in entries:
            # A map entry's key is chosen by the person, so it adds nothing to the pointer.
            if 'properties' in entry or 'oneOf' in entry or 'patternProperties' in entry:
                walk(entry, pointer)
            else:
                leaves.add(pointer)

    for name, child in schema['properties'].items():
        walk(child, f'/{name}')
    return leaves, groups


def heading_problems(schema, page):
    """Leaves without a heading, headings that name no setting, and repeated headings."""
    leaves, groups = anchors(schema)
    headings = HEADING.findall(page)
    return {
        'missing': sorted(leaves - set(headings)),
        'unknown': sorted(set(headings) - leaves - groups),
        'repeated': sorted({heading for heading in headings if headings.count(heading) > 1}),
    }


class ModulePage(unittest.TestCase):
    def setUp(self):
        self.schema = json.loads(SCHEMA.read_text())
        self.page = PAGE.read_text()

    def test_every_setting_has_exactly_one_heading(self):
        self.assertEqual(heading_problems(self.schema, self.page),
                         {'missing': [], 'unknown': [], 'repeated': []})

    def test_a_setting_without_a_heading_is_reported(self):
        page = self.page.replace('### `/session_storage/encryption`\n', '')
        self.assertNotEqual(page, self.page, 'the fixture heading must be on the page')
        self.assertEqual(heading_problems(self.schema, page)['missing'], ['/session_storage/encryption'])

    def test_map_keys_and_variants_add_nothing_to_the_anchor(self):
        leaves, groups = anchors(self.schema)
        for anchor in ('/providers/base_url', '/cache/provider_ttl/kind', '/billing/charge_basis',
                       '/max_same_account_wait/minutes', '/backup_classes'):
            self.assertIn(anchor, leaves)
        self.assertIn('/providers', groups)

    def test_page_is_plain_markdown_titled_with_the_display_name(self):
        self.assertTrue(self.page.startswith('# Model Runner\n'), 'no front matter; the H1 is the display name')
        # Markdown only: no HTML tags outside code spans and fenced blocks.
        prose = re.sub(r'```.*?```', '', self.page, flags=re.S)
        prose = re.sub(r'`[^`\n]*`', '', prose)
        self.assertIsNone(re.search(r'</?[A-Za-z][^>]*>', prose))


if __name__ == '__main__':
    unittest.main(verbosity=2)
