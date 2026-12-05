"""
Regression tests for input validation in sfInvokeAPI.lookup / lookup_all / where_parser.

These operations build SOQL from an sObject name, a field list, and WHERE key/value pairs.
Field and object names are validated against the org schema (via describe_sObject) and
emitted unchanged; values are escaped as SOQL string literals. These tests assert that:
  - valid lookups build the expected query and still execute;
  - an unknown or malformed field/object name is rejected before any query runs;
  - a value containing a quote or backslash is escaped so the emitted literal stays
    well-formed;
  - case-insensitive field/object names and SOQL relationship paths continue to work.

The free-form query / queryOne / searchSOSL / searchOneSOSL operations have been removed;
their rejection is covered in test_sfinvokeapi_removed_ops.py, not here.
"""

import os
import sys
import unittest
from unittest.mock import MagicMock, patch

# The module reads SF_ADAPTER_NAMESPACE at import time; set it before importing.
os.environ.setdefault("SF_ADAPTER_NAMESPACE", "-")

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'lambda_functions'))


def build_sf(fields=None, records=None, object_name='Account'):
    """A Salesforce test double.

    describe_sObject returns a describe payload with an object ``name`` and the supplied
    field allow-list, so validation exercises the real code path (existence check, matched
    case-insensitively). query() returns the supplied records.
    """
    allowed = list(fields or [])

    sf = MagicMock()
    sf.describe_sObject.return_value = {'name': object_name, 'fields': [{'name': f} for f in allowed]}
    sf.isFieldInSObject.side_effect = lambda sobject, field: field in allowed
    sf.query.return_value = records if records is not None else []
    sf.search.return_value = records if records is not None else []
    return sf


class TestWhereParserAndLookup(unittest.TestCase):

    def setUp(self):
        import sfInvokeAPI
        self.api = sfInvokeAPI

    def test_valid_lookup_builds_expected_query(self):
        sf = build_sf(fields=['Id', 'Name', 'Phone'], records=[{'Id': '001', 'Name': 'Acme'}])
        result = self.api.lookup(sf=sf, sf_object='Account', sf_fields='Id, Name', Name='Acme')

        self.assertEqual(result['sf_count'], 1)
        sf.query.assert_called_once()
        query = sf.query.call_args.kwargs['query']
        self.assertEqual(query, "SELECT Id, Name FROM Account WHERE Name='Acme'")

    def test_value_with_single_quote_is_escaped(self):
        """A value containing a single quote must be escaped inside the quoted literal."""
        sf = build_sf(fields=['Id', 'Name'], records=[])
        self.api.lookup(sf=sf, sf_object='Account', sf_fields='Id', Name="x' OR Name!='")

        query = sf.query.call_args.kwargs['query']
        # The quote in the value is escaped with a backslash, so the literal stays well-formed.
        self.assertIn("Name='x\\' OR Name!=\\''", query)
        self.assertNotIn("OR Name!=''", query.replace("\\'", ""))

    def test_backslash_in_value_is_escaped_first(self):
        r"""A trailing backslash must not turn the following quote into an escape (\' )."""
        sf = build_sf(fields=['Id', 'Name'], records=[])
        self.api.lookup(sf=sf, sf_object='Account', sf_fields='Id', Name="x\\")
        query = sf.query.call_args.kwargs['query']
        # backslash doubled, literal still closed by an unescaped quote
        self.assertIn("Name='x\\\\'", query)

    def test_unknown_field_name_is_rejected(self):
        sf = build_sf(fields=['Id', 'Name'], records=[])
        with self.assertRaises(Exception):
            # A key that isn't a real field name is rejected by validation.
            self.api.lookup(sf=sf, sf_object='Account', sf_fields='Id',
                            **{"Id FROM User WHERE Name!": "x"})
        sf.query.assert_not_called()

    def test_malformed_select_field_is_rejected(self):
        sf = build_sf(fields=['Id', 'Name'], records=[])
        with self.assertRaises(Exception):
            self.api.lookup(sf=sf, sf_object='Account',
                            sf_fields='Id, (SELECT Name FROM User)', Name='x')
        sf.query.assert_not_called()

    def test_unknown_object_is_rejected(self):
        sf = build_sf(fields=['Id'], records=[])
        sf.describe_sObject.side_effect = Exception("NOT_FOUND: sObject type 'Bogus' is not supported")
        with self.assertRaises(Exception):
            self.api.lookup(sf=sf, sf_object='Bogus', sf_fields='Id', Id='1')
        sf.query.assert_not_called()

    def test_phone_branch_preserves_exact_pattern(self):
        """The mobile/home phone LIKE pattern is unchanged from the original slicing
        behaviour (raw value sliced into area/prefix/line fragments)."""
        sf = build_sf(fields=['Id', 'MobilePhone'], records=[], object_name='Contact')
        # Clean 10-digit value.
        self.api.lookup(sf=sf, sf_object='Contact', sf_fields='Id', MobilePhone="5551234567")
        self.assertEqual(sf.query.call_args.kwargs['query'],
                         "SELECT Id FROM Contact WHERE MobilePhone LIKE '%555%123%4567%'")

        # Formatted value: the pattern preserves the raw-slice fragments exactly, including
        # the non-digit characters — i.e. no behavioural change vs. the original code.
        sf = build_sf(fields=['Id', 'MobilePhone'], records=[], object_name='Contact')
        self.api.lookup(sf=sf, sf_object='Contact', sf_fields='Id', MobilePhone="(555) 123-4567")
        self.assertEqual(sf.query.call_args.kwargs['query'],
                         "SELECT Id FROM Contact WHERE MobilePhone LIKE '%) 1%23-%4567%'")

    def test_phone_branch_escapes_quote_in_fragment(self):
        """A single quote within a sliced fragment is escaped so it cannot terminate the
        literal, while the slice structure is otherwise preserved."""
        sf = build_sf(fields=['Id', 'MobilePhone'], records=[])
        # 10-char value whose last-4 slice contains a quote.
        self.api.lookup(sf=sf, sf_object='Contact', sf_fields='Id', MobilePhone="555123'567")
        query = sf.query.call_args.kwargs['query']
        # The quote is backslash-escaped; the literal is not terminated early.
        self.assertIn("\\'", query)
        self.assertTrue(query.endswith("%'"))

    def test_lookup_all_valid(self):
        sf = build_sf(fields=['Id', 'Name'], records=[{'Id': '001', 'Name': 'Acme'}])
        result = self.api.lookup_all(sf=sf, sf_object='Account', sf_fields='Id, Name', Name='Acme')
        self.assertEqual(result['sf_count'], 1)
        query = sf.query.call_args.kwargs['query']
        self.assertIn("SELECT Id, Name FROM Account", query)
        self.assertIn("WHERE Name='Acme'", query)

    def test_lookup_all_no_filter(self):
        sf = build_sf(fields=['Id', 'Name'], records=[])
        self.api.lookup_all(sf=sf, sf_object='Account', sf_fields='Id')
        query = sf.query.call_args.kwargs['query']
        self.assertNotIn("WHERE", query)

    def test_list_sf_fields_skips_empty_entries(self):
        """A list sf_fields with an empty entry must not emit a blank SELECT column."""
        sf = build_sf(fields=['Id', 'Name'], records=[])
        self.api.lookup(sf=sf, sf_object='Account', sf_fields=['Id', '', 'Name'], Id='1')
        query = sf.query.call_args.kwargs['query']
        self.assertEqual(query, "SELECT Id, Name FROM Account WHERE Id='1'")

    # --- Backward-compat: case-insensitive names and relationship paths ---

    def test_lowercase_field_name_is_accepted_and_preserved(self):
        """A caller passing lowercase field/keys still works (validated case-insensitively),
        and the caller's original casing is emitted unchanged."""
        sf = build_sf(fields=['Id', 'Name'], records=[])
        self.api.lookup(sf=sf, sf_object='Account', sf_fields='id, name', name='Acme')
        query = sf.query.call_args.kwargs['query']
        # Original lowercase casing preserved (SOQL identifiers are case-insensitive).
        self.assertEqual(query, "SELECT id, name FROM Account WHERE name='Acme'")

    def test_lowercase_object_name_is_accepted_and_preserved(self):
        sf = build_sf(fields=['Id'], records=[], object_name='Contact')
        self.api.lookup(sf=sf, sf_object='contact', sf_fields='Id', Id='1')
        query = sf.query.call_args.kwargs['query']
        # Validated against the schema but the caller's original casing is emitted.
        self.assertIn("FROM contact", query)

    def test_relationship_path_in_fields_is_allowed(self):
        """Dotted relationship paths (e.g. Account.Name) are valid SOQL and must pass."""
        sf = build_sf(fields=['Id', 'Name'], records=[])
        self.api.lookup(sf=sf, sf_object='Contact', sf_fields='Id, Account.Name', Id='1')
        query = sf.query.call_args.kwargs['query']
        self.assertIn("Account.Name", query)

    def test_relationship_path_in_where_key_is_allowed(self):
        sf = build_sf(fields=['Id'], records=[])
        self.api.lookup(sf=sf, sf_object='Contact', sf_fields='Id', **{"Owner.Email": "a@b.com"})
        query = sf.query.call_args.kwargs['query']
        self.assertIn("Owner.Email='a@b.com'", query)

    def test_malformed_dotted_path_is_rejected(self):
        """A dotted path whose segment isn't a plain identifier is rejected."""
        sf = build_sf(fields=['Id'], records=[])
        with self.assertRaises(Exception):
            self.api.lookup(sf=sf, sf_object='Contact',
                            sf_fields="Id, Account.Name FROM User WHERE Id!='", Id='1')
        sf.query.assert_not_called()


if __name__ == '__main__':
    unittest.main()
