"""
Tests that sfInvokeAPI.lookup / lookup_all match WHERE values exactly.

where_parser always emits ``field='value'`` for non-phone fields, so a value containing
% or _ is compared literally (SOQL '=' has no wildcards) and is never turned into a LIKE
pattern. The mobile/home phone fields keep their code-built LIKE pattern, with each
fragment taken from the value escaped as a LIKE literal (\\% and \\_).

These assert the exact SOQL string passed to sf.query, both when calling lookup /
lookup_all directly and when invoked through lambda_handler with Salesforce patched.
"""

import os
import sys
import unittest
from unittest.mock import MagicMock, patch

# The module reads SF_ADAPTER_NAMESPACE at import time; set it before importing.
os.environ.setdefault("SF_ADAPTER_NAMESPACE", "-")

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'lambda_functions'))


def build_sf(fields, records=None, object_name='Account'):
    """A Salesforce test double whose describe_sObject exposes ``fields`` and whose
    query() returns ``records`` (default: none)."""
    sf = MagicMock()
    sf.describe_sObject.return_value = {'name': object_name, 'fields': [{'name': f} for f in fields]}
    sf.query.return_value = records if records is not None else []
    return sf


def build_event(sf_operation, **params):
    parameters = {"sf_operation": sf_operation}
    parameters.update(params)
    return {"Details": {"Parameters": parameters}}


class TestLookupExactMatch(unittest.TestCase):

    def setUp(self):
        import sfInvokeAPI
        self.api = sfInvokeAPI

    def _query(self, sf):
        sf.query.assert_called_once()
        return sf.query.call_args.kwargs['query']

    # --- non-phone fields: always '=' ------------------------------------------------

    def test_lookup_value_with_percent_uses_equals(self):
        sf = build_sf(['Id', 'Name'])
        self.api.lookup(sf=sf, sf_object='Account', sf_fields='Id', Name='50%')
        self.assertEqual(self._query(sf), "SELECT Id FROM Account WHERE Name='50%'")

    def test_lookup_value_that_is_only_percent_uses_equals(self):
        sf = build_sf(['Id', 'Name'])
        self.api.lookup(sf=sf, sf_object='Account', sf_fields='Id', Name='%')
        query = self._query(sf)
        self.assertEqual(query, "SELECT Id FROM Account WHERE Name='%'")
        self.assertNotIn("LIKE", query)

    def test_lookup_all_value_with_percent_uses_equals(self):
        sf = build_sf(['Id', 'Name'])
        self.api.lookup_all(sf=sf, sf_object='Account', sf_fields='Id', Name='Ac%me')
        self.assertEqual(self._query(sf), "SELECT Id FROM Account   WHERE Name='Ac%me'")

    def test_lookup_value_with_underscore_is_exact(self):
        sf = build_sf(['Id', 'Name'])
        self.api.lookup(sf=sf, sf_object='Account', sf_fields='Id', Name='A_me')
        self.assertEqual(self._query(sf), "SELECT Id FROM Account WHERE Name='A_me'")

    def test_lookup_all_value_with_underscore_is_exact(self):
        sf = build_sf(['Id', 'Name'])
        self.api.lookup_all(sf=sf, sf_object='Account', sf_fields='Id', Name='A_me')
        self.assertEqual(self._query(sf), "SELECT Id FROM Account   WHERE Name='A_me'")

    def test_quote_in_value_with_percent_is_still_escaped(self):
        sf = build_sf(['Id', 'Name'])
        self.api.lookup(sf=sf, sf_object='Account', sf_fields='Id', Name="O'Brien%")
        self.assertEqual(self._query(sf), "SELECT Id FROM Account WHERE Name='O\\'Brien%'")

    def test_multiple_conditions_all_use_equals(self):
        sf = build_sf(['Id', 'Name', 'Industry'])
        self.api.lookup(sf=sf, sf_object='Account', sf_fields='Id', Name='a%', Industry='b_')
        self.assertEqual(self._query(sf),
                         "SELECT Id FROM Account WHERE Name='a%' AND Industry='b_'")

    # --- phone fields: code-built LIKE, unchanged for normal input -------------------

    def test_phone_digits_pattern_unchanged(self):
        """Same SOQL as the previous implementation for plain digit input."""
        cases = {
            "5551234567": "MobilePhone LIKE '%555%123%4567%'",
            "+15551234567": "MobilePhone LIKE '%555%123%4567%'",
            "(555) 123-4567": "MobilePhone LIKE '%) 1%23-%4567%'",
            "555-123-4567": "MobilePhone LIKE '%5-1%23-%4567%'",
        }
        for value, clause in cases.items():
            sf = build_sf(['Id', 'MobilePhone'], object_name='Contact')
            self.api.lookup(sf=sf, sf_object='Contact', sf_fields='Id', MobilePhone=value)
            self.assertEqual(self._query(sf), "SELECT Id FROM Contact WHERE " + clause,
                             msg="value %r" % value)

    def test_homephone_lowercase_key_pattern_unchanged(self):
        sf = build_sf(['Id', 'HomePhone'], object_name='Contact')
        self.api.lookup_all(sf=sf, sf_object='Contact', sf_fields='Id', homephone='5551234567')
        self.assertEqual(self._query(sf),
                         "SELECT Id FROM Contact   WHERE homephone LIKE '%555%123%4567%'")

    def test_phone_value_percent_and_underscore_are_escaped(self):
        sf = build_sf(['Id', 'MobilePhone'], object_name='Contact')
        # Slices: '555', '%23', '_567'
        self.api.lookup(sf=sf, sf_object='Contact', sf_fields='Id', MobilePhone='555%23_567')
        self.assertEqual(self._query(sf),
                         "SELECT Id FROM Contact WHERE MobilePhone LIKE '%555%\\%23%\\_567%'")

    def test_phone_value_quote_and_backslash_are_escaped(self):
        sf = build_sf(['Id', 'MobilePhone'], object_name='Contact')
        # Slices: '555', "1'3", '\\567'
        self.api.lookup(sf=sf, sf_object='Contact', sf_fields='Id', MobilePhone="5551'3\\567")
        self.assertEqual(self._query(sf),
                         "SELECT Id FROM Contact WHERE MobilePhone LIKE '%555%1\\'3%\\\\567%'")

    def test_escape_soql_like_fragment(self):
        f = self.api.escape_soql_like_fragment
        self.assertEqual(f("4567"), "4567")
        self.assertEqual(f("a%b_c"), "a\\%b\\_c")
        self.assertEqual(f("a'b"), "a\\'b")
        self.assertEqual(f("a\\%"), "a\\\\\\%")

    # --- via lambda_handler ----------------------------------------------------------

    def _run_handler(self, event, sf):
        with patch.object(self.api, "Salesforce", return_value=sf):
            return self.api.lambda_handler(event, None)

    def test_handler_lookup_percent_value_uses_equals(self):
        sf = build_sf(['Id', 'Name'], records=[{'Id': '001'}])
        resp = self._run_handler(
            build_event("lookup", sf_object='Account', sf_fields='Id', Name='50%'), sf)
        self.assertEqual(resp['sf_count'], 1)
        self.assertEqual(self._query(sf), "SELECT Id FROM Account WHERE Name='50%'")

    def test_handler_lookup_all_underscore_value_is_exact(self):
        sf = build_sf(['Id', 'Name'])
        self._run_handler(
            build_event("lookup_all", sf_object='Account', sf_fields='Id', Name='A_me'), sf)
        self.assertEqual(self._query(sf), "SELECT Id FROM Account   WHERE Name='A_me'")

    def test_handler_phone_lookup_escapes_wildcards(self):
        sf = build_sf(['Id', 'MobilePhone'], object_name='Contact')
        self._run_handler(
            build_event("lookup", sf_object='Contact', sf_fields='Id', MobilePhone='555%23_567'), sf)
        self.assertEqual(self._query(sf),
                         "SELECT Id FROM Contact WHERE MobilePhone LIKE '%555%\\%23%\\_567%'")

    def test_handler_phone_lookup_digits_unchanged(self):
        sf = build_sf(['Id', 'MobilePhone'], object_name='Contact')
        self._run_handler(
            build_event("lookup", sf_object='Contact', sf_fields='Id', MobilePhone='5551234567'), sf)
        self.assertEqual(self._query(sf),
                         "SELECT Id FROM Contact WHERE MobilePhone LIKE '%555%123%4567%'")


if __name__ == '__main__':
    unittest.main()
