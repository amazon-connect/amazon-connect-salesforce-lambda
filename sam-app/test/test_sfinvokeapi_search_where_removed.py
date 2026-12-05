"""
Tests for the removal of the optional free-form 'where' filter parameter from the sfInvokeAPI
search and searchOne operations.

These assert:
  - search / searchOne without 'where' send exactly the same parameterizedSearch request body
    as before (including overallLimit for search);
  - a non-empty 'where' (any key casing, any value type) is rejected with a clear error that
    points to lookup / lookup_all, and parameterizedSearch is never called;
  - an empty / whitespace-only / None 'where' is treated as "no filter": accepted, and no
    'where' key is sent;
  - the same behavior holds when invoked through lambda_handler.
"""

import os
import sys
import unittest
from unittest.mock import MagicMock, patch

# The module reads SF_ADAPTER_NAMESPACE at import time; set it before importing.
os.environ.setdefault("SF_ADAPTER_NAMESPACE", "-")

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'lambda_functions'))

SEARCH_OPS = ["search", "searchOne"]


def build_event(sf_operation, **params):
    """Build the Amazon Connect invocation event the handler expects."""
    parameters = {"sf_operation": sf_operation}
    parameters.update(params)
    return {"Details": {"Parameters": parameters}}


def make_sf(records=None):
    sf = MagicMock()
    sf.parameterizedSearch.return_value = records if records is not None else []
    # search / searchOne check sf_object and sf_fields against the org schema.
    sf.describe_sObject.return_value = {'fields': [{'name': 'Id'}, {'name': 'Name'}]}
    return sf


class SearchWhereRemovedTest(unittest.TestCase):

    def setUp(self):
        import sfInvokeAPI
        self.api = sfInvokeAPI

    def _call(self, op, sf, **params):
        return getattr(self.api, op)(sf=sf, **params)

    def _sent_data(self, sf):
        sf.parameterizedSearch.assert_called_once()
        return sf.parameterizedSearch.call_args.kwargs['data']

    def _expected_body(self, op):
        """The request body for q='Acme', sf_fields='Id, Name', sf_object='Account' with no filter."""
        body = {
            'q': "Acme",
            'fields': ["Id", "Name"],
            'sobjects': [{'name': "Account"}],
        }
        if op == "search":
            body['overallLimit'] = 100
        return body

    def _assert_rejected(self, ctx):
        message = str(ctx.exception)
        self.assertIn("'where'", message)
        self.assertIn("no longer supports", message)
        self.assertIn("'search'/'searchOne'", message)
        self.assertIn("'lookup'/'lookup_all'", message)

    # --- request body unchanged without 'where' -----------------------------------------

    def test_search_without_where_sends_same_request_body(self):
        sf = make_sf()
        self.api.search(sf=sf, q="Acme", sf_fields="Id, Name", sf_object="Account")
        self.assertEqual(self._sent_data(sf), {
            'q': "Acme",
            'fields': ["Id", "Name"],
            'sobjects': [{'name': "Account"}],
            'overallLimit': 100,
        })

    def test_search_without_where_keeps_custom_overall_limit(self):
        sf = make_sf()
        self.api.search(sf=sf, q="Acme", sf_fields="Id, Name", sf_object="Account",
                        overallLimit="25")
        self.assertEqual(self._sent_data(sf), {
            'q': "Acme",
            'fields': ["Id", "Name"],
            'sobjects': [{'name': "Account"}],
            'overallLimit': "25",
        })

    def test_search_one_without_where_sends_same_request_body(self):
        sf = make_sf()
        self.api.searchOne(sf=sf, q="Acme", sf_fields="Id, Name", sf_object="Account")
        self.assertEqual(self._sent_data(sf), {
            'q': "Acme",
            'fields': ["Id", "Name"],
            'sobjects': [{'name': "Account"}],
        })

    def test_search_results_unchanged(self):
        sf = make_sf([{'Id': '001', 'Name': 'Acme'}])
        resp = self.api.search(sf=sf, q="Acme", sf_fields="Id, Name", sf_object="Account")
        self.assertEqual(resp, {'sf_records_0_Id': '001', 'sf_records_0_Name': 'Acme',
                                'sf_count': 1})

        sf = make_sf([{'Id': '001', 'Name': 'Acme'}])
        resp = self.api.searchOne(sf=sf, q="Acme", sf_fields="Id, Name", sf_object="Account")
        self.assertEqual(resp, {'Id': '001', 'Name': 'Acme', 'sf_count': 1})

    # --- non-empty 'where' is rejected --------------------------------------------------

    def test_non_empty_where_is_rejected(self):
        for op in SEARCH_OPS:
            for where in ["Name = 'Acme'", "  Industry = 'Retail'  ", "x"]:
                sf = make_sf()
                with self.assertRaises(Exception, msg="%s with where=%r" % (op, where)) as ctx:
                    self._call(op, sf, q="Acme", sf_fields="Id, Name", sf_object="Account",
                               where=where)
                self._assert_rejected(ctx)
                self.assertIn(op, str(ctx.exception))
                sf.parameterizedSearch.assert_not_called()

    def test_non_string_where_is_rejected(self):
        for op in SEARCH_OPS:
            for where in [0, False, {}, ["x"], {"Name": "Acme"}]:
                sf = make_sf()
                with self.assertRaises(Exception, msg="%s with where=%r" % (op, where)) as ctx:
                    self._call(op, sf, q="Acme", sf_fields="Id, Name", sf_object="Account",
                               where=where)
                self._assert_rejected(ctx)
                sf.parameterizedSearch.assert_not_called()

    def test_where_key_is_matched_case_insensitively(self):
        for op in SEARCH_OPS:
            for key in ["Where", "WHERE", "wHeRe"]:
                sf = make_sf()
                with self.assertRaises(Exception, msg="%s with %s" % (op, key)) as ctx:
                    self._call(op, sf, q="Acme", sf_fields="Id, Name", sf_object="Account",
                               **{key: "Name = 'Acme'"})
                self._assert_rejected(ctx)
                sf.parameterizedSearch.assert_not_called()

    def test_empty_where_with_other_casing_is_accepted(self):
        for op in SEARCH_OPS:
            sf = make_sf()
            self._call(op, sf, q="Acme", sf_fields="Id, Name", sf_object="Account", Where="")
            self.assertEqual(self._sent_data(sf), self._expected_body(op))

    def test_where_is_no_longer_a_named_parameter(self):
        """'where' is gone from both signatures; it can only arrive via **kwargs."""
        import inspect
        for op in SEARCH_OPS:
            params = inspect.signature(getattr(self.api, op)).parameters
            self.assertNotIn('where', params)

    # --- empty 'where' is treated as no filter -------------------------------------------

    def test_empty_where_is_accepted_and_not_sent(self):
        """Flows may send an unset attribute as an empty value; that is accepted as no filter
        and the request body is identical to a call without 'where'."""
        for op in SEARCH_OPS:
            for where in ["", "   ", None]:
                sf = make_sf()
                self._call(op, sf, q="Acme", sf_fields="Id, Name", sf_object="Account",
                           where=where)
                self.assertEqual(self._sent_data(sf), self._expected_body(op))

    # --- via lambda_handler -------------------------------------------------------------

    def test_handler_rejects_non_empty_where(self):
        for op in SEARCH_OPS:
            sf = make_sf()
            with patch.object(self.api, "Salesforce", return_value=sf):
                with self.assertRaises(Exception) as ctx:
                    self.api.lambda_handler(
                        build_event(op, q="Acme", sf_fields="Id, Name", sf_object="Account",
                                    where="Name = 'Acme'"), None)
            self._assert_rejected(ctx)
            sf.parameterizedSearch.assert_not_called()

    def test_handler_accepts_empty_where(self):
        for op in SEARCH_OPS:
            sf = make_sf()
            with patch.object(self.api, "Salesforce", return_value=sf):
                self.api.lambda_handler(
                    build_event(op, q="Acme", sf_fields="Id, Name", sf_object="Account",
                                where=""), None)
            self.assertEqual(self._sent_data(sf), self._expected_body(op))

    def test_handler_without_where_sends_same_request_body(self):
        sf = make_sf()
        with patch.object(self.api, "Salesforce", return_value=sf):
            self.api.lambda_handler(
                build_event("search", q="Acme", sf_fields="Id, Name", sf_object="Account",
                            overallLimit="10"), None)
        self.assertEqual(self._sent_data(sf), {
            'q': "Acme",
            'fields': ["Id", "Name"],
            'sobjects': [{'name': "Account"}],
            'overallLimit': "10",
        })

        sf = make_sf()
        with patch.object(self.api, "Salesforce", return_value=sf):
            self.api.lambda_handler(
                build_event("searchOne", q="Acme", sf_fields="Id, Name", sf_object="Account"),
                None)
        self.assertEqual(self._sent_data(sf), {
            'q': "Acme",
            'fields': ["Id", "Name"],
            'sobjects': [{'name': "Account"}],
        })


if __name__ == "__main__":
    unittest.main()
