"""
Tests for the REMOVAL of the four free-form query operations in sfInvokeAPI:
query, queryOne, searchSOSL, searchOneSOSL.

The operations and their function definitions are gone entirely. A caller that still passes
one of them as sf_operation must fail loud with a clear error that names the removed op and
points to the supported replacements (search / searchOne / lookup) — it must NOT silently
no-op and must NOT fall through to a real Salesforce query.

These assert:
  - each of the four removed ops raises before any sf.query / sf.search executes;
  - the error message names the op and the safe replacements;
  - the removed functions no longer exist on the module;
  - the surviving operations (lookup, search, searchOne, create) still dispatch and work.
"""

import os
import sys
import unittest
from unittest.mock import MagicMock, patch

# The module reads SF_ADAPTER_NAMESPACE at import time; set it before importing.
os.environ.setdefault("SF_ADAPTER_NAMESPACE", "-")

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'lambda_functions'))

REMOVED_OPS = ["query", "queryOne", "searchSOSL", "searchOneSOSL"]


def build_event(sf_operation, **params):
    """Build the Amazon Connect invocation event the handler expects. sf_operation is
    carried alongside the operation parameters under Details.Parameters."""
    parameters = {"sf_operation": sf_operation}
    parameters.update(params)
    return {"Details": {"Parameters": parameters}}


class RemovedFreeFormOpsTest(unittest.TestCase):

    def setUp(self):
        import sfInvokeAPI
        self.api = sfInvokeAPI

    def _patched_salesforce(self):
        """Patch sfInvokeAPI.Salesforce so lambda_handler does not build a real client, and
        return the mock instance the handler will use (query/search return no records)."""
        sf = MagicMock()
        sf.query.return_value = []
        sf.search.return_value = []
        return patch.object(self.api, "Salesforce", return_value=sf), sf

    # --- rejection ----------------------------------------------------------------------

    def test_each_removed_op_raises_before_execution(self):
        """Every removed op is rejected before any sf.query / sf.search runs."""
        for op in REMOVED_OPS:
            sf_patch, sf = self._patched_salesforce()
            with patch.dict(os.environ, {"SF_ADAPTER_NAMESPACE": "-"}), sf_patch:
                with self.assertRaises(Exception, msg="op %s should be rejected" % op):
                    self.api.lambda_handler(
                        build_event(op, query="SELECT Id FROM Account"), None)
            sf.query.assert_not_called()
            sf.search.assert_not_called()

    def test_removed_op_error_names_op_and_replacements(self):
        """The error names the removed op, says 'removed', and points to the safe ops."""
        for op in REMOVED_OPS:
            sf_patch, sf = self._patched_salesforce()
            with patch.dict(os.environ, {"SF_ADAPTER_NAMESPACE": "-"}), sf_patch:
                with self.assertRaises(Exception) as ctx:
                    self.api.lambda_handler(
                        build_event(op, query="SELECT Id FROM Account"), None)
            message = str(ctx.exception)
            self.assertIn(op, message)
            self.assertIn("removed", message.lower())
            # Points to the safe replacements.
            self.assertIn("search", message)
            self.assertIn("lookup", message)

    def test_removed_op_is_distinct_from_unknown_op(self):
        """A removed op gets the specific 'removed' error, not the generic unknown-op error."""
        sf_patch, sf = self._patched_salesforce()
        with patch.dict(os.environ, {"SF_ADAPTER_NAMESPACE": "-"}), sf_patch:
            with self.assertRaises(Exception) as ctx:
                self.api.lambda_handler(build_event("query", query="SELECT Id"), None)
        self.assertNotEqual(str(ctx.exception), "sf_operation unknown")

    def test_removed_functions_no_longer_defined(self):
        """The free-form function definitions are gone from the module entirely."""
        for name in REMOVED_OPS:
            self.assertFalse(
                hasattr(self.api, name),
                "sfInvokeAPI.%s should have been removed" % name)

    # --- unknown op path unchanged ------------------------------------------------------

    def test_unknown_op_still_raises(self):
        sf_patch, sf = self._patched_salesforce()
        with patch.dict(os.environ, {"SF_ADAPTER_NAMESPACE": "-"}), sf_patch:
            with self.assertRaises(Exception):
                self.api.lambda_handler(build_event("bogusOperation"), None)

    # --- surviving ops still work -------------------------------------------------------

    def test_surviving_ops_still_dispatch(self):
        """lookup, search, searchOne and create still dispatch to the real functions."""
        # lookup: validated against the schema, then sf.query runs.
        sf_patch, sf = self._patched_salesforce()
        sf.describe_sObject.return_value = {
            'name': 'Account', 'fields': [{'name': 'Id'}, {'name': 'Name'}]}
        with patch.dict(os.environ, {"SF_ADAPTER_NAMESPACE": "-"}), sf_patch:
            self.api.lambda_handler(
                build_event("lookup", sf_object="Account", sf_fields="Id", Name="Acme"), None)
        sf.query.assert_called_once()

        # search: uses the safe parameterizedSearch path.
        sf_patch, sf = self._patched_salesforce()
        sf.parameterizedSearch.return_value = []
        sf.describe_sObject.return_value = {
            'name': 'Account', 'fields': [{'name': 'Id'}, {'name': 'Name'}]}
        with patch.dict(os.environ, {"SF_ADAPTER_NAMESPACE": "-"}), sf_patch:
            self.api.lambda_handler(
                build_event("search", q="Acme", sf_fields="Id, Name", sf_object="Account"), None)
        sf.parameterizedSearch.assert_called_once()
        sf.query.assert_not_called()

        # searchOne: also the safe parameterizedSearch path.
        sf_patch, sf = self._patched_salesforce()
        sf.parameterizedSearch.return_value = []
        sf.describe_sObject.return_value = {
            'name': 'Account', 'fields': [{'name': 'Id'}, {'name': 'Name'}]}
        with patch.dict(os.environ, {"SF_ADAPTER_NAMESPACE": "-"}), sf_patch:
            self.api.lambda_handler(
                build_event("searchOne", q="Acme", sf_fields="Id, Name", sf_object="Account"), None)
        sf.parameterizedSearch.assert_called_once()

        # create: no query, just sf.create.
        sf_patch, sf = self._patched_salesforce()
        sf.create.return_value = "001"
        with patch.dict(os.environ, {"SF_ADAPTER_NAMESPACE": "-"}), sf_patch:
            resp = self.api.lambda_handler(
                build_event("create", sf_object="Account", Name="Acme"), None)
        self.assertEqual(resp, {"Id": "001"})
        sf.create.assert_called_once()


if __name__ == "__main__":
    unittest.main()
