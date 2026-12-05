"""
Tests for search input validation in the sfInvokeAPI search and searchOne operations.

These assert:
  - supported search terms (words, digits, phone numbers, email-like values, names with
    apostrophes, non-English letters and combining marks) are sent to Salesforce exactly as
    provided, with an unchanged request body;
  - unsupported search terms (wildcards, double quotes, backslashes, braces, brackets, other
    unsupported punctuation, empty / too long / non-string values, and the words
    AND / OR / NOT) are rejected with an "Invalid q" error and parameterizedSearch is never
    called;
  - unknown objects, unknown fields, and field functions such as toLabel(Name) are rejected;
  - overallLimit (search only) must be a whole number from 1 to 2000, given as an int or a
    string of digits, and is sent with the caller's value and type;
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

KNOWN_OBJECTS = {"Account", "Contact"}

VALID_TERMS = [
    "Acme",
    "Acme Corp Retail",
    "5551234567",
    "a.b@c.com",
    "Smith, John",
    "first_last",
    "  Acme  ",
    "Müller",
    "José García",
    "東京",
    "Москва",
    "x" * 1000,
    "+15550100199",
    "555-010-0123",
    "(555) 010-0145",
    "O'Brien",
    "jane.doe@example.com",
    "A&B Corp",
    "Case #123",
    "a/b",
    "10:30",
    "Jose\u0301",
    "\u0926\u0947\u0935\u0928\u093e\u0917\u0930\u0940",
    "\u0905\u0928\u093f\u0932 \u0915\u0941\u092e\u093e\u0930",
]

# Exact error message for each class of rejected search term.
MSG_UNSUPPORTED_CHARS = "Invalid q: the search term contains characters that are not supported"
MSG_OPERATOR_WORDS = "Invalid q: the words AND, OR, and NOT are not supported as search terms"
MSG_NOT_STRING = "Invalid q: the search term must be a string"
MSG_EMPTY = "Invalid q: the search term must not be empty"
MSG_TOO_LONG = "Invalid q: the search term must be at most 1000 characters"

UNSUPPORTED_CHAR_TERMS = [
    "Acme*", "Ac?me", 'Acme"', "{Acme}", "Acme}", "[Acme]", "Acme]", "Acme|Corp", "Acme!",
    "~Acme", "Acme^2", "100%", "Acme\\", "Acme\tCorp", "Acme\nCorp",
]

OPERATOR_WORD_TERMS = [
    "Acme or Globex", "Acme AND Globex", "Not Acme", "OR", "Acme AND NOT Globex",
    "Acme OR(Globex)", "(Acme)or(Globex)", "(Acme) (NOT) Globex",
]

EMPTY_TERMS = ["", "   "]

TOO_LONG_TERMS = ["x" * 1001, "  " + "x" * 1001 + "  "]

NON_STRING_TERMS = [None, 123, ["Acme"], {"q": "Acme"}, True]

# Look-alikes of OR from other scripts or with extra marks are ordinary text to the search
# service, so they are accepted as search terms.
OPERATOR_LOOK_ALIKE_TERMS = [
    "Doe \uff2f\uff32 Smith",
    "Doe \uff4f\uff52 Smith",
    "Doe OR\ufe0f Smith",
    "Doe OR\u034f Smith",
    "Doe OR\u0301 Smith",
    "Doe \u0301OR Smith",
    "Doe \u039fR Smith",
    "Doe \u041eR Smith",
    "Doe \u1d3c\u1d3f Smith",
]


def build_event(sf_operation, **params):
    """Build the Amazon Connect invocation event the handler expects."""
    parameters = {"sf_operation": sf_operation}
    parameters.update(params)
    return {"Details": {"Parameters": parameters}}


def make_sf(records=None):
    sf = MagicMock()
    sf.parameterizedSearch.return_value = records if records is not None else []

    def describe(sf_object):
        if sf_object not in KNOWN_OBJECTS:
            raise Exception("NOT_FOUND: The requested resource does not exist")
        return {'fields': [{'name': 'Id'}, {'name': 'Name'}]}

    sf.describe_sObject.side_effect = describe
    return sf


class SearchInputValidationTest(unittest.TestCase):

    def setUp(self):
        import sfInvokeAPI
        self.api = sfInvokeAPI

    def _call(self, op, sf, **params):
        base = {"q": "Acme", "sf_fields": "Id, Name", "sf_object": "Account"}
        base.update(params)
        return getattr(self.api, op)(sf=sf, **base)

    def _sent_data(self, sf):
        sf.parameterizedSearch.assert_called_once()
        return sf.parameterizedSearch.call_args.kwargs['data']

    def _expected_body(self, op, q="Acme", fields=None, sf_object="Account", limit=100):
        body = {
            'q': q,
            'fields': fields if fields is not None else ["Id", "Name"],
            'sobjects': [{'name': sf_object}],
        }
        if op == "search":
            body['overallLimit'] = limit
        return body

    def _assert_rejected(self, op, sf, **params):
        with self.assertRaises(Exception, msg="%s with %r" % (op, params)) as ctx:
            self._call(op, sf, **params)
        sf.parameterizedSearch.assert_not_called()
        return ctx

    def _assert_term_rejected(self, op, q, expected_message):
        ctx = self._assert_rejected(op, make_sf(), q=q)
        self.assertEqual(str(ctx.exception), expected_message, msg="%s with q=%r" % (op, q))

    # --- q: supported terms -------------------------------------------------------------

    def test_supported_terms_are_sent_unchanged(self):
        for op in SEARCH_OPS:
            for q in VALID_TERMS:
                sf = make_sf()
                self._call(op, sf, q=q)
                self.assertEqual(self._sent_data(sf), self._expected_body(op, q=q),
                                 msg="%s with q=%r" % (op, q))

    def test_operator_words_inside_other_words_are_supported(self):
        for op in SEARCH_OPS:
            for q in ["Oregon", "Andrew Notley", "Corp", "Or-Tools", "O'Not", "and/or"]:
                sf = make_sf()
                self._call(op, sf, q=q)
                self.assertEqual(self._sent_data(sf)['q'], q)

    def test_operator_look_alikes_are_supported(self):
        for op in SEARCH_OPS:
            for q in OPERATOR_LOOK_ALIKE_TERMS:
                sf = make_sf()
                self._call(op, sf, q=q)
                self.assertEqual(self._sent_data(sf), self._expected_body(op, q=q),
                                 msg="%s with q=%r" % (op, q))

    def test_relationship_field_path_is_supported(self):
        for op in SEARCH_OPS:
            sf = make_sf()
            self._call(op, sf, sf_object="Contact", sf_fields="Id, Name, Account.Name")
            self.assertEqual(self._sent_data(sf), self._expected_body(
                op, fields=["Id", "Name", "Account.Name"], sf_object="Contact"))

    # --- q: unsupported terms -----------------------------------------------------------

    def _assert_terms_rejected(self, terms, expected_message):
        for op in SEARCH_OPS:
            for q in terms:
                self._assert_term_rejected(op, q, expected_message)

    def test_unsupported_characters_are_rejected(self):
        self._assert_terms_rejected(UNSUPPORTED_CHAR_TERMS, MSG_UNSUPPORTED_CHARS)

    def test_operator_words_are_rejected(self):
        self._assert_terms_rejected(OPERATOR_WORD_TERMS, MSG_OPERATOR_WORDS)

    def test_non_string_terms_are_rejected(self):
        self._assert_terms_rejected(NON_STRING_TERMS, MSG_NOT_STRING)

    def test_empty_terms_are_rejected(self):
        self._assert_terms_rejected(EMPTY_TERMS, MSG_EMPTY)

    def test_too_long_terms_are_rejected(self):
        self._assert_terms_rejected(TOO_LONG_TERMS, MSG_TOO_LONG)

    # --- sf_object / sf_fields ----------------------------------------------------------

    def test_unknown_object_is_rejected(self):
        for op in SEARCH_OPS:
            sf = make_sf()
            with self.assertRaises(Exception) as ctx:
                self._call(op, sf, sf_object="NotAnObject__c")
            self.assertIn("Invalid sf_object", str(ctx.exception))
            sf.parameterizedSearch.assert_not_called()

    def test_field_list_is_sent_as_validated(self):
        """sf_fields is split on commas and trimmed the same way it is validated, so the
        request carries exactly the validated field names."""
        cases = {
            "Id, Name": ["Id", "Name"],
            "Id,Name": ["Id", "Name"],
            "Id ,Name": ["Id", "Name"],
            " Id, Name ": ["Id", "Name"],
            "Id, Name,": ["Id", "Name"],
            "Id": ["Id"],
        }
        for op in SEARCH_OPS:
            for sf_fields, expected in cases.items():
                sf = make_sf()
                self._call(op, sf, sf_fields=sf_fields)
                self.assertEqual(self._sent_data(sf), self._expected_body(op, fields=expected),
                                 msg="%s with sf_fields=%r" % (op, sf_fields))

    def test_field_list_with_relationship_path_is_sent_as_validated(self):
        for op in SEARCH_OPS:
            sf = make_sf()
            self._call(op, sf, sf_object="Contact", sf_fields="Id,Account.Name ,Name")
            self.assertEqual(self._sent_data(sf), self._expected_body(
                op, fields=["Id", "Account.Name", "Name"], sf_object="Contact"))

    def test_empty_field_list_is_rejected(self):
        for op in SEARCH_OPS:
            for sf_fields in ["", " , ", ","]:
                self._assert_rejected(op, make_sf(), sf_fields=sf_fields)

    def test_unknown_field_is_rejected(self):
        for op in SEARCH_OPS:
            self._assert_rejected(op, make_sf(), sf_fields="Id, NotAField__c")

    def test_field_functions_are_rejected(self):
        for op in SEARCH_OPS:
            for fields in ["Id, toLabel(Name)", "convertCurrency(Name)", "format(Name)",
                           "Id, Name n"]:
                self._assert_rejected(op, make_sf(), sf_fields=fields)

    def test_non_string_fields_are_rejected(self):
        for op in SEARCH_OPS:
            self._assert_rejected(op, make_sf(), sf_fields=["Id", "Name"])

    # --- overallLimit (search only) -----------------------------------------------------

    def test_valid_overall_limit_is_sent_unchanged(self):
        sf = make_sf()
        self._call("search", sf)
        self.assertEqual(self._sent_data(sf), self._expected_body("search", limit=100))
        for limit in [1, 2000, "25", 100, "2000"]:
            sf = make_sf()
            self._call("search", sf, overallLimit=limit)
            sent = self._sent_data(sf)
            self.assertEqual(sent, self._expected_body("search", limit=limit))
            self.assertIs(type(sent['overallLimit']), type(limit))

    def test_invalid_overall_limit_is_rejected(self):
        for limit in [0, 2001, "0", "2001", "-1", -1, "abc", "", " 25", "2.5", 1.5, True,
                      False, None, [25]]:
            self._assert_rejected("search", make_sf(), overallLimit=limit)

    # --- via lambda_handler -------------------------------------------------------------

    def _handle(self, sf, op, **params):
        base = {"q": "Acme", "sf_fields": "Id, Name", "sf_object": "Account"}
        base.update(params)
        with patch.object(self.api, "Salesforce", return_value=sf):
            return self.api.lambda_handler(build_event(op, **base), None)

    def test_handler_sends_supported_requests_unchanged(self):
        for op in SEARCH_OPS:
            for q in ["Acme", "a.b@c.com", "José García", "+15550100199", "(555) 010-0145",
                      "O'Brien", "Jose\u0301"]:
                sf = make_sf()
                self._handle(sf, op, q=q)
                self.assertEqual(self._sent_data(sf), self._expected_body(op, q=q))
        for op in SEARCH_OPS:
            sf = make_sf()
            self._handle(sf, op, sf_fields="Id,Name")
            self.assertEqual(self._sent_data(sf), self._expected_body(op))
        sf = make_sf()
        self._handle(sf, "search", overallLimit="25")
        self.assertEqual(self._sent_data(sf), self._expected_body("search", limit="25"))

    def test_handler_rejects_unsupported_inputs(self):
        cases = [
            {"q": "Acme*"},
            {"q": "Acme OR Globex"},
            {"q": "Acme OR(Globex)"},
            {"q": 'Acme"'},
            {"q": ""},
            {"sf_object": "NotAnObject__c"},
            {"sf_fields": "Id, toLabel(Name)"},
            {"sf_fields": "Id, NotAField__c"},
        ]
        for op in SEARCH_OPS:
            for params in cases:
                sf = make_sf()
                with self.assertRaises(Exception, msg="%s with %r" % (op, params)):
                    self._handle(sf, op, **params)
                sf.parameterizedSearch.assert_not_called()
        for limit in [0, 2001, "abc"]:
            sf = make_sf()
            with self.assertRaises(Exception):
                self._handle(sf, "search", overallLimit=limit)
            sf.parameterizedSearch.assert_not_called()


if __name__ == "__main__":
    unittest.main()
