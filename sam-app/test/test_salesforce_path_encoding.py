"""
Tests for REST path segment encoding in salesforce.py and object name validation in the
sfInvokeAPI create / update / delete operations.

salesforce.py percent-encodes every caller-derived value it places into a REST URL path, so
each value occupies exactly one path segment. The exception is update_by_external, which the
reporting Lambdas call with IDs built from Amazon Connect data; it keeps the unencoded form so
upserts match existing records. These tests cover:
1. Ordinary object names and record IDs produce exactly the same URL as before, for every
   method that builds a path from caller values.
2. Values containing '/', '../', '?', '#', '%' or a space are percent-encoded.
3. describe_sObject still caches by the original object name.
4. sfInvokeAPI create / update / delete validate sf_object before any write, and the
   AC_ContactChannelAnalytics__c handling is unchanged, including through lambda_handler.
"""

import os
import sys
import unittest
from unittest.mock import MagicMock, patch

# sfInvokeAPI reads SF_ADAPTER_NAMESPACE at import time; set it before importing.
os.environ.setdefault("SF_ADAPTER_NAMESPACE", "-")

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'lambda_functions'))

HOST = 'https://example.my.salesforce.com'
VERSION = 'v67.0'
BASE = '%s/services/data/%s' % (HOST, VERSION)

# (raw value, expected encoded segment)
SPECIAL_VALUES = [
    ('a/b', 'a%2Fb'),
    ('../Account', '..%2FAccount'),
    ('001?x=1', '001%3Fx%3D1'),
    ('001#frag', '001%23frag'),
    ('100%', '100%25'),
    ('a b', 'a%20b'),
]


def build_salesforce():
    """A Salesforce instance with __init__ bypassed and makeRequest stubbed, so only URL
    construction is exercised."""
    from salesforce import Salesforce

    sf = Salesforce.__new__(Salesforce)
    sf.host = HOST
    sf.version = VERSION
    sf.request = MagicMock()
    resp = MagicMock()
    resp.status_code = 204
    resp.json.return_value = {'id': '001000000000001AAA', 'fields': [{'name': 'Name'}]}
    sf.makeRequest = MagicMock(return_value=resp)
    return sf


def requested_url(sf):
    return sf.makeRequest.call_args.kwargs['url']


class TestPathUnchangedForOrdinaryValues(unittest.TestCase):
    """Real object names and IDs (letters, digits, underscore) give the same URL as before."""

    def setUp(self):
        import salesforce
        self.salesforce = salesforce
        salesforce._DESCRIBE_CACHE.clear()
        salesforce._FIELD_PRESENCE_CACHE.clear()

    def tearDown(self):
        self.salesforce._DESCRIBE_CACHE.clear()
        self.salesforce._FIELD_PRESENCE_CACHE.clear()

    def test_update_url_unchanged(self):
        sf = build_salesforce()
        sf.update('Account', '001000000000001AAA', {'Name': 'Acme'})
        self.assertEqual(requested_url(sf), BASE + '/sobjects/Account/001000000000001AAA')
        self.assertEqual(sf.makeRequest.call_args.kwargs['data'], {'Name': 'Acme'})

    def test_update_by_external_url_unchanged(self):
        sf = build_salesforce()
        sf.update_by_external('ns__AC_QueueMetrics__c', 'ns__Queue_Id__c', 'abc123', {'Name': 'Q'})
        self.assertEqual(requested_url(sf),
                         BASE + '/sobjects/ns__AC_QueueMetrics__c/ns__Queue_Id__c/abc123')

    def test_create_url_unchanged(self):
        sf = build_salesforce()
        self.assertEqual(sf.create('AC_ContactChannelAnalytics__c', {'Name': 'x'}), '001000000000001AAA')
        self.assertEqual(requested_url(sf), BASE + '/sobjects/AC_ContactChannelAnalytics__c')

    def test_delete_url_unchanged(self):
        sf = build_salesforce()
        sf.delete('Contact', '003000000000001AAA')
        self.assertEqual(requested_url(sf), BASE + '/sobjects/Contact/003000000000001AAA')

    def test_describe_sobject_url_unchanged(self):
        sf = build_salesforce()
        sf.describe_sObject('Account')
        self.assertEqual(requested_url(sf), BASE + '/sobjects/Account/describe')

    def test_is_field_in_sobject_url_unchanged(self):
        sf = build_salesforce()
        self.assertTrue(sf.isFieldInSObject('AC_QueueMetrics__c', 'Name'))
        self.assertEqual(requested_url(sf), BASE + '/sobjects/AC_QueueMetrics__c/describe')

    def test_create_chatter_comment_url_unchanged(self):
        sf = build_salesforce()
        sf.createChatterComment('0D5000000000001AAA',
                                {'sf_commentType': 'Text', 'sf_commentMessage': 'hi'})
        self.assertEqual(requested_url(sf),
                         BASE + '/chatter/feed-elements/0D5000000000001AAA/capabilities/comments/items')


class TestPathSegmentsAreEncoded(unittest.TestCase):
    """Values with reserved or special characters are percent-encoded into one segment."""

    def setUp(self):
        import salesforce
        self.salesforce = salesforce
        salesforce._DESCRIBE_CACHE.clear()
        salesforce._FIELD_PRESENCE_CACHE.clear()

    def tearDown(self):
        self.salesforce._DESCRIBE_CACHE.clear()
        self.salesforce._FIELD_PRESENCE_CACHE.clear()

    def test_update_encodes_object_and_id(self):
        for raw, enc in SPECIAL_VALUES:
            with self.subTest(value=raw):
                sf = build_salesforce()
                sf.update(raw, raw, {})
                self.assertEqual(requested_url(sf), BASE + '/sobjects/%s/%s' % (enc, enc))

    def test_update_by_external_is_not_encoded(self):
        """update_by_external keeps the external ID exactly as built by the reporting Lambdas,
        so upserts keep matching records that were written with the unencoded form."""
        sf = build_salesforce()
        external_id = 'jane+test@example.com2026-11-07T10:00:00+00:00us-west-2'
        sf.update_by_external('ns__AC_AgentPerformance__c', 'ns__AC_Record_Id__c', external_id, {})
        self.assertEqual(requested_url(sf),
                         BASE + '/sobjects/ns__AC_AgentPerformance__c/ns__AC_Record_Id__c/' + external_id)

    def test_create_encodes_object(self):
        for raw, enc in SPECIAL_VALUES:
            with self.subTest(value=raw):
                sf = build_salesforce()
                sf.create(raw, {})
                self.assertEqual(requested_url(sf), BASE + '/sobjects/%s' % enc)

    def test_delete_encodes_object_and_id(self):
        for raw, enc in SPECIAL_VALUES:
            with self.subTest(value=raw):
                sf = build_salesforce()
                sf.delete(raw, raw)
                self.assertEqual(requested_url(sf), BASE + '/sobjects/%s/%s' % (enc, enc))

    def test_describe_sobject_encodes_object(self):
        for raw, enc in SPECIAL_VALUES:
            with self.subTest(value=raw):
                sf = build_salesforce()
                sf.describe_sObject(raw)
                self.assertEqual(requested_url(sf), BASE + '/sobjects/%s/describe' % enc)

    def test_is_field_in_sobject_encodes_object(self):
        for raw, enc in SPECIAL_VALUES:
            with self.subTest(value=raw):
                sf = build_salesforce()
                sf.isFieldInSObject(raw, 'Name')
                self.assertEqual(requested_url(sf), BASE + '/sobjects/%s/describe' % enc)

    def test_create_chatter_comment_encodes_feed_element_id(self):
        for raw, enc in SPECIAL_VALUES:
            with self.subTest(value=raw):
                sf = build_salesforce()
                sf.createChatterComment(raw, {'sf_commentType': 'Text', 'sf_commentMessage': 'hi'})
                self.assertEqual(requested_url(sf),
                                 BASE + '/chatter/feed-elements/%s/capabilities/comments/items' % enc)

    def test_non_string_id_is_encoded_as_text(self):
        sf = build_salesforce()
        sf.delete('Contact', 12345)
        self.assertEqual(requested_url(sf), BASE + '/sobjects/Contact/12345')

    def test_describe_cache_keyed_by_original_name(self):
        sf = build_salesforce()
        sf.describe_sObject('a/b')
        self.assertIn('a/b', self.salesforce._DESCRIBE_CACHE)
        self.assertNotIn('a%2Fb', self.salesforce._DESCRIBE_CACHE)
        sf.describe_sObject('a/b')
        self.assertEqual(sf.makeRequest.call_count, 1)

    def test_field_presence_cache_keyed_by_original_name(self):
        sf = build_salesforce()
        sf.isFieldInSObject('a/b', 'Name')
        self.assertIn(('a/b', 'Name'), self.salesforce._FIELD_PRESENCE_CACHE)


KNOWN_OBJECTS = {'Account', 'Contact', 'Attachment', 'AC_ContactChannelAnalytics__c'}


def build_sf_mock():
    """A Salesforce double whose describe_sObject raises for objects not in KNOWN_OBJECTS,
    matching the real client, which raises when the object does not exist."""
    sf = MagicMock()

    def describe(sobject):
        if sobject not in KNOWN_OBJECTS:
            raise Exception("NOT_FOUND: The requested resource does not exist")
        return {'name': sobject, 'fields': []}

    sf.describe_sObject.side_effect = describe
    sf.create.return_value = '001000000000001AAA'
    sf.update.return_value = 204
    sf.delete.return_value = None
    return sf


def build_event(sf_operation, **params):
    parameters = {'sf_operation': sf_operation}
    parameters.update(params)
    return {'Details': {'Parameters': parameters}}


class TestInvokeApiObjectValidation(unittest.TestCase):

    def setUp(self):
        import sfInvokeAPI
        self.api = sfInvokeAPI

    def test_create_rejects_unknown_object_before_write(self):
        sf = build_sf_mock()
        with self.assertRaises(Exception) as ctx:
            self.api.create(sf=sf, sf_object='NotAnObject__c', Name='x')
        self.assertIn('Invalid sf_object', str(ctx.exception))
        sf.create.assert_not_called()

    def test_update_rejects_unknown_object_before_write(self):
        sf = build_sf_mock()
        with self.assertRaises(Exception):
            self.api.update(sf=sf, sf_object='Account/001000000000001AAA', sf_id='x', Name='x')
        sf.update.assert_not_called()

    def test_delete_rejects_unknown_object_before_write(self):
        sf = build_sf_mock()
        with self.assertRaises(Exception):
            self.api.delete(sf=sf, sf_object='../Account', sf_id='001000000000001AAA')
        sf.delete.assert_not_called()

    def test_empty_object_rejected(self):
        sf = build_sf_mock()
        for func, kwargs in ((self.api.create, {}),
                             (self.api.update, {'sf_id': '001'}),
                             (self.api.delete, {'sf_id': '001'})):
            with self.subTest(func=func.__name__):
                with self.assertRaises(Exception):
                    func(sf=sf, sf_object='', **kwargs)
        sf.create.assert_not_called()
        sf.update.assert_not_called()
        sf.delete.assert_not_called()

    def test_create_known_object_parses_dates(self):
        sf = build_sf_mock()
        with patch.object(self.api, 'parse_date', side_effect=lambda v: 'parsed:' + v):
            resp = self.api.create(sf=sf, sf_object='Account', Name='Acme')
        self.assertEqual(resp, {'Id': '001000000000001AAA'})
        sf.describe_sObject.assert_called_with('Account')
        sf.create.assert_called_once_with(sobject='Account', data={'Name': 'parsed:Acme'})

    def test_update_known_object(self):
        sf = build_sf_mock()
        with patch.object(self.api, 'parse_date', side_effect=lambda v: 'parsed:' + v):
            resp = self.api.update(sf=sf, sf_object='Contact', sf_id='003000000000001AAA', Name='A')
        self.assertEqual(resp, {'Status': 204})
        sf.update.assert_called_once_with(
            sobject='Contact', sobj_id='003000000000001AAA', data={'Name': 'parsed:A'})

    def test_delete_known_object(self):
        sf = build_sf_mock()
        resp = self.api.delete(sf=sf, sf_object='Contact', sf_id='003000000000001AAA')
        self.assertEqual(resp, {'Response': None})
        sf.delete.assert_called_once_with(sobject='Contact', sobject_id='003000000000001AAA')

    def test_contact_channel_analytics_create_keeps_raw_values(self):
        """The AC_ContactChannelAnalytics__c object still skips date parsing on create."""
        sf = build_sf_mock()
        obj = self.api.pnamespace + 'AC_ContactChannelAnalytics__c'
        KNOWN_OBJECTS.add(obj)
        with patch.object(self.api, 'parse_date', side_effect=AssertionError('not expected')):
            resp = self.api.create(sf=sf, sf_object=obj, Categories__c='a|b')
        self.assertEqual(resp, {'Id': '001000000000001AAA'})
        sf.describe_sObject.assert_called_with(obj)
        sf.create.assert_called_once_with(sobject=obj, data={'Categories__c': 'a|b'})

    def test_contact_channel_analytics_update_keeps_raw_values(self):
        """The AC_ContactChannelAnalytics__c object still skips date parsing on update."""
        sf = build_sf_mock()
        obj = self.api.pnamespace + 'AC_ContactChannelAnalytics__c'
        KNOWN_OBJECTS.add(obj)
        with patch.object(self.api, 'parse_date', side_effect=AssertionError('not expected')):
            resp = self.api.update(sf=sf, sf_object=obj, sf_id='a00000000000001AAA', Categories__c='a|b')
        self.assertEqual(resp, {'Status': 204})
        sf.update.assert_called_once_with(
            sobject=obj, sobj_id='a00000000000001AAA', data={'Categories__c': 'a|b'})


class TestInvokeApiObjectValidationThroughHandler(unittest.TestCase):

    def setUp(self):
        import sfInvokeAPI
        self.api = sfInvokeAPI

    def _run(self, sf, event):
        with patch.object(self.api, 'Salesforce', return_value=sf):
            return self.api.lambda_handler(event, None)

    def test_handler_rejects_unknown_object_for_writes(self):
        cases = [
            ('create', {'sf_object': 'NotAnObject__c', 'Name': 'x'}, 'create'),
            ('update', {'sf_object': 'NotAnObject__c', 'sf_id': '001', 'Name': 'x'}, 'update'),
            ('delete', {'sf_object': 'NotAnObject__c', 'sf_id': '001'}, 'delete'),
        ]
        for op, params, method in cases:
            with self.subTest(op=op):
                sf = build_sf_mock()
                with self.assertRaises(Exception):
                    self._run(sf, build_event(op, **params))
                getattr(sf, method).assert_not_called()

    def test_handler_known_object_writes(self):
        sf = build_sf_mock()
        self.assertEqual(self._run(sf, build_event('create', sf_object='Account', Name='Acme')),
                         {'Id': '001000000000001AAA'})
        sf.create.assert_called_once()

        sf = build_sf_mock()
        self.assertEqual(self._run(sf, build_event('update', sf_object='Account',
                                                   sf_id='001000000000001AAA', Name='Acme')),
                         {'Status': 204})
        sf.update.assert_called_once()

        sf = build_sf_mock()
        self.assertEqual(self._run(sf, build_event('delete', sf_object='Account',
                                                   sf_id='001000000000001AAA')),
                         {'Response': None})
        sf.delete.assert_called_once_with(sobject='Account', sobject_id='001000000000001AAA')

    def test_handler_contact_channel_analytics_create(self):
        sf = build_sf_mock()
        obj = self.api.pnamespace + 'AC_ContactChannelAnalytics__c'
        KNOWN_OBJECTS.add(obj)
        resp = self._run(sf, build_event('create', sf_object=obj, Categories__c='a|b'))
        self.assertEqual(resp, {'Id': '001000000000001AAA'})
        sf.create.assert_called_once_with(sobject=obj, data={'Categories__c': 'a|b'})


if __name__ == '__main__':
    unittest.main()
