"""
Unit tests for isFieldInSObject field-presence caching in salesforce.py.

The real-time queue-metrics function calls isFieldInSObject once per queue on a
continuous loop. Before caching, each call issued a DescribeSObject request and
logged the object's full field metadata array at INFO, which drove the deployed
log group into the terabytes and burned Salesforce API quota.

These tests cover:
1. The full field-metadata array is never logged; only the boolean outcome is.
2. Within the TTL, repeated calls are served from cache (one describe, not N).
3. After the TTL expires, the describe is re-issued, so a field added to the org
   by a managed-package upgrade is detected without a Lambda cold start.
4. Distinct (sobject, field) keys are cached independently.
"""

import os
import sys
import unittest
from unittest.mock import MagicMock, patch

# Add the lambda_functions directory to the path so we can import salesforce
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'lambda_functions'))


def make_response(field_names):
    """A fake HTTP response whose .json() mimics a DescribeSObject payload."""
    resp = MagicMock()
    resp.json.return_value = {'fields': [{'name': n} for n in field_names]}
    return resp


def build_salesforce():
    """A Salesforce instance whose __init__ is bypassed, with the request plumbing
    stubbed so isFieldInSObject exercises only the caching/logging logic."""
    from salesforce import Salesforce

    sf = Salesforce.__new__(Salesforce)
    sf.host = 'https://example.my.salesforce.com'
    sf.version = 'v67.0'
    sf.request = MagicMock()
    sf.makeRequest = MagicMock()
    return sf


class TestIsFieldInSObjectCaching(unittest.TestCase):

    def setUp(self):
        import salesforce
        self.salesforce = salesforce
        # Each test starts from an empty, wide-open cache.
        salesforce._FIELD_PRESENCE_CACHE.clear()
        salesforce._DESCRIBE_CACHE.clear()
        self._ttl_patch = patch.object(salesforce, '_FIELD_PRESENCE_TTL_SECONDS', 900)
        self._ttl_patch.start()

    def tearDown(self):
        self._ttl_patch.stop()
        self.salesforce._FIELD_PRESENCE_CACHE.clear()
        self.salesforce._DESCRIBE_CACHE.clear()

    def test_describe_sobject_is_cached_within_ttl(self):
        """Repeated describe_sObject calls within the TTL issue exactly one HTTP request."""
        sf = build_salesforce()
        sf.makeRequest.return_value = make_response(['Id', 'Name'])
        with patch('time.time', return_value=1000.0):
            for _ in range(5):
                sf.describe_sObject('Contact')
        self.assertEqual(sf.makeRequest.call_count, 1)

    def test_does_not_log_full_field_array(self):
        """The regression guard: the field metadata array must never be logged."""
        sf = build_salesforce()
        sf.makeRequest.return_value = make_response(['Region__c', 'Name'])

        with patch.object(self.salesforce, 'logger') as mock_logger:
            self.assertTrue(sf.isFieldInSObject('AC_QueueMetrics__c', 'Region__c'))
            logged = ' '.join(str(c.args[0]) for c in mock_logger.info.call_args_list)

        self.assertNotIn('Describe SObject Fields', logged)
        # The outcome is still logged, compactly.
        self.assertIn('Region__c', logged)
        self.assertIn('True', logged)

    def test_served_from_cache_within_ttl(self):
        """N calls within the TTL issue exactly one describe."""
        sf = build_salesforce()
        sf.makeRequest.return_value = make_response(['Region__c'])

        with patch('time.time', return_value=1000.0):
            for _ in range(50):
                self.assertTrue(sf.isFieldInSObject('AC_QueueMetrics__c', 'Region__c'))

        self.assertEqual(sf.makeRequest.call_count, 1)

    def test_recheck_after_ttl_detects_new_field(self):
        """After the TTL, a field added to the org since the first check is picked up."""
        sf = build_salesforce()
        # First describe: field absent. Second describe: field now present.
        sf.makeRequest.side_effect = [
            make_response(['Name']),
            make_response(['Name', 'Region__c']),
        ]

        with patch('time.time', return_value=1000.0):
            self.assertFalse(sf.isFieldInSObject('AC_QueueMetrics__c', 'Region__c'))
        # Still within TTL — cached False, no new describe.
        with patch('time.time', return_value=1000.0 + 899):
            self.assertFalse(sf.isFieldInSObject('AC_QueueMetrics__c', 'Region__c'))
            self.assertEqual(sf.makeRequest.call_count, 1)
        # TTL elapsed — re-describe, now True.
        with patch('time.time', return_value=1000.0 + 901):
            self.assertTrue(sf.isFieldInSObject('AC_QueueMetrics__c', 'Region__c'))
            self.assertEqual(sf.makeRequest.call_count, 2)

    def test_distinct_keys_cached_independently(self):
        """Different (sobject, field) pairs do not share a cache slot."""
        sf = build_salesforce()
        sf.makeRequest.side_effect = [
            make_response(['Region__c']),
            make_response(['Name']),
        ]

        with patch('time.time', return_value=1000.0):
            self.assertTrue(sf.isFieldInSObject('AC_QueueMetrics__c', 'Region__c'))
            self.assertFalse(sf.isFieldInSObject('AC_ContactTraceRecord__c', 'Region__c'))

        self.assertEqual(sf.makeRequest.call_count, 2)


if __name__ == '__main__':
    unittest.main()
