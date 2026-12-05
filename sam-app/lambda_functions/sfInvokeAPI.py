"""
You must have an AWS account to use the Amazon Connect CTI Adapter.
Downloading and/or using the Amazon Connect CTI Adapter is subject to the terms of the AWS Customer Agreement,
AWS Service Terms, and AWS Privacy Notice.

© 2017, Amazon Web Services, Inc. or its affiliates. All rights reserved.

NOTE:  Other license terms may apply to certain, identified software components
contained within or distributed with the Amazon Connect CTI Adapter if such terms are
included in the LibPhoneNumber-js and Salesforce Open CTI. For such identified components,
such other license terms will then apply in lieu of the terms above.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
"""

import os, json, re, phonenumbers, unicodedata
from salesforce import Salesforce
from datetime import datetime, timedelta
from sf_util import parse_date, text_replace_string
from log_util import logger, sanitize_log

pnamespace = os.environ['SF_ADAPTER_NAMESPACE']
if not pnamespace or pnamespace == '-':
    logger.info("SF_ADAPTER_NAMESPACE is empty")
    pnamespace = ''
else:
    pnamespace = pnamespace + "__"


# The free-form query operations (query, queryOne, searchSOSL, searchOneSOSL) accepted a
# caller-supplied query string and have been REMOVED. Callers must migrate to the supported
# parameterized operations: search / searchOne for text search, and lookup / lookup_all for
# schema-validated field lookups. A caller still passing one of the removed ops is rejected
# with a clear error (see lambda_handler).
_REMOVED_FREE_FORM_OPS = frozenset({"query", "queryOne", "searchSOSL", "searchOneSOSL"})


def removekey(d, key):
    r = dict(d)
    del r[key]
    return r


def escape_soql_string(value):
  """Escape a value for safe inclusion inside a single-quoted SOQL/SOSL string literal.
  Per Salesforce SOQL/SOSL rules the characters that must be escaped inside a quoted string
  are the backslash and the single quote; both are escaped with a backslash. The backslash
  is escaped first so the result is well-formed. Non-string values are coerced to str so
  numeric/None inputs are handled uniformly."""
  if not isinstance(value, str):
    value = str(value)
  return value.replace("\\", "\\\\").replace("'", "\\'")


def escape_soql_like_fragment(value):
  """Escape a value for use as a literal fragment inside a single-quoted SOQL LIKE pattern.
  Applies escape_soql_string (backslash, single quote), then escapes the LIKE wildcards
  % and _ as \\% and \\_ so they match the literal characters. SOQL accepts \\% and \\_
  only inside a LIKE pattern, so use this helper only for LIKE fragments."""
  return escape_soql_string(value).replace("%", "\\%").replace("_", "\\_")


def validate_object_name(sf, sf_object):
  """Validate a sObject name against the connected org's schema and return it unchanged.

  describe_sObject raises if the object does not exist, so a successful call confirms the
  name is a real object the integration user can see, and only validated object names are
  used to build the query. The caller's original string is returned as-is (SOQL object names
  are case-insensitive), so the emitted query is unchanged for valid inputs."""
  if not isinstance(sf_object, str) or not sf_object:
    raise Exception("sf_object must be a non-empty string")
  try:
    sf.describe_sObject(sf_object)
  except Exception as e:
    logger.error("Rejected unknown sf_object [%s]: %s" % (sanitize_log(sf_object), sanitize_log(str(e))))
    raise Exception("Invalid sf_object: not a known Salesforce object")
  return sf_object


# A single SOQL identifier segment: starts with a letter, then letters/digits/underscore.
# Object and field references are restricted to this form (or dotted paths of it) so only
# well-formed identifiers are placed into the query.
_SOQL_IDENTIFIER = re.compile(r'^[A-Za-z][A-Za-z0-9_]*$')


def validate_field_name(sf, sf_object, field):
  """Validate a field reference and return it unchanged.

  Two accepted shapes, both of which existing contact flows rely on:

  1. A plain field name (``Name``, ``mobilephone``): confirmed to exist on the sObject via
     describe_sObject (matched case-insensitively, since Amazon Connect attribute keys are
     frequently lowercased). The caller's original string is returned unchanged.
  2. A relationship path (``Account.Name``, ``Owner.Email``): valid SOQL whose leaf lives on
     a related object. There is no reliable relationship->object map from the existing
     helpers, so each dotted segment is required to be a plain SOQL identifier, which keeps
     the reference well-formed while allowing legitimate relationship traversals."""
  if not isinstance(field, str) or not field:
    raise Exception("Field name must be a non-empty string")

  field = field.strip()

  # Relationship / dotted path: validate each segment as a plain identifier.
  if "." in field:
    segments = field.split(".")
    for seg in segments:
      if not _SOQL_IDENTIFIER.match(seg):
        logger.error("Rejected malformed field path segment [%s] in [%s] on object [%s]"
                     % (sanitize_log(seg), sanitize_log(field), sanitize_log(sf_object)))
        raise Exception("Invalid field path: %s" % field)
    return field

  # Plain field name: must be a plain identifier AND a real field (checked case-insensitively).
  if not _SOQL_IDENTIFIER.match(field):
    logger.error("Rejected malformed field name [%s] on object [%s]" % (sanitize_log(field), sanitize_log(sf_object)))
    raise Exception("Invalid field name: %s" % field)

  if not _field_exists(sf, sf_object, field):
    logger.error("Rejected unknown field [%s] on object [%s]" % (sanitize_log(field), sanitize_log(sf_object)))
    raise Exception("Invalid field name for object: %s" % field)
  return field


def _field_exists(sf, sf_object, field):
  """True if ``field`` exists on ``sf_object`` (case-insensitive match), else False.
  Uses describe_sObject, mirroring the existing sf_util.get_field_mapping pattern."""
  try:
    describe = sf.describe_sObject(sf_object)
    fields = describe.get('fields', []) if isinstance(describe, dict) else []
  except Exception as e:
    logger.error("describe_sObject failed for [%s]: %s" % (sanitize_log(sf_object), sanitize_log(str(e))))
    raise Exception("Invalid sf_object: not a known Salesforce object")
  lowered = field.lower()
  for sf_field in fields:
    name = sf_field.get('name') if isinstance(sf_field, dict) else None
    if isinstance(name, str) and name.lower() == lowered:
      return True
  return False


def validate_field_list(sf, sf_object, sf_fields):
  """Validate the comma-separated SELECT field list (sf_fields) against the sObject.
  Returns a comma+space-joined list built only from validated field references, so the
  SELECT clause is composed only of known fields. The original sf_fields value is returned
  unchanged (for a string input) so the emitted SELECT clause is byte-for-byte the same as
  before; only validation is added."""
  if isinstance(sf_fields, str):
    field_names = [f.strip() for f in sf_fields.split(",")]
  elif isinstance(sf_fields, list):
    field_names = [str(f).strip() for f in sf_fields]
  else:
    raise Exception("sf_fields must be a comma-separated string or a list")

  validated_fields = []
  for field in field_names:
    if not field:
      continue
    validate_field_name(sf, sf_object, field)
    validated_fields.append(field)

  if not validated_fields:
    raise Exception("sf_fields must contain at least one valid field")

  # For a string input, return it unchanged so the SELECT clause is byte-for-byte identical;
  # for a list input, join only the validated (non-empty) field names.
  return sf_fields if isinstance(sf_fields, str) else ", ".join(validated_fields)

def lambda_handler(event, context):
  logger.info("event: %s" % sanitize_log(json.dumps(event)))
  sf = Salesforce()

  sf_operation = str(event['Details']['Parameters']['sf_operation'])
  parameters = dict(event['Details']['Parameters'])
  del parameters['sf_operation']
  event['Details']['Parameters'] = parameters

  # The free-form query operations (query, queryOne, searchSOSL, searchOneSOSL) have been
  # removed. Reject them explicitly BEFORE the dispatch table so a caller still passing one gets
  # a clear, actionable error naming the removed op and the supported replacements, rather than
  # the generic "sf_operation unknown". Never silently no-op.
  if sf_operation in _REMOVED_FREE_FORM_OPS:
    msg = ("sf_operation '%s' has been removed: the free-form query operations "
           "(query, queryOne, searchSOSL, searchOneSOSL) are no longer supported. "
           "Migrate to 'search'/'searchOne' for text search or "
           "'lookup'/'lookup_all' for field lookups." % sf_operation)
    logger.error(msg)
    raise Exception(msg)

  if(sf_operation == "lookup"):
    resp = lookup(sf=sf, **event['Details']['Parameters'])
  elif (sf_operation == "create"):
    resp = create(sf=sf, **event['Details']['Parameters'])
  elif (sf_operation == "update"):
    resp = update(sf=sf, **event['Details']['Parameters'])
  elif (sf_operation == "phoneLookup"):
    resp = phoneLookup(sf, event['Details']['Parameters']['sf_phone'], event['Details']['Parameters']['sf_fields'])
  elif (sf_operation == "delete"):
    resp = delete(sf=sf, **event['Details']['Parameters'])
  elif (sf_operation == "lookup_all"):
    resp = lookup_all(sf=sf, **event['Details']['Parameters'])
  elif (sf_operation == "createChatterPost"):
    resp = createChatterPost(sf=sf, **event['Details']['Parameters'])
  elif (sf_operation == "createChatterComment"):
    resp = createChatterComment(sf=sf, **event['Details']['Parameters'])
  elif (sf_operation == "search"):
    resp = search(sf=sf, **event['Details']['Parameters'])
  elif (sf_operation == "searchOne"):
    resp = searchOne(sf=sf, **event['Details']['Parameters'])
  else:
    msg = "sf_operation unknown"
    logger.error(msg)
    raise Exception(msg)
  
  logger.info("result: %s" % sanitize_log(str(resp)))
  return resp

# ****WARNING**** -- this function will be deprecated in future versions of the integration; please use search/searchOne.
def lookup(sf, sf_object, sf_fields, **kwargs):
  # Validate the object and every field name against the org schema before building the
  # query, and escape values inside where_parser, so the query is composed only of known
  # identifiers and quoted, escaped literals.
  sf_object = validate_object_name(sf, sf_object)
  safe_fields = validate_field_list(sf, sf_object, sf_fields)
  where = " AND ".join([where_parser(sf, sf_object, *item) for item in kwargs.items()])
  query = "SELECT %s FROM %s WHERE %s" % (safe_fields, sf_object, where)
  records = sf.query(query=query)
  count = len(records)
  result = records[0] if count > 0 else {}
  result['sf_count'] = count
  return result

def where_parser(sf, sf_object, key, value):
  # Validate the field name exists on the sObject and escape the value for its single-quoted
  # literal. validate_field_name returns the caller's original key unchanged (validated only),
  # so the emitted clause matches what the caller passed.
  #
  # Lookup values are matched exactly; pattern matching is not supported. A caller-supplied
  # value is never used as a LIKE pattern, so % and _ in a value are matched literally.
  key = validate_field_name(sf, sf_object, key)

  if key.lower() in ['mobilephone', 'homephone']:
    # Preserve the existing behaviour: slice the raw value into area/prefix/line fragments
    # for the phone LIKE. The pattern's % wildcards are added here, not taken from the value.
    # Each fragment is escaped as a LIKE literal (backslash, quote, % and _), so characters in
    # the value only ever match themselves; for all normal (digit/formatted) inputs the
    # emitted pattern is byte-for-byte unchanged.
    return "%s LIKE '%%%s%%%s%%%s%%'" % (
      key,
      escape_soql_like_fragment(value[-10:-7]),
      escape_soql_like_fragment(value[-7:-4]),
      escape_soql_like_fragment(value[-4:]),
    )

  # SOQL '=' has no wildcards, so a value containing % or _ is compared literally and needs
  # only the standard quoted-string escaping.
  return "%s='%s'" % (key, escape_soql_string(value))

def create(sf, sf_object, **kwargs):
  # Confirm sf_object is a known object before writing; the name is returned unchanged.
  sf_object = validate_object_name(sf, sf_object)
  # Temp fix for using pipe for ContactLensMatchedCategories
  data = {}
  if (sf_object == pnamespace + 'AC_ContactChannelAnalytics__c'):
    data = {k:v for k,v in kwargs.items()}
  else: 
    data = {k:parse_date(v) for k,v in kwargs.items()} 
  return {'Id':sf.create(sobject=sf_object, data=data)}

def update(sf, sf_object, sf_id, **kwargs):
  # Confirm sf_object is a known object before writing; the name is returned unchanged.
  sf_object = validate_object_name(sf, sf_object)
  # Temp fix for using pipe for ContactLensMatchedCategories
  data = {}
  if (sf_object == pnamespace + 'AC_ContactChannelAnalytics__c'):
    data = {k:v for k,v in kwargs.items()}
  else: 
    data = {k:parse_date(v) for k,v in kwargs.items()} 
  return {'Status':sf.update(sobject=sf_object, sobj_id=sf_id, data=data)}

def phoneLookup(sf, phone, sf_fields):
  if (phone.lower() == 'anonymous'):
    return {'sf_count':0}
  phone_national = str(phonenumbers.parse(phone, None).national_number)

  data = {
    'q':phone_national,
    'sobjects':[{'name': 'Contact'}],
    'fields': sf_fields.split(", ") if isinstance(sf_fields, str) else sf_fields
  }
  records = sf.parameterizedSearch(data=data)

  count = len(records)
  
  if (count > 0):
    result = records[0]   
  else:
    result = {}

  result['sf_count'] = count
  return result

def delete(sf, sf_object, sf_id):
  # Confirm sf_object is a known object before deleting; the name is returned unchanged.
  sf_object = validate_object_name(sf, sf_object)
  return {'Response': sf.delete(sobject=sf_object, sobject_id=sf_id)}

# ****WARNING**** -- this function will be deprecated in future versions of the integration; please use search/searchOne.
def lookup_all(sf, sf_object, sf_fields, **kwargs):
  sf_object = validate_object_name(sf, sf_object)
  safe_fields = validate_field_list(sf, sf_object, sf_fields)
  where = " AND ".join([where_parser(sf, sf_object, *item) for item in kwargs.items()])
  query_filter = (" WHERE " + where) if kwargs.__len__() > 0 else ''
  query = "SELECT %s FROM %s  %s" % (safe_fields, sf_object, query_filter)
  records = sf.query(query=query)

  count = len(records)
  result = {}
  
  if count > 0:
    recordArray = {}
    for record in records:
      recordArray[str(records.index(record))] = flatten_json(record)

    result['sf_records'] = recordArray
  else:
    result['sf_records'] = {}

  result['sf_count'] = count
  return flatten_json(result, '_')

def createChatterPost(sf, sf_feedElementType, sf_subjectId, sf_messageType, sf_message, **kwargs):
  formatted_message = text_replace_string(sf_message, kwargs)
  logger.info('Formatted message: %s', formatted_message)

  data = {'sf_feedElementType': sf_feedElementType,
          'sf_subjectId': sf_subjectId,
          'sf_messageType': sf_messageType,
          'sf_message': formatted_message,
          'sf_mention': kwargs.get('sf_mention','')}
    
  return {'Id': sf.createChatterPost(data)}


def createChatterComment(sf, sf_feedElementId, sf_commentType, sf_commentMessage, **kwargs):
  formatted_message = text_replace_string(sf_commentMessage, kwargs)
  logger.info('Formatted message: %s', formatted_message)

  data = {'sf_feedElementId': sf_feedElementId,
          'sf_commentType': sf_commentType,
          'sf_commentMessage': formatted_message}

  return {'Id': sf.createChatterComment(sfeedElementId=sf_feedElementId, data=data)}

def _reject_where_param(sf_operation, params):
  """Fail loud if a caller still passes the removed free-form 'where' filter to search/searchOne.

  The 'where' parameter is no longer supported, and silently dropping it would return broader
  results than the flow expects, so a non-empty value is rejected with a clear error. An absent
  key, None, or an empty / whitespace-only string is treated as "no filter" and allowed, because
  contact flows commonly send an unset attribute as an empty value; no filter is sent in that case.
  The key is matched case-insensitively ('where', 'Where', 'WHERE', ...) so a differently-cased
  key is rejected too rather than silently ignored. Note: before this change a whitespace-only
  value was forwarded as a filter; it is now treated as no filter."""
  for key, value in params.items():
    if not isinstance(key, str) or key.lower() != 'where':
      continue
    if value is None or str(value).strip() == "":
      continue
    _raise_where_unsupported(sf_operation)

def _raise_where_unsupported(sf_operation):
  msg = ("sf_operation '%s' no longer supports the 'where' parameter: the free-form filter "
         "is not supported for 'search'/'searchOne'. Remove 'where' from the parameters, or "
         "use 'lookup'/'lookup_all' for field filtering." % sf_operation)
  logger.error(msg)
  raise Exception(msg)

# Supported search terms for search / searchOne: letters and digits (any language, plus
# underscore), combining marks (so decomposed accented letters and scripts such as Devanagari
# work), the space character, and the punctuation . @ , + - ' ( ) # / & : so names, phone
# numbers, email-like values, and similar lookups work. Other characters, including search
# wildcards, double quotes, and backslashes, are not supported.
_SEARCH_TERM_WORD_CHAR = re.compile(r'\w')
_SEARCH_TERM_ALLOWED_PUNCTUATION = frozenset(" .@,+-'()#/&:")
_SEARCH_TERM_COMBINING_MARK_CATEGORIES = frozenset({"Mn", "Mc"})
# Separators used to find standalone operator words: whitespace and parentheses, so a word
# such as OR written directly next to a parenthesis is still recognized.
_SEARCH_TERM_TOKEN_SEPARATORS = re.compile(r'[\s()]+')
_SEARCH_TERM_MAX_LENGTH = 1000
# Words that the search service treats as operators rather than search text. Only these
# ASCII words act as operators; look-alike letters from other scripts are ordinary text.
_SEARCH_TERM_OPERATOR_WORDS = frozenset({"AND", "OR", "NOT"})


def _is_supported_search_char(ch):
  return (ch in _SEARCH_TERM_ALLOWED_PUNCTUATION
          or _SEARCH_TERM_WORD_CHAR.fullmatch(ch) is not None
          or unicodedata.category(ch) in _SEARCH_TERM_COMBINING_MARK_CATEGORIES)


# overallLimit range accepted by Salesforce parameterized search.
_SEARCH_OVERALL_LIMIT_MIN = 1
_SEARCH_OVERALL_LIMIT_MAX = 2000
_DIGITS = re.compile(r'[0-9]+')


def _search_input_error(msg, detail=None):
  logger.error(msg if detail is None else "%s [%s]" % (msg, sanitize_log(detail)))
  raise Exception(msg)


def validate_search_term(q):
  """Check that q is a supported search term and return it unchanged.

  The term must be a string of 1 to 1000 characters (after trimming surrounding whitespace)
  made only of letters, digits, underscore, combining marks, spaces, and the characters
  . @ , + - ' ( ) # / & : and must not contain the words AND, OR, or NOT (any letter case)
  as separate words (separated by whitespace or parentheses). The caller's
  original value is returned as-is so a supported term is sent exactly as provided."""
  if not isinstance(q, str):
    _search_input_error("Invalid q: the search term must be a string")
  term = q.strip()
  if not term:
    _search_input_error("Invalid q: the search term must not be empty")
  if len(term) > _SEARCH_TERM_MAX_LENGTH:
    _search_input_error("Invalid q: the search term must be at most %d characters"
                        % _SEARCH_TERM_MAX_LENGTH, "length %d" % len(term))
  if not all(_is_supported_search_char(ch) for ch in term):
    _search_input_error("Invalid q: the search term contains characters that are not "
                        "supported", term[:100])
  for token in _SEARCH_TERM_TOKEN_SEPARATORS.split(term):
    if token.upper() in _SEARCH_TERM_OPERATOR_WORDS:
      _search_input_error("Invalid q: the words AND, OR, and NOT are not supported as "
                          "search terms", token)
  return q


def validate_overall_limit(overallLimit):
  """Check that overallLimit is a whole number from 1 to 2000, given as an int or a string of
  digits, and return it unchanged so the request body keeps the caller's value and type."""
  if isinstance(overallLimit, bool):
    _search_input_error("Invalid overallLimit: must be a whole number from %d to %d"
                        % (_SEARCH_OVERALL_LIMIT_MIN, _SEARCH_OVERALL_LIMIT_MAX), repr(overallLimit))
  if isinstance(overallLimit, int):
    value = overallLimit
  elif isinstance(overallLimit, str) and _DIGITS.fullmatch(overallLimit):
    value = int(overallLimit)
  else:
    _search_input_error("Invalid overallLimit: must be a whole number from %d to %d"
                        % (_SEARCH_OVERALL_LIMIT_MIN, _SEARCH_OVERALL_LIMIT_MAX), repr(overallLimit))
  if not (_SEARCH_OVERALL_LIMIT_MIN <= value <= _SEARCH_OVERALL_LIMIT_MAX):
    _search_input_error("Invalid overallLimit: must be a whole number from %d to %d"
                        % (_SEARCH_OVERALL_LIMIT_MIN, _SEARCH_OVERALL_LIMIT_MAX), repr(overallLimit))
  return overallLimit


def _validate_search_inputs(sf, q, sf_fields, sf_object):
  """Check the search term, object, and field list shared by search and searchOne before any
  request is sent, and return the validated list of field names to send. Field functions and
  aliases are not supported in sf_fields: only plain field names and dotted relationship paths
  are accepted.

  sf_fields is split on commas, each entry is trimmed, and empty entries are dropped; the
  same list is validated and returned, so the fields sent are exactly the fields checked.
  For a list separated by ', ' (for example 'Id, Name') the result is the same as before."""
  validate_search_term(q)
  validate_object_name(sf, sf_object)
  if not isinstance(sf_fields, str):
    _search_input_error("Invalid sf_fields: must be a comma-separated string of field names")
  fields = [f.strip() for f in sf_fields.split(",") if f.strip()]
  validate_field_list(sf, sf_object, fields)
  return fields


def search(sf, q, sf_fields, sf_object, overallLimit=100, **kwargs):
  # 'where' is no longer a parameter; if passed it lands in kwargs and is checked here.
  _reject_where_param("search", kwargs)
  fields = _validate_search_inputs(sf, q, sf_fields, sf_object)
  validate_overall_limit(overallLimit)
  obj = [ { 'name': sf_object } ]
  
  data = {
    'q':q,
    'fields': fields,
    'sobjects': obj,
    'overallLimit': overallLimit
  }
  records = sf.parameterizedSearch(data=data)

  count = len(records)
  result = {}
  
  if count > 0:
    recordArray = {}
    for record in records:
      recordArray[str(records.index(record))] = flatten_json(record)

    result['sf_records'] = recordArray
  else:
    result['sf_records'] = {}

  result['sf_count'] = count
  return flatten_json(result, '_')

def searchOne(sf, q, sf_fields, sf_object, **kwargs):
  # 'where' is no longer a parameter; if passed it lands in kwargs and is checked here.
  _reject_where_param("searchOne", kwargs)
  fields = _validate_search_inputs(sf, q, sf_fields, sf_object)
  obj = [ { 'name': sf_object } ]
  
  data = {
    'q':q,
    'fields': fields,
    'sobjects': obj
  }
  records = sf.parameterizedSearch(data=data)
  count = len(records)
  result = flatten_json(records[0]) if count == 1 else {}
  result['sf_count'] = count
  return result

def flatten_json(nested_json, separator = '.'):
  out = {}
    
  def flatten(x, name=''):
    if type(x) is dict:
      for a in x:
        flatten(x[a], name + a + separator)
    elif type(x) is list:
      i = 0
      for a in x: 
        flatten(a, name)
        i += 1
    else:
      out[name[:-1]] = x

  flatten(nested_json)
  return out 