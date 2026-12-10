# pylint: disable=E1101,R0904,W0222,W0613

#!/usr/bin/env python3
import hashlib
import json
import os
import sys
import time
from datetime import datetime, timedelta, timezone
from ast import literal_eval

import backoff
import humps
import ijson
import requests
import singer
from urllib3.exceptions import ReadTimeoutError
from requests.exceptions import HTTPError
from requests.models import ProtocolError
from singer import Transformer, metadata, metrics
from singer.utils import now, strftime, strptime_to_utc
from tap_pendo import utils as tap_pendo_utils


KEY_PROPERTIES = ['id']
US_BASE_URL = "https://app.pendo.io"
EU_BASE_URL = "https://app.eu.pendo.io"
API_RECORD_LIMIT = 100_000

LOGGER = singer.get_logger()
session = requests.Session()
# timeout request after 300 seconds
REQUEST_TIMEOUT = 300
DEFAULT_INCLUDE_ANONYMOUS_VISITORS = 'false'

BACKOFF_FACTOR = 5

HOUR_MS = 60 * 60 * 1000
DAY_MS = 24 * HOUR_MS
# Pendo's cost follows the rows of a window more than its width, so the next window
# after one with fewer rows than this doubles, up to MAX_WINDOW_MS
SPARSE_WINDOW_ROWS = 1000
MAX_WINDOW_MS = 32 * DAY_MS

def to_giveup(error):
    """
        Boolean function to return if we want to give up retrying based on error response
    """
    if isinstance(error, PendoForbiddenError):
        return True
    return error.response is not None and 400 <= error.response.status_code < 500

def is_query_too_large(error):
    """Pendo fails an aggregation that exceeds its time or memory limit with a timeout, 408, 5xx
    or 400 "Query exceeded memory limit"; retrying the same body fails the same way.
    requests reports a read timeout during the body download as a ConnectionError."""
    if isinstance(error, requests.exceptions.ReadTimeout):
        return True
    if isinstance(error, requests.exceptions.ConnectionError):
        return any(isinstance(arg, ReadTimeoutError) for arg in error.args)
    response = getattr(error, 'response', None)
    if response is None:
        return False
    return (response.status_code == 408 or response.status_code >= 500
            or (response.status_code == 400 and 'exceeded memory limit' in response.text.lower()))

def ms_to_iso(epoch_ms):
    return strftime(datetime.fromtimestamp(epoch_ms / 1000, timezone.utc))

def get_abs_path(path):
    return os.path.join(os.path.dirname(os.path.realpath(__file__)), path)

# Determine absolute start and end times w/ attribution_window constraint
# abs_start/end and window_start/end must be rounded to nearest hour or day (granularity)
# Graph API enforces max history of 28 days
def get_absolute_start_end_time(last_dttm):
    now_dttm = now()
    delta_days = (now_dttm - last_dttm).days
    # 28 days NOT including current
    if delta_days > 179:
        start = now_dttm - timedelta(179)
        LOGGER.info('Start date exceeds max. Setting start date to %s', start)
    else:
        start = last_dttm

    abs_start, abs_end = round_times(start=start, end=now_dttm)
    return abs_start, abs_end


def round_times(start=None, end=None):
    # Return start and end time with rounded time(removed hours local)
    start_rounded = None
    end_rounded = None
    # Round min_start, max_end to hours or dates
    start_rounded = remove_hours_local(start)
    end_rounded = remove_hours_local(end)
    return start_rounded, end_rounded


def remove_hours_local(dttm):
    # Remove hours local from provided datetime
    new_dttm = dttm.replace(hour=0, minute=0, second=0, microsecond=0)
    return new_dttm


# Currently syncing sets the stream currently being delivered in the state.
# If the integration is interrupted, this state property is used to identify
#  the starting point to continue from.
# Reference: https://github.com/singer-io/singer-python/blob/master/singer/bookmarks.py#L41-L46
def update_currently_syncing(state, stream_name):
    if (stream_name is None) and ('currently_syncing' in state):
        del state['currently_syncing']
    else:
        singer.set_currently_syncing(state, stream_name)
    singer.write_state(state)


def retry_handler(details):
    """Sets request retry count which is used to set request timeout in subsequent request"""
    _, exception, _ = sys.exc_info()
    if isinstance(exception, (ReadTimeoutError, requests.exceptions.RequestException)):
        Stream.request_retry_count = details['tries'] + 1


def reset_request_retry_count(details):
    """Reset the Stream retry count in case we continue execution even after max. retries"""
    Stream.request_retry_count = 1


class Server42xRateLimitError(Exception):
    pass


class PendoForbiddenError(HTTPError):
    pass


class WindowTooLargeError(Exception):
    pass


class RecordLimitTooSmallError(Exception):
    pass


class ActiveDaysTooLargeError(Exception):
    pass


class Endpoints():
    endpoint = ""
    method = ""
    headers = {}
    params = {}

    def __init__(self, endpoint, method, headers=None, params=None):
        self.endpoint = endpoint
        self.method = method
        self.headers = headers
        self.params = params

    def get_url(self, integration_key, **kwargs):
        """
        Concatenate  and format the dynamic values to the BASE_URL
        """
        # Update url if integration_key ends with `.eu`.
        if integration_key[-3:] == ".eu":
            return EU_BASE_URL + self.endpoint.format(**kwargs)
        else:
            return US_BASE_URL + self.endpoint.format(**kwargs)



class Stream():
    """
    Base Stream class that works as a parent for child stream classes.
    """
    name = None
    replication_method = None
    replication_key = None
    key_properties = KEY_PROPERTIES
    record_hash_fields = ()
    stream = None
    period = None
    request_retry_count = 1
    last_processed = None
    last_synced_record = {}
    pages_follow_replication_key = True
    pending_sub_stream = None

    # initialized the endpoint attribute which can be overriden by child streams based on
    # the different parameters used by the stream.
    endpoint = Endpoints("/api/v1/aggregation", "POST")

    def __init__(self, config=None):
        self.config = config
        self.record_limit = self.get_default_record_limit()
        self.empty_replication_key_records = []
        self.fetched_missing_replication_key_records = False
        # Accumulates the child stream's max event time across every parent batch of a single
        # full parent-level scan (see sync_substream); reset to None once that scan's final
        # batch commits it, so it starts fresh on this stream instance's next sync.
        self.child_running_max_bookmark = None

        # If value is 0,"0", "" or None then it will set default to default to 300.0 seconds if not passed in config.
        config_request_timeout = self.config.get('request_timeout')
        if config_request_timeout and float(config_request_timeout) > 0:
            self.request_timeout = float(config_request_timeout)
        else:
            self.request_timeout = REQUEST_TIMEOUT

    def get_default_record_limit(self):
        # Record limit will throttle the number of records getting replicated
        # This limit will resolve request timeouts and will reduce the peak memory consumption
        record_limit = str(self.config.get('record_limit', API_RECORD_LIMIT)).strip()
        try:
            # Defualt record limit will be set for None and Whitespaces
            # Whitespaces before and after will be trimmed around valid numeric strings
            return int(literal_eval(record_limit) if record_limit.strip() else API_RECORD_LIMIT)
        except (NameError, SyntaxError, ValueError) as e:
            raise ValueError("Invalid numeric value: " + str(self.config.get('record_limit'))) from e

    def send_request_get_results(self, req, endpoint, params, count, **kwargs):
        # Increament timeout duration based on retry attempt
        resp = session.send(req, timeout=Stream.request_retry_count*self.request_timeout)

        # Sleep for provided time and retry if rate limit exceeded
        if 'Too Many Requests' in resp.reason:
            retry_after = 30
            LOGGER.info("Rate limit reached. Sleeping for %s seconds",
                        retry_after)
            time.sleep(retry_after)
            raise Server42xRateLimitError(resp.reason)

        # Check for 403 Forbidden and raise PendoForbiddenError
        if resp.status_code == 403:
            reason = resp.reason or resp.text or "Forbidden"
            raise PendoForbiddenError(
                f"HTTP-error-code: 403, Error: {reason}",
                response=resp,
            )

        if resp.status_code >= 400:
            # Pendo states why an aggregation failed only in the response body
            LOGGER.warning("%s %s failed with %s: %s", req.method, req.url, resp.status_code,
                           " ".join(resp.text[:500].split()))
        resp.raise_for_status() # Check for requests status and raise exception in failure
        Stream.request_retry_count = 1    # Reset retry count after success

        dec = humps.decamelize(resp.json())
        return dec

    # backoff for Timeout error is already included in "requests.exceptions.RequestException"
    # as it is the parent class of "Timeout" error
    @backoff.on_exception(backoff.expo, (requests.exceptions.RequestException, Server42xRateLimitError),
                          max_tries=7,
                          giveup=to_giveup,
                          factor=BACKOFF_FACTOR,
                          jitter=None,
                          on_backoff=retry_handler,
                          on_giveup=reset_request_retry_count)
    @backoff.on_exception(backoff.expo, (ConnectionError, ProtocolError, ReadTimeoutError), # backoff error
                          max_tries=7,
                          factor=2,
                          jitter=None)
    @tap_pendo_utils.ratelimit(1, 2)
    def request(self, endpoint, params=None, count=1, **kwargs):
        # Set requests headers, url, methods, params and extra provided arguments
        # params = params or {}
        headers = {
            'x-pendo-integration-key': self.config['x_pendo_integration_key'],
            'content-type': 'application/json'
        }

        request_kwargs = {
            'url': self.endpoint.get_url(self.config['x_pendo_integration_key'], **kwargs),
            'method': self.endpoint.method,
            'headers': headers,
            'params': params
        }

        headers = self.endpoint.headers
        if headers:
            request_kwargs['headers'].update(headers)

        if kwargs.get('data'):
            request_kwargs['data'] = json.dumps(kwargs.get('data'))

        if kwargs.get('json'):
            request_kwargs['json'] = kwargs.get('json')

        req = requests.Request(**request_kwargs).prepare() # Prepare request

        LOGGER.info("%s %s %s", request_kwargs['method'],
                    request_kwargs['url'], request_kwargs['params'])

        return self.send_request_get_results(req, endpoint, params, count, **kwargs)

    def get_bookmark(self, state, stream, default, key=None):
        # Return default value if no bookmark present in state for provided stream
        if (state is None) or ('bookmarks' not in state):
            return default
        # Initialize bookmark if not present
        if not state.get('bookmarks').get(stream):
            state['bookmarks'][stream] = {}
        # Look for bookmark with key for stream
        if key:
            return (state.get('bookmarks', {}).get(stream,
                                                   {}).get(key, default))
        return state.get('bookmarks', {}).get(stream, default)

    def update_bookmark(self,
                        state,
                        stream,
                        bookmark_value,
                        bookmark_key=None):
        # NOTE: Bookmarking can never be updated to not get the most
        # recent thing it saw the next time you run, because the querying
        # only allows greater than or equal semantics.
        singer.write_bookmark(
            state,
            # name is overridden by some substreams
            stream,
            bookmark_key or self.replication_key,
            bookmark_value)
        singer.write_state(state)

    def check_access(self) -> bool:
        """
        Verify that the API credentials have read access to this stream.
        Makes a real, valid request using this stream's own get_body() so that
        the API evaluates actual permissions.
        Child streams (SUB_STREAMS.values()) always return True; access is
        governed by the parent stream's check.
        """
        # Child streams always return True - access is governed by parent
        if self.name in SUB_STREAMS.values():
            return True

        try:
            # self.get_body() produces a fully valid request body for all
            # non-EventsBase parent streams (all args have defaults).
            # EventsBase overrides this method with proper minimal args.
            body = self.get_body()
            # Limit to 1 record — we only need a response code, not actual data.
            if body is not None:
                for stage in body.get('request', {}).get('pipeline', []):
                    if 'limit' in stage:
                        stage['limit'] = 1
                        break
            self.request(self.name, json=body)
            return True
        except PendoForbiddenError as exc:
            LOGGER.warning(
                "Unauthorized Stream: %s, excluding from catalog. HTTP-Error-Message:'%s'",
                self.name,
                str(exc),
            )
            return False


    def load_shared_schema_refs(self):
        # Load and return dictionary of referenced schemas from 'schemas/shared'
        shared_schemas_path = get_abs_path('schemas/shared')

        shared_file_names = [
            f for f in os.listdir(shared_schemas_path)
            if os.path.isfile(os.path.join(shared_schemas_path, f))
        ]

        shared_schema_refs = {}
        for shared_file in shared_file_names:
            with open(os.path.join(shared_schemas_path, shared_file), 'r', encoding='utf-8') as data_file:
                shared_schema_refs[shared_file] = json.load(data_file)

        return shared_schema_refs

    def resolve_schema_references(self, schema, key, refs):
        # Resolve $ref of schemas with provided referenced schema
        if isinstance(schema, dict):
            for k, v in schema.items():
                if isinstance(v, (dict, list)):
                    if "$ref" in v:
                        schema[k] = refs.get(v.get('$ref'))
                    else:
                        self.resolve_schema_references(v, key, refs)


    def load_schema(self):
        refs = self.load_shared_schema_refs() # Load references scheamas

        schema_file = f"schemas/{self.name}.json"
        with open(get_abs_path(schema_file), 'r', encoding='utf-8') as f:
            schema = json.load(f)
        self.resolve_schema_references(schema, "$ref", refs)
        return schema

    def _add_custom_fields(self, schema):
        return schema

    def load_metadata(self):
        schema = self.load_schema()
        mdata = metadata.new()

        # Write key properties and replication method to metadata
        mdata = metadata.write(mdata, (), 'table-key-properties',
                               self.key_properties)
        mdata = metadata.write(mdata, (), 'forced-replication-method',
                               self.replication_method)

        # Write replication key to metadata
        if self.replication_key:
            # for a certain stream like "features, track_types, pages, guides"
            # the replication key in schema is "last_updated_at" and in class variable
            # of stream it is "lastUpdatedAt" so rather than updating the replication key
            # value in the class variable used "humps.decamelize" for backward compatibility
            # as for previous syncs the value in the bookmark will contain "lastUpdatedAt"
            mdata = metadata.write(mdata, (), 'valid-replication-keys',
                                   [humps.decamelize(self.replication_key)])

        # Make inclusion automatic for the key properties and replication keys
        for field_name in schema['properties'].keys():
            # for a certain stream like "features, track_types, pages, guides"
            # the replication key in schema is "last_updated_at" and in class variable
            # of stream it is "lastUpdatedAt" so rather than updating the replication key
            # value in the class variable used "humps.decamelize" for backward compatibility
            # as for previous syncs the value in the bookmark will contain "lastUpdatedAt"
            if field_name in self.key_properties or field_name == humps.decamelize(self.replication_key):
                mdata = metadata.write(mdata, ('properties', field_name),
                                       'inclusion', 'automatic')
            else:
                mdata = metadata.write(mdata, ('properties', field_name),
                                       'inclusion', 'available')

        # For period stream adjust schema for time period
        if self.replication_key in ('day', 'hour'):
            if hasattr(self, 'period') and self.period == 'hourRange':
                mdata.pop(('properties', 'day'))
            elif hasattr(self, 'period') and self.period == 'dayRange':
                mdata.pop(('properties', 'hour'))

        return metadata.to_list(mdata)

    def is_selected(self):
        return self.stream is not None

    def transform(self, record):
        record = humps.decamelize(record)
        if self.record_hash_fields:
            record = self.generate_record_hash(record)
        return record

    def generate_record_hash(self, record):
        """Adds '_sdc_record_hash', a hash of record_hash_fields, to use as the primary key.
        The values are serialized as JSON rather than joined, so ('ab', 'c') and ('a', 'bc')
        hash differently, and a missing field hashes the same as a null one."""
        values = [(key, record.get(key)) for key in sorted(self.record_hash_fields)]
        hash_string = json.dumps(values, sort_keys=True, separators=(',', ':'))
        record['_sdc_record_hash'] = hashlib.sha256(hash_string.encode('utf-8')).hexdigest()
        return record

    def get_last_processed(self, state, sub_stream):
        return self.get_bookmark(state,
                                 sub_stream.name,
                                 None,
                                 key="last_processed")

    def update_child_stream_bookmarks(self, state, sub_stream, last_processed_value, new_bookmark, previous_sync_completed_ts):
        """Updates the bookmark keys for the child streams"""

        # Last processed is none when all events/history of all parents is processed
        if last_processed_value:
            self.update_bookmark(state=state, stream=sub_stream.name, bookmark_value=last_processed_value, bookmark_key="last_processed")

        # This bookmark handles the intermmediate bookmarking of child streams
        self.update_bookmark(state=state, stream=sub_stream.name, bookmark_value=new_bookmark, bookmark_key=sub_stream.replication_key)

        # On ressuming, once replication of bookmarked parent_id is done, for next parent_id replication should start from original bookmark
        self.update_bookmark(state=state, stream=sub_stream.name, bookmark_value=previous_sync_completed_ts, bookmark_key="previous_sync_completed_ts")

    def sync_pending_sub_stream(self, state):
        """Syncs the sub-stream of the page just written, for streams that defer it until then"""

    def sync_substream(self, state, parent, sub_stream, parent_response, is_last_batch=True):
        # If last sync was interrupted, get last processed parent record
        last_processed = self.get_last_processed(state, sub_stream)

        # If last replication was interrupted, interrupted parent_id replication resumes from this bookmark
        last_replication_date = self.get_bookmark(state,
                                                  sub_stream.name,
                                                  self.config.get('start_date'),
                                                  key=sub_stream.replication_key)

        # If last replication was interrupted, next parent_id replication resumes from this bookmark
        previous_sync_completed_ts = self.get_bookmark(state,
                                                       sub_stream.name,
                                                       None,
                                                       key="previous_sync_completed_ts")
        previous_sync_completed_ts = previous_sync_completed_ts if previous_sync_completed_ts else last_replication_date

        # Set latest value of this bookmark on successful replication of stream.
        # sync_substream is invoked once per parent batch (page) of a single full parent-level
        # scan, each time re-reading previous_sync_completed_ts fresh from state. Carry forward
        # the max child event time accumulated across earlier batches of this same scan (tracked
        # on the parent stream instance, which persists across those calls) instead of
        # recomputing it from the fixed lower bound every time, or progress already made this
        # scan would be lost.
        final_bookmark = self.child_running_max_bookmark or strptime_to_utc(previous_sync_completed_ts)

        singer.write_schema(sub_stream.name,
                            sub_stream.stream.schema.to_dict(),
                            sub_stream.key_properties)

        last_processed_key = parent.key_properties[0] if isinstance(parent, Visitors) else humps.decamelize(self.replication_key)
        if isinstance(parent, Visitors):
            # Each history call returns one day, so learn which days each visitor was active
            earliest = min(strptime_to_utc(last_replication_date), strptime_to_utc(previous_sync_completed_ts))
            parent_response = sub_stream.with_active_days(parent_response, earliest, last_processed)
        # Loop over records of parent stream
        for record in parent_response:
            try:
                try:
                    if last_processed and record.get(last_processed_key) < last_processed:
                        # Skipping last synced parent ids
                        continue
                except TypeError:
                    # If last_processed_key(str primary key previously, int replication_key now) is not comparable,
                    # set last_processed to current record's replication key value
                    LOGGER.warning("Found non-comparable value for last_processed_key: %s", last_processed_key)
                    last_processed = record.get(last_processed_key)

                if record.get(last_processed_key) == last_processed:
                    # Set bookmark to ressume last processed parent id replication
                    bookmark_dttm = strptime_to_utc(last_replication_date)
                else:
                    # Reset bookmark of next parent id to original bookmark
                    bookmark_dttm = strptime_to_utc(previous_sync_completed_ts)

                # It will be used while setting up
                new_bookmark = bookmark_dttm

                # Filtering the visitors based on last updated to improve performance of visitor_history replication
                if isinstance(parent, Visitors):
                    if record['metadata'].get('pendo', {'donotprocess': False}).get('donotprocess'):
                        # If any visitor is set the Do Not Process flag then Pendo will stop collecting events
                        # from that visitor and its records will be missing required keys, so we must skip it.
                        LOGGER.info("Record marked as 'Do Not Process': %s", record[parent.key_properties[0]])
                        continue

                    last_processed = self.get_last_processed(state, sub_stream)
                    # If there is no last_update key then set 'last_updated=now()' and fetch the records from recent bookmark
                    parent_last_updated = datetime.fromtimestamp(float(record['metadata']['auto'].get(
                        self.replication_key, now().timestamp() * 1000)) / 1000.0, timezone.utc)

                if isinstance(parent, Visitors) and bookmark_dttm > parent_last_updated + timedelta(days=1):
                    LOGGER.info("No new updated records for visitor id: %s", record[parent.key_properties[0]])
                else:
                    # Initialize counter and transformer with specific datetime format
                    with metrics.record_counter(
                            sub_stream.name) as counter, Transformer(
                                integer_datetime_fmt=
                                "unix-milliseconds-integer-datetime-parsing"
                            ) as transformer:

                        # During historical syncs, child streams may have large amount of records which may lead to OOM issues
                        # To avoid that we will spit-out records in batches into the target
                        loop_for_records = True
                        while loop_for_records:
                            # syncing child streams from start date or state file date
                            if isinstance(parent, Visitors):
                                stream_events = sub_stream.sync(state, bookmark_dttm,
                                                                record.get(parent.key_properties[0]),
                                                                parent_last_updated)
                                # Visitor_history API extracts records per day so we will extract all the records at once
                                loop_for_records = False
                            else:
                                (_, stream_events), loop_for_records = sub_stream.sync(state, bookmark_dttm,
                                                                                       record.get(parent.key_properties[0]))

                            # Loop over data of sub-stream
                            for event in stream_events:

                                # Get metadata for the stream to use in transform
                                schema_dict = sub_stream.stream.schema.to_dict()
                                stream_metadata = metadata.to_map(sub_stream.stream.metadata)

                                transformed_event = sub_stream.transform(event)

                                # Transform record as per field selection in metadata
                                try:
                                    transformed_record = transformer.transform(
                                        transformed_event, schema_dict,
                                        stream_metadata)
                                except Exception as err:
                                    LOGGER.error('Error: %s', err)
                                    LOGGER.error(
                                        ' for schema: %s',
                                        json.dumps( schema_dict,
                                                    sort_keys=True,
                                                    indent=2))
                                    raise err

                                # Check for replication_value from record and if value found then use it for updating bookmark
                                replication_value = transformed_record.get(sub_stream.replication_key)
                                if replication_value:
                                    event_time = strptime_to_utc(replication_value)

                                    # visitor_history stream replicates duplicate records older than bookmark value
                                    # Skip older events than the previous sync
                                    if isinstance(parent, Visitors):
                                        previous_sync_completed_time = strptime_to_utc(
                                            previous_sync_completed_ts) - timedelta(days=self.lookback_window())
                                        if event_time < previous_sync_completed_time:
                                            continue

                                    new_bookmark = max(new_bookmark, event_time)

                                counter.increment()
                                singer.write_record(sub_stream.stream.tap_stream_id,
                                                    transformed_record)

                            self.update_child_stream_bookmarks(state=state,
                                                               sub_stream=sub_stream,
                                                               last_processed_value=record.get(last_processed_key),
                                                               new_bookmark=strftime(new_bookmark),
                                                               previous_sync_completed_ts=previous_sync_completed_ts)

                            # When all sync completes, set this as new bookmark
                            final_bookmark = max(final_bookmark, new_bookmark)
                            # Free this batch before the next sub_stream.sync call loads another page
                            del stream_events

            except HTTPError:
                LOGGER.warning(
                    "Unable to retrieve %s Event for Stream (ID: %s)",
                    sub_stream.name, record[last_processed_key])
                # Rows held back for the failed parent would otherwise filter the next parent's first request
                sub_stream.last_processed = None

        # After processing for all parent ids we can remove our resumption state
        if 'last_processed' in state.get('bookmarks').get(sub_stream.name):
            state.get('bookmarks').get(sub_stream.name).pop('last_processed')

        # Remember the max child event time seen across this batch (and any earlier batches of
        # this scan) so the next batch's call can keep accumulating from it.
        self.child_running_max_bookmark = final_bookmark

        if is_last_batch:
            # Only now, with every parent batch of the full scan processed, is it safe to commit
            # the accumulated maximum as the new lower bound for the *next* sync. Committing it
            # after every batch (the bug this guards against) would advance the lower bound past
            # older child events belonging to parents not yet visited in a later batch, silently
            # excluding them.
            self.update_child_stream_bookmarks(state=state,
                                               sub_stream=sub_stream,
                                               last_processed_value=None,
                                               new_bookmark=strftime(final_bookmark),
                                               previous_sync_completed_ts=strftime(final_bookmark))
            self.child_running_max_bookmark = None
        else:
            # Keep the child's original lower bound fixed in state for the remaining batches of
            # this scan; only the forward-progress bookmark (used solely to resume a specific
            # interrupted parent) advances per batch.
            self.update_child_stream_bookmarks(state=state,
                                               sub_stream=sub_stream,
                                               last_processed_value=None,
                                               new_bookmark=strftime(final_bookmark),
                                               previous_sync_completed_ts=previous_sync_completed_ts)
        update_currently_syncing(state, None)

    def get_pipeline_key_index(self, body, search_key):
        for index, param in enumerate(body['request']['pipeline']):
            if list(param.keys())[0] == search_key:
                return index
        return None

    def get_body(self, key_id=None, period=None, first=None):
        """This method will be overriden in the child class"""
        return {}

    def set_request_body_filters(self, body, start_time, records=None):
        """Sets the filter parameter in the request body"""
        # Note: even after we set filter value as first, while processing it will be set to the nearest day/hour range slot
        # so we need to provide record filter to avoid any duplicate record
        # Also we are using limit parameter as well which takes first N records for processing, rest records get discarded
        # Considering this we may need to increase record limit in case record limit has reached in last response

        limit_index = self.get_pipeline_key_index(body, 'limit')
        filter_index = self.get_pipeline_key_index(body, 'filter')

        body['request']['pipeline'][limit_index]['limit'] = self.record_limit
        if isinstance(self, Accounts):
            replication_key = 'metadata.auto.lastupdated'
            replication_key_value = records[-1]['metadata']['auto']['lastupdated'] if records and len(records) > 0 else None
        else:
            replication_key = humps.camelize(self.replication_key)
            replication_key_value = records[-1].get(humps.decamelize(self.replication_key)) if records and len(records) > 0 else None

        # non-event based streams don't have filter parameter applied
        if filter_index:
            body['request']['pipeline'][filter_index]['filter'] = f'{replication_key}>={replication_key_value or start_time}'

        return body

    def get_replication_key_value(self, record):
        """Returns the replication key value stored in the record"""
        if isinstance(self, Accounts):
            return record['metadata']['auto']['lastupdated']

        decamelized_replication_key = humps.decamelize(self.replication_key)
        return record.get(decamelized_replication_key)

    def fetch_missing_replication_key_records(self):
        """A record whose replication key is null or missing can never satisfy the advancing
        numeric filter (`{replication_key}>={value}`) used by the pagination loop below, so the
        API excludes it from every page it answers - including the very first page of an initial
        sync - before remove_empty_replication_key_records ever gets a chance to retain it, and it
        would otherwise be silently dropped forever.

        Retrieve such records once per stream sync, independent of (and before) the advancing
        timestamped pages below, so they neither disappear nor block that pagination. The group
        of null/missing-key records can itself be larger than one page (record_limit), so this
        exhausts that whole group using an API-supported pagination strategy: sort secondarily by
        'id' (always present; KEY_PROPERTIES) so the null/missing group - which the ascending,
        MongoDB-like primary sort puts first - can be paged through via an `id>{last_id}` cursor,
        the same string/numeric cursor pattern already used for visitorId pagination within one
        replication-key value (see EventsBase.set_request_body_filters). Pagination stops as soon
        as a page is short (no more data at all) or contains a record with a truthy replication
        key (the null/missing group is exhausted; everything from here on is retrieved normally by
        the advancing filtered pages below). Collected records are fed into the existing
        empty_replication_key_records collection so the current unconditional-emission logic (see
        sync()) picks them up exactly as it already does for any empty-key record found on a
        normal page.
        """
        if isinstance(self, Accounts):
            # Accounts filters on a differently-shaped compound key (metadata.auto.lastupdated)
            # and wasn't part of this regression; left unchanged.
            return

        if self.get_pipeline_key_index(self.get_body(), 'filter') is None:
            # No filter stage to bypass; every page already includes these records
            return

        sort_key = humps.camelize(self.replication_key)

        def probe_body(last_id):
            body = self.get_body()
            pipeline = body['request']['pipeline']
            sort_index = self.get_pipeline_key_index(body, 'sort')
            filter_index = self.get_pipeline_key_index(body, 'filter')
            limit_index = self.get_pipeline_key_index(body, 'limit')

            pipeline[sort_index]['sort'] = [sort_key, 'id']
            pipeline[limit_index]['limit'] = self.record_limit

            if last_id is None:
                # First page: drop the filter entirely so null/missing-key records aren't
                # excluded from the very first request
                del pipeline[filter_index]
            else:
                # Pendo answers 400 to the escaped surrogate pairs that ensure_ascii writes for
                # characters above U+FFFF (same precaution as the visitorId cursor)
                pipeline[filter_index]['filter'] = f'id>{json.dumps(last_id, ensure_ascii=False)}'

            return body

        last_id = None
        fetched = 0
        # Bounded by the API's own max page size so a misbehaving backend can't loop forever
        # (loop-safety: explicit upper bound instead of an unconditional while True)
        while fetched < API_RECORD_LIMIT:
            records = self.request(self.name, json=probe_body(last_id)).get('results') or []
            if not records:
                break

            missing = []
            exhausted = False
            for record in records:
                if self.get_replication_key_value(record):
                    # Ascending sort puts the null/missing group first; a truthy value here
                    # means the group is fully exhausted mid-page
                    exhausted = True
                    break
                missing.append(record)

            if missing:
                # Capture the cursor before remove_empty_replication_key_records, which pops
                # every entry out of `missing` (all of them, since each has a falsy
                # replication key) as it transfers them into empty_replication_key_records
                last_id = missing[-1].get('id')
                fetched += len(missing)
                self.remove_empty_replication_key_records(missing)

            if exhausted or len(records) < self.record_limit:
                break

    def remove_empty_replication_key_records(self, records):
        """Removes the none replication_value records to avoid duplicates records"""
        if len(records) > 0:
            for index in range(len(records)-1, -1, -1):
                if self.get_replication_key_value(records[index]):
                    continue

                last_record = records.pop(index)
                if last_record not in self.empty_replication_key_records:
                    # add removed records to be synced at the end
                    self.empty_replication_key_records.append(last_record)

    def same_group(self, record, last):
        """True when a full page holds back record together with its last row `last`"""
        return self.get_replication_key_value(record) == self.get_replication_key_value(last)

    def remove_last_timestamp_records(self, records):
        """Removes the records of the last group (see same_group), which the next request starts with.
        This avoids duplicates"""
        last_processed = []

        if len(records) > 0:
            if records and self.last_processed:
                # Previously removed records get duplicated in subsequent api response which needs to be removed
                records = [record for record in records if self.get_replication_key_value(
                    record) >= self.get_replication_key_value(self.last_processed[0])]

            if records:
                last = records[-1]
                while records and self.same_group(records[-1], last):
                    last_processed.append(records.pop())

        # This is a corner cases where all records in the set belong to one group
        # This can occur if record limit is set very smaller compared to the max record limit
        # In this case we will try to set record limit to max limit to make it harder to run into this issue
        # But still can't completely dismiss the minor possibility of this issue occurring
        if len(records) == 0 or not last_processed:
            self.record_limit = max(self.record_limit, API_RECORD_LIMIT)

        return records, last_processed

    def get_first_parameter_value(self, body):
        return body['request']['pipeline'][0]['source']['timeSeries'].get('first', 0)

    def set_time_series_first(self, body, records, first=None):
        """Sets the timeSeries 'first' parameter in request body"""
        if len(records) > 1:
            # This condition considers that within current time window there could be some more records
            # So we will set last record timestamp as first of time series
            # Note: even if we set browser time as first but while processing it will set to nearest day/hour range slot
            body['request']['pipeline'][0]['source']['timeSeries']['first'] = records[-1].get(self.replication_key)
        elif first:
            body['request']['pipeline'][0]['source']['timeSeries']['first'] = self.get_first_parameter_value(body)
        else:
            body['request']['pipeline'][0]['source']['timeSeries']['first'] = int(datetime.now().timestamp() * 1000)

        return body

    def sync(self, state, start_date=None, key_id=None, parent_last_updated=None):
        update_currently_syncing(state, self.name)

        if not self.fetched_missing_replication_key_records:
            # Run once per stream sync, before the advancing filter below is computed - that
            # filter would otherwise exclude null/missing replication-key records from every
            # page it answers
            self.fetch_missing_replication_key_records()
            self.fetched_missing_replication_key_records = True

        if STREAMS.get(SUB_STREAMS.get(self.name)):
            sub_stream = STREAMS.get(SUB_STREAMS.get(self.name))(self.config)
        else:
            sub_stream = None

        # If last processed records exists, then set first to timestamp of first record
        if self.last_processed:
            first = self.get_replication_key_value(self.last_processed[0])
        elif sub_stream and sub_stream.is_selected():
            # The parent's own bookmark/start_date only bounds which of its own records are
            # new; it excludes older, unchanged parent definitions (e.g. a feature that hasn't
            # been updated) from this fetch entirely. Since sync_substream only visits the
            # parent ids present in this fetch, those unchanged parents would never be visited
            # and new child events (e.g. feature_events) for them would be silently skipped.
            # So when the child stream is selected, enumerate every parent id via pagination
            # independent of the parent bookmark; the child stream still applies its own
            # event-time filtering (via its own bookmark) inside sync_substream.
            first = 1
        else:
            first = int(start_date.timestamp()) * 1000

        # Setup body for first request
        body = self.get_body()
        self.set_request_body_filters(body, first, [])

        stream_records = []
        loop_for_records = False
        while True:
            # Loop breaks when paged response returns lesser records than set record limit
            records = self.request(self.name, json=body).get('results') or []

            if len(records) > 1:
                self.remove_empty_replication_key_records(records)
                previous_record_limit = self.record_limit
                records, removed_records = self.remove_last_timestamp_records(records)
                # remove_last_timestamp_records bumps record_limit when the whole page got
                # consumed re-confirming the held-back boundary group (record_limit set too
                # small relative to the number of distinct replication-key groups per page).
                # In that case the held-back group reappearing unchanged does NOT mean sync
                # is complete, it means the page was too small to see past it - so skip the
                # duplicate-group completion check this round and retry with the bumped limit.
                limit_was_bumped = self.record_limit != previous_record_limit
                stream_records += records

                # Set first and filters for next request
                self.set_request_body_filters(body, first, records)

                if self.last_processed == removed_records and not limit_was_bumped:
                    stream_records += removed_records
                    self.last_processed = None
                    break

                self.last_processed = removed_records

            elif len(records) <= 1:
                stream_records += records
                self.last_processed = None
                break

            # sync_substream moves the child bookmark once per call, so a parent with a child stream returns
            # whole batches; other streams hand each page back, so memory holds one page
            if stream_records and (sub_stream is None or len(stream_records) >= self.record_limit):
                loop_for_records = True
                break

        # These is a corner cases where this limit may get changed so reseeting it before next iteration
        self.record_limit = self.get_default_record_limit()

        if not loop_for_records:
            # Add none replication_value records into records with valid replication_value
            # before syncing the sud-stream records
            stream_records.extend(self.empty_replication_key_records)
            self.empty_replication_key_records = []

        # Sync substream if the current stream has sub-stream and selected in the catalog
        if stream_records and sub_stream and sub_stream.is_selected():
            self.sync_substream(state, self, sub_stream, stream_records, is_last_batch=not loop_for_records)

        update_currently_syncing(state, None)
        return (self.stream, stream_records), loop_for_records

    def lookback_window(self):
        # Get lookback window from config and verify value
        lookback_window = self.config.get('lookback_window') or '0'
        try:
            return int(lookback_window)
        except:
            raise TypeError(f"lookback_window '{lookback_window}' is not numeric. Check your configuration")


class LazyAggregationStream(Stream):
    def send_request_get_results(self, req, endpoint, params, count, **kwargs):
        # Set request timeout to config param `request_timeout` value.
        # If value is 0,"0", "" or None then it will set default to default to 300.0 seconds if not passed in config.
        try:
            # Send request for stream data directly(without 'with' statement) so that
            # exception handling and yielding can be utilized properly below
            # Increament timeout duration based on retry attempt
            resp = session.send(req, stream=True, timeout=count*self.request_timeout)

            if 'Too Many Requests' in resp.reason:
                retry_after = 30
                LOGGER.info("Rate limit reached. Sleeping for %s seconds",
                            retry_after)
                time.sleep(retry_after)
                raise Server42xRateLimitError(resp.reason)

            # Check for 403 Forbidden and raise PendoForbiddenError
            if resp.status_code == 403:
                reason = resp.reason or resp.text or "Forbidden"
                raise PendoForbiddenError(
                    f"HTTP-error-code: 403, Error: {reason}",
                    response=resp,
                )

            resp.raise_for_status() # Check for requests status and raise exception in failure]

            # Get records from the raw response
            for item in ijson.items(resp.raw, 'results.item'):
                count = 1   # request succeeded resetting the retry count to 0
                yield humps.decamelize(item)
            resp.close()
        except (ConnectionError, ProtocolError, ReadTimeoutError, requests.exceptions.RequestException, Server42xRateLimitError) as e:
            # Catch requestException and raise errors if we have to give up for certain conditions
            if isinstance(e, requests.exceptions.RequestException) and to_giveup(e):
                raise e from None
            # Raise error if we have retried for 7 times
            if count == 7:
                LOGGER.error("Giving up request(...) after 7 tries (%s: %s)", e.__class__.__name__, str(e))
                raise e from None

            # Sleep for [0.5, 1, 2, 4, 10, 10, ... ] minutes
            backoff_time = min(2 ** (count - 1) * BACKOFF_FACTOR, 600)
            LOGGER.info("Backing off request(...) for %ss (%s: %s)", backoff_time, e.__class__.__name__, str(e))

            time.sleep(backoff_time)
            count += 1
            # Request retry
            yield from self.request(endpoint, params, count, **kwargs)

    def check_access(self) -> bool:
        """
        Override for LazyAggregationStream (e.g. Visitors).
        The base send_request_get_results is a generator, so calling
        self.request() returns a lazy generator without executing any code.
        We must consume one item to trigger the actual HTTP request and
        allow PendoForbiddenError to surface if the stream is forbidden.
        """
        if self.name in SUB_STREAMS.values():
            return True

        try:
            body = self.get_body()
            if body is not None:
                for stage in body.get('request', {}).get('pipeline', []):
                    if 'limit' in stage:
                        stage['limit'] = 1
                        break
            # Consume one item to force the generator to execute the HTTP request
            next(iter(self.request(self.name, json=body)), None)
            return True
        except PendoForbiddenError as exc:
            LOGGER.warning(
                "Unauthorized Stream: %s, excluding from catalog. HTTP-Error-Message:'%s'",
                self.name,
                str(exc),
            )
            return False

    def get_record_count(self):
        return 0

    def is_loop_required(self):
        return False

    def sync(self, state, start_date=None, key_id=None, parent_last_updated=None):
        loop_for_records = self.is_loop_required()
        # The page's filter follows the last record written, so keep this page's body to fetch it again
        body = self.get_body()
        stream_response = self.request(self.name, json=body) or []

        # Get and intialize sub-stream for the current stream
        if STREAMS.get(SUB_STREAMS.get(self.name)):
            sub_stream = STREAMS.get(SUB_STREAMS.get(self.name))(self.config)
        else:
            sub_stream = None

        # The sub-stream of this page syncs in sync_pending_sub_stream, after the page and its bookmark are written,
        # so the parent keeps its records when the sub-stream runs out of time
        if sub_stream and sub_stream.is_selected():
            self.pending_sub_stream = (sub_stream, body, not loop_for_records)

        return (self.stream, stream_response), loop_for_records

    def sync_pending_sub_stream(self, state):
        if not self.pending_sub_stream:
            return
        sub_stream, body, is_last_batch = self.pending_sub_stream
        self.pending_sub_stream = None
        # Get parent data again as the response returned from request() is a generator,
        # which writing the parent's records used up
        parent_response = self.request(self.name, json=body) or []
        self.sync_substream(state, self, sub_stream, parent_response, is_last_batch=is_last_batch)

class EventsBase(Stream):
    DATE_WINDOW_SIZE = 1
    key_properties = ['visitor_id', 'account_id', 'remote_ip']
    replication_method = "INCREMENTAL"
    SUMMARY_ROW_FIELDS = ('visitor_id', 'account_id', 'app_id', 'server', 'remote_ip',
                          'user_agent', 'analytics_session_id', 'tab_id', 'day', 'hour')
    SINGLE_EVENT_FIELDS = ('visitor_id', 'account_id', 'app_id', 'server_name', 'remote_ip',
                           'user_agent', 'analytics_session_id', 'tab_id', 'event_id', 'type',
                           'browser_time', 'url', 'guide_id', 'guide_step_id', 'poll_id')

    def __init__(self, config):
        super().__init__(config=config)
        self.config = config
        self.period = config.get('period')
        self.replication_key = "day" if self.period == 'dayRange' else "hour"
        self.last_processed = None


    def get_body(self, key_id, period, first):
        """This method returns generic request body of events steams"""

        sort_key = humps.camelize(self.replication_key)
        return {
            "response": {
                "mimeType": "application/json"
            },
            "request": {
                "pipeline": [
                    {
                        "source": {
                            "timeSeries": {
                                "period": period,
                                "first": first,
                                "last": "now()"
                            }
                        }
                    }, {
                        # visitorId orders the rows of one value, so a full page can end inside it
                        "sort": [sort_key, "visitorId"]
                    }, {
                        "filter": f"{sort_key}>=1"
                    }, {
                        "limit": self.record_limit
                    }
                ]
            }
        }

    def check_access(self) -> bool:
        """
        Override for EventsBase streams (Events, PollEvents).
        These streams' get_body() requires positional args (key_id, period, first),
        so the base class method cannot call it directly.  We build a valid minimal
        request here — a 24-hour window ending now — so the API evaluates real
        permissions and only a genuine 403 is treated as "no access".
        """
        # Child streams always return True - access is governed by parent
        if self.name in SUB_STREAMS.values():
            return True

        try:
            # A 24-hour window ending now is minimal but fully valid.
            first = int(now().timestamp() * 1000) - (24 * 60 * 60 * 1000)
            body = self.get_body(key_id=None, period=self.period, first=first)
            # Limit to 1 record — we only need a response code, not actual data.
            for stage in body.get('request', {}).get('pipeline', []):
                if 'limit' in stage:
                    stage['limit'] = 1
                    break
            self.request(self.name, json=body)
            return True
        except PendoForbiddenError as exc:
            LOGGER.warning(
                "Unauthorized Stream: %s, excluding from catalog. HTTP-Error-Message:'%s'",
                self.name,
                str(exc),
            )
            return False

    def get_first_parameter_value(self, body):
        return body['request']['pipeline'][0]['source']['timeSeries'].get('first', 0)

    def get_start_time(self, start_date):
        """Epoch ms where the sync starts when no page is pending"""
        lookback = start_date - timedelta(days=self.lookback_window())
        return int(lookback.timestamp()) * 1000

    def same_group(self, record, last):
        """A full page holds back the rows of its last visitor in its last replication key value,
        or the whole value when the last row has no visitor ID to resume from"""
        visitor_id = last.get('visitor_id')
        return super().same_group(record, last) and (
            not isinstance(visitor_id, str) or record.get('visitor_id') == visitor_id)

    def set_request_body_filters(self, body, start_time, records=None):
        """Starts at the held-back visitor when the previous page ended inside a replication key value"""
        body = super().set_request_body_filters(body, start_time, records)
        visitor_id = self.last_processed[0].get('visitor_id') if self.last_processed else None
        if isinstance(visitor_id, str):
            key = humps.camelize(self.replication_key)
            value = self.get_replication_key_value(self.last_processed[0])
            # Pendo answers 400 to the escaped surrogate pairs that ensure_ascii writes for characters above U+FFFF
            literal = json.dumps(visitor_id, ensure_ascii=False)
            body['request']['pipeline'][self.get_pipeline_key_index(body, 'filter')]['filter'] = \
                f"({key}>{value}||({key}=={value}&&visitorId>={literal}))"
        return body

    def sync(self, state, start_date=None, key_id=None, parent_last_updated=None):
        update_currently_syncing(state, self.name)

        start_time = self.get_start_time(start_date)

        # Period always amounts to a day either aggegated by day or hours in a day
        period = self.config.get('period')

        # If last processed records exists, then set first to timestamp of first record
        try:
            first = self.last_processed[0][humps.decamelize(
                self.replication_key)] if self.last_processed else start_time
        except Exception as e:
            LOGGER.info(str(e))

        # Setup body for first request
        body = self.get_body(key_id, period, first)
        self.set_time_series_first(body, [], first)
        self.set_request_body_filters(body, first, [])

        ts_now = int(datetime.now().timestamp() * 1000)
        events = []
        while self.get_first_parameter_value(body) <= ts_now:
            records = self.request(self.name, json=body).get('results') or []
            self.set_time_series_first(body, records)

            if len(records) > 1:
                if len(records) < self.record_limit:
                    # If response returns less records than record limit means there are no more records to sync
                    events += records
                    self.last_processed = None
                    break

                page_size = len(records)
                # Remove last processed and none replication_value records
                self.remove_empty_replication_key_records(records)
                records, removed_records = self.remove_last_timestamp_records(records)
                if len(records) > 0:
                    events += records

                    if self.last_processed == removed_records:
                        events += removed_records
                        self.last_processed = None
                        break

                    self.last_processed = removed_records
                else:
                    # This block handles race condition where all records belong to one group
                    if self.record_limit <= page_size:
                        # Pages advance by replication key value and visitor, so one group that fills a page stalls paging
                        visitor_id = removed_records[0].get('visitor_id') if removed_records else None
                        group = f"{self.replication_key} {self.get_first_parameter_value(body)}"
                        if isinstance(visitor_id, str):
                            group += f" and visitor_id {json.dumps(visitor_id, ensure_ascii=False)}"
                        raise RecordLimitTooSmallError(
                            f"{self.name}: all {page_size} records of a page share {group}; "
                            f"set record_limit above {page_size}")

                    first = self.last_processed[0][humps.decamelize(
                        self.replication_key)] if self.last_processed else start_time

                    body = self.get_body(key_id, period, first)
                    self.set_request_body_filters(body, first, [])
                    continue

            else:
                events += records
                self.last_processed = None
                break

            # Hand each page back at once, so memory holds one page; the next call resumes at last_processed
            return (self.stream, events), True

        # These is a corner cases where this limit may get changed so reseeting it before next iteration
        self.record_limit = self.get_default_record_limit()

        # Add none replication_value records into records with valid replication_value
        events.extend(self.empty_replication_key_records)
        self.empty_replication_key_records = []

        update_currently_syncing(state, None)
        return (self.stream, events), False


class Accounts(Stream):
    name = "accounts"
    replication_method = "INCREMENTAL"
    replication_key = "lastupdated"
    key_properties = ["account_id"]

    def get_body(self, key_id=None, period=None, first=None):
        return {
            "response": {
                "mimeType": "application/json"
            },
            "request": {
                "name": "all-accounts",
                "pipeline": [{
                    "source": {
                        "accounts": {"appId": self.config["app_ids"]}
                    },
                }, {
                    "sort": ["metadata.auto.lastupdated"]
                }, {
                    "filter": "metadata.auto.lastupdated>=1"
                }, {
                    "limit": self.record_limit
                }],
                "requestId": "all-accounts",
                "sort": ["accountId"]
            }
        }

    def transform(self, record):
        # Transform data of accounts into one level dictionary with following transformation
        record['lastupdated'] = record.get('metadata').get('auto').get(
            'lastupdated')
        transformed = record
        for key in record['metadata'].keys():
            denested_key = 'metadata_' + key
            transformed[denested_key] = record['metadata'][key]
        del transformed['metadata']

        return super().transform(transformed)


class Features(Stream):
    name = "features"
    replication_method = "INCREMENTAL"
    replication_key = "lastUpdatedAt"

    def get_body(self, key_id=None, period=None, first=None):
        return {
            "response": {
                "mimeType": "application/json"
            },
            "request": {
                "name":
                "all-features",
                "pipeline": [{
                    "source": {
                        "features": {"appId": self.config["app_ids"]}
                    }
                }, {
                    "sort": [f"{self.replication_key}"]
                }, {
                    "filter": f"{self.replication_key}>=1"
                }, {
                    "limit": self.record_limit
                }],
                "requestId":
                "all-features"
            }
        }


class FeatureEvents(EventsBase):
    name = "feature_events"
    replication_method = "INCREMENTAL"
    key_properties = ['_sdc_record_hash']
    record_hash_fields = EventsBase.SUMMARY_ROW_FIELDS + ('feature_id', 'parameters')

    def get_body(self, key_id, period, first):
        body = super().get_body(key_id, period, first)
        body['request']['pipeline'][0]['source'].update({"featureEvents": {"featureId": key_id}})
        return body


class Events(EventsBase):
    name = "events"
    key_properties = ['_sdc_record_hash']
    replication_method = "INCREMENTAL"
    record_hash_fields = EventsBase.SUMMARY_ROW_FIELDS + ('page_id', 'feature_id')

    def __init__(self, config):
        super().__init__(config=config)
        self.window_size = self.get_window_size()
        self.dense_window = self.window_size
        self.window_rows = 0
        self.window_start = None
        self.window_end = None
        self.sync_end = None

    @property
    def min_window(self):
        """Pendo aggregates whole buckets, so a window narrower than one bucket saves it no work"""
        return DAY_MS if self.period == 'dayRange' else HOUR_MS

    def get_window_size(self):
        days = int(self.config.get('events_date_window') or 1)
        if days < 1:
            raise ValueError(f"events_date_window '{days}' must be at least 1 day")
        return days * DAY_MS

    def sync(self, state, start_date=None, key_id=None, parent_last_updated=None):
        """Requests one window at a time, since one aggregation over a long range can exceed Pendo's limits.
        The cursor lives on the instance because the bookmark moves only with records."""
        if self.window_start is None:
            self.window_start = super().get_start_time(start_date)
            self.sync_end = int(now().timestamp() * 1000)

        while self.window_start < self.sync_end:
            self.window_end = min(self.window_start + self.window_size, self.sync_end)
            pending = self.last_processed
            if not pending:
                LOGGER.info("%s: window %s to %s", self.name, ms_to_iso(self.window_start), ms_to_iso(self.window_end))
            try:
                (stream, events), more_pages = super().sync(state, start_date, key_id, parent_last_updated)
            except WindowTooLargeError as err:
                self.shrink_window(pending, err)
                continue

            self.window_rows += len(events)
            if more_pages:
                return (stream, events), True
            self.next_window()
            if events:
                return (stream, events), self.window_start < self.sync_end

        return (self.stream, []), False

    def next_window(self):
        """Doubles the window after a sparse one and returns to `dense_window` after a dense one"""
        self.window_start = self.window_end
        if self.window_rows < SPARSE_WINDOW_ROWS:
            self.window_size = min(self.window_size * 2, max(self.get_window_size(), MAX_WINDOW_MS))
        else:
            self.window_size = self.dense_window
        self.window_rows = 0

    def shrink_window(self, pending, error):
        """Halves the failed window and resumes at the first record not returned yet.
        Dense windows stay at or below the halved size for the rest of the run, so dense data
        does not fail once per window; sparse windows still grow, so one transient error does not
        shrink the rest of a long sparse history."""
        width = self.window_end - self.window_start
        if pending:
            self.window_start = self.get_replication_key_value(pending[0])
        self.window_size = max(self.min_window, width // 2 // self.min_window * self.min_window)
        self.dense_window = min(self.dense_window, self.window_size)
        self.window_rows = 0
        LOGGER.warning("%s: %s; retrying from %s with a %s-hour window", self.name, error,
                       ms_to_iso(self.window_start), self.window_size // HOUR_MS)

    def get_start_time(self, start_date):
        return self.window_start

    def send_request_get_results(self, req, endpoint, params, count, **kwargs):
        try:
            return super().send_request_get_results(req, endpoint, params, count, **kwargs)
        except requests.exceptions.RequestException as err:
            # A smaller window is a cheaper query, while backoff would resend the same one
            if self.window_end and self.window_end - self.window_start > self.min_window and is_query_too_large(err):
                raise WindowTooLargeError(err) from err
            raise

    def get_body(self, key_id, period, first):
        body = super().get_body(key_id, period, first)
        body['request']['pipeline'][0]['source'].update({"events": {"appId": self.config["app_ids"]}})
        if self.window_end:
            body['request']['pipeline'][0]['source']['timeSeries']['last'] = self.window_end
        return self.bound_filter_to_window(body)

    def set_request_body_filters(self, body, start_time, records=None):
        return self.bound_filter_to_window(super().set_request_body_filters(body, start_time, records))

    def bound_filter_to_window(self, body):
        """`last` also returns the bucket that contains it, so the filter keeps buckets that start inside the window"""
        if self.window_end:
            filter_index = self.get_pipeline_key_index(body, 'filter')
            body['request']['pipeline'][filter_index]['filter'] += \
                f"&&{humps.camelize(self.replication_key)}<{self.window_end}"
        return body


class PollEvents(EventsBase):
    replication_method = "INCREMENTAL"
    name = "poll_events"
    key_properties = ['_sdc_record_hash']
    record_hash_fields = EventsBase.SINGLE_EVENT_FIELDS

    def __init__(self, config):
        super().__init__(config=config)
        self.config = config
        self.period = config.get('period')
        self.replication_key = 'browser_time'

    def get_body(self, key_id, period, first):
        body = super().get_body(key_id, period, first)
        body['request']['pipeline'][0]['source'].update({"pollEvents": {"appId": self.config["app_ids"]}})
        return body


class TrackEvents(EventsBase):
    replication_method = "INCREMENTAL"
    name = "track_events"
    key_properties = ['_sdc_record_hash']
    record_hash_fields = EventsBase.SUMMARY_ROW_FIELDS + ('track_type_id',)

    def get_body(self, key_id, period, first):
        body = super().get_body(key_id, period, first)
        body['request']['pipeline'][0]['source'].update({"trackEvents": {"trackTypeId": key_id}})
        return body

class GuideEvents(EventsBase):
    replication_method = "INCREMENTAL"
    name = "guide_events"
    key_properties = ['_sdc_record_hash']
    record_hash_fields = EventsBase.SINGLE_EVENT_FIELDS

    def __init__(self, config):
        super().__init__(config=config)
        self.replication_key = 'browser_time'

    def get_body(self, key_id, period, first):
        body = super().get_body(key_id, period, first)
        body['request']['pipeline'][0]['source'].update({"guideEvents": {"guideId": key_id}})
        return body


class TrackTypes(Stream):
    name = "track_types"
    replication_method = "INCREMENTAL"
    replication_key = "lastUpdatedAt"

    def get_body(self, key_id=None, period=None, first=None):
        return {
            "response": {
                "mimeType": "application/json"
            },
            "request": {
                "name": "all-track-types",
                "pipeline": [{
                    "source": {
                        "trackTypes": {"appId": self.config["app_ids"]}
                    }
                }, {
                    "sort": [f"{self.replication_key}"]
                }, {
                    "filter": f"{self.replication_key}>=1"
                }, {
                    "limit": self.record_limit
                }],
                "requestId": "all-track-types"
            }
        }


class Guides(Stream):
    name = "guides"
    replication_method = "INCREMENTAL"
    replication_key = "lastUpdatedAt"

    def get_body(self, key_id=None, period=None, first=None):
        return {
            "response": {
                "mimeType": "application/json"
            },
            "request": {
                "name":
                "all-guides",
                "pipeline": [{
                    "source": {
                        "guides": {"appId": self.config["app_ids"]}
                    }
                }, {
                    "sort": [f"{self.replication_key}"]
                }, {
                    "filter": f"{self.replication_key}>=1"
                }, {
                    "limit": self.record_limit
                }],
                "requestId":
                "all-guides"
            }
        }


class Pages(Stream):
    name = "pages"
    replication_method = "INCREMENTAL"
    replication_key = "lastUpdatedAt"

    def get_body(self, key_id=None, period=None, first=None):
        return {
            "response": {
                "mimeType": "application/json"
            },
            "request": {
                "name":
                "all-pages",
                "pipeline": [{
                    "source": {
                        "pages": {"appId": self.config["app_ids"]}
                    }
                }, {
                    "sort": [f"{self.replication_key}"]
                }, {
                    "filter": f"{self.replication_key}>=1"
                }, {
                    "limit": self.record_limit
                }],
                "requestId":
                "all-pages"
            }
        }


class PageEvents(EventsBase):
    name = "page_events"
    replication_method = "INCREMENTAL"
    key_properties = ['_sdc_record_hash']
    record_hash_fields = EventsBase.SUMMARY_ROW_FIELDS + ('page_id', 'parameters')

    def get_body(self, key_id, period, first):
        body = super().get_body(key_id, period, first)
        body['request']['pipeline'][0]['source'].update({"pageEvents": {"pageId": key_id}})
        return body


class Reports(Stream):
    name = "reports"
    replication_method = "INCREMENTAL"
    replication_key = "lastUpdatedAt"
    # the endpoint attribute overriden and re-initialized with different endpoint URL and method
    endpoint = Endpoints("/api/v1/report", "GET")

    def sync(self, state, start_date=None, key_id=None, parent_last_updated=None):
        reports = self.request(self.name)
        for report in reports:
            yield (self.stream, report)


class MetadataVisitor(Stream):
    name = "metadata_visitor"
    replication_method = "FULL_TABLE"
    # the endpoint attribute overriden and re-initialized with different endpoint URL and method
    endpoint = Endpoints("/api/v1/metadata/schema/visitor", "GET")

    def sync(self, state, start_date=None, key_id=None, parent_last_updated=None):
        reports = self.request(self.name)
        for report in reports:
            yield (self.stream, report)


class VisitorHistory(Stream):
    name = "visitor_history"
    replication_method = "INCREMENTAL"
    replication_key = "modified_ts"
    key_properties = ['_sdc_record_hash']
    DATE_WINDOW_SIZE = 1
    # History entries have no ID of their own. '_sdc_record_hash' hashes the fields that
    # never change once Pendo creates an entry. 'last_ts' and 'duration' are left out
    # because they grow while a page entry is still open, and a re-sync should update
    # that entry rather than create a new one.
    record_hash_fields = ('visitor_id', 'type', 'ts', 'uri', 'untagged_url', 'page_id',
                          'feature_id', 'guide_id', 'guide_step_id', 'app_id',
                          'parsed_user_agent')
    headers = {
        'content-type': 'application/x-www-form-urlencoded'
    }
    params = {
        "starttime": "start_time"
    }
    # the endpoint attribute overriden and re-initialized with different endpoint URL, method, headers and params
    # the visitorId parameter will be formatted in the get_url() function of the endpoints class
    endpoint = Endpoints(
        "/api/v1/visitor/{visitorId}/history", "GET", headers, params)

    # Visitors whose active days are looked up in one aggregation
    ACTIVE_DAYS_BATCH_SIZE = 500
    # Event sources whose days mark a visitor as active: history lists pages, features, track events,
    # guides and poll responses
    ACTIVE_DAYS_SOURCES = ("events", "trackEvents", "guideEvents", "pollEvents")

    def __init__(self, config):
        super().__init__(config=config)
        # visitor id -> start (epoch ms) of each day the visitor was active, for the current batch
        # of visitors. Every day is requested when it is None, or a visitor's days are None
        self.active_days = None

    def get_params(self, start_time):
        return {"starttime": start_time}

    def get_lookback_start(self, start_date):
        abs_start, _ = get_absolute_start_end_time(start_date)
        return abs_start - timedelta(days=self.lookback_window())

    def with_active_days(self, visitors, start_date, last_processed=None):
        """Yields the visitors and loads the active days of each batch before yielding its first visitor.
        start_date is the earliest bookmark any of them syncs from. A resumed sync skips the visitors
        before last_processed, so their days aren't looked up."""
        first = int((self.get_lookback_start(start_date) - timedelta(days=2)).timestamp()) * 1000
        batch, visitor_ids = [], []
        for visitor in visitors:
            skipped = self.is_before(visitor['visitor_id'], last_processed)
            if skipped and not batch:
                yield visitor
                continue
            batch.append(visitor)
            if not skipped:
                visitor_ids.append(visitor['visitor_id'])
            if len(visitor_ids) >= self.ACTIVE_DAYS_BATCH_SIZE:
                self.active_days = self.get_active_days(visitor_ids, first)
                yield from batch
                batch, visitor_ids = [], []
        if batch:
            self.active_days = self.get_active_days(visitor_ids, first) if visitor_ids else {}
            yield from batch
        self.active_days = None

    @staticmethod
    def is_before(visitor_id, last_processed):
        """Whether sync_substream skips the visitor as one a sync that was interrupted already synced"""
        try:
            return bool(last_processed) and visitor_id < last_processed
        except TypeError:
            # sync_substream doesn't skip a visitor it can't compare
            return False

    def get_active_days(self, visitor_ids, first):
        """Returns visitor id -> day starts (epoch ms) on which the visitor has events since first.
        Pendo's day buckets start at midnight in the subscription's time zone, the same days the
        history endpoint returns one of per call. A visitor's days are None if Pendo can't answer."""
        active_days = {visitor_id: set() for visitor_id in visitor_ids}
        aggregation = VisitorActiveDays(self.config)
        try:
            for source in self.ACTIVE_DAYS_SOURCES:
                for row in aggregation.get_rows(source, visitor_ids, first):
                    if row.get('visitor_id') in active_days and row.get('day'):
                        active_days[row['visitor_id']].add(row['day'])
        except ActiveDaysTooLargeError as err:
            if len(visitor_ids) > 1:
                # Fewer visitors make a cheaper query, while backoff would resend the same one
                half = len(visitor_ids) // 2
                LOGGER.warning("Looking up active days of %s visitors failed, retrying %s at a time: %s",
                               len(visitor_ids), half, err)
                return {**self.get_active_days(visitor_ids[:half], first),
                        **self.get_active_days(visitor_ids[half:], first)}
            LOGGER.warning("Unable to look up active days of visitor %s, requesting every day of its history: %s",
                           visitor_ids[0], err)
            return {visitor_ids[0]: None}
        except requests.exceptions.RequestException as err:
            LOGGER.warning("Unable to look up active days of %s visitors, requesting every day of their history: %s",
                           len(visitor_ids), err)
            return dict.fromkeys(visitor_ids)
        return active_days

    def get_windows(self, key_id, lookback, last_window):
        """Returns the starts of the days to request history for, in order"""
        days = None if self.active_days is None else self.active_days.get(key_id, set())
        if days is None:
            windows = []
            window_next = lookback
            while window_next <= last_window:
                windows.append(window_next)
                window_next = window_next + timedelta(days=self.DATE_WINDOW_SIZE)
            return windows

        # The day that contains lookback starts up to a day before it (25 hours on a daylight saving day)
        earliest = lookback - timedelta(hours=25)
        days = (datetime.fromtimestamp(day / 1000, timezone.utc) for day in days)
        return sorted(day for day in days if earliest < day <= last_window)

    def sync(self, state, start_date=None, key_id=None, parent_last_updated=None):
        update_currently_syncing(state, self.name)

        # using "start_date" that is passed and not using the bookmark
        # value stored in the state file, as it will be updated after
        # every sync of child stream for parent stream
        _, abs_end = get_absolute_start_end_time(start_date)
        lookback = self.get_lookback_start(start_date)

        # Each call returns one day of history, so request only the days the visitor was active,
        # up to abs_end. After parent last updated there won't be new records
        last_window = min(abs_end, parent_last_updated) + timedelta(days=1)
        for window_start in self.get_windows(key_id, lookback, last_window):
            ts = int(window_start.timestamp()) * 1000
            params = self.get_params(start_time=ts)
            visitor_history = self.request(endpoint=self.name,
                                           params=params,
                                           visitorId=key_id)
            for visitor in visitor_history:
                visitor['visitorId'] = key_id
                yield visitor

    def transform(self, record):
        record = super().transform(record)
        max_value = max(record.get('ts', 0), record.get('last_ts', 0))
        record['modified_ts'] = max_value
        return record


class VisitorActiveDays(Stream):
    """The days visitors were active, so visitor_history skips the days they weren't. Not a stream of the catalog."""
    name = "visitor_active_days"

    # Sources of raw events, which have no day of their own
    RAW_EVENT_SOURCES = ("guideEvents", "pollEvents")

    def get_rows(self, source, visitor_ids, first):
        pipeline = [{
            "source": {
                # The history endpoint returns every app's history, whichever apps are configured
                source: {"appId": 'expandAppIds("*")'},
                "timeSeries": {
                    "period": "dayRange",
                    "first": first,
                    "last": "now()"
                }
            }
        }, {
            "filter": f"contains({json.dumps(visitor_ids, ensure_ascii=False)}, visitorId)"
        }]
        if source in self.RAW_EVENT_SOURCES:
            pipeline.append({"eval": {"day": 'startOfPeriod("dayRange", browserTime)'}})
        pipeline.append({"group": {"group": ["visitorId", "day"]}})
        body = {"response": {"mimeType": "application/json"}, "request": {"pipeline": pipeline}}
        return self.request(self.name, json=body).get('results') or []

    def send_request_get_results(self, req, endpoint, params, count, **kwargs):
        try:
            return super().send_request_get_results(req, endpoint, params, count, **kwargs)
        except requests.exceptions.RequestException as err:
            if is_query_too_large(err):
                raise ActiveDaysTooLargeError(err) from err
            raise


class Visitors(LazyAggregationStream):
    name = "visitors"
    # Pages follow visitorId, so a later page can hold visitors updated before an earlier page's newest
    pages_follow_replication_key = False
    replication_method = "INCREMENTAL"
    replication_key = "lastupdated"
    key_properties = ["visitor_id"]

    def get_body(self, key_id=None, period=None, first=None):
        include_anonymous_visitors = self.config.get('include_anonymous_visitors') or DEFAULT_INCLUDE_ANONYMOUS_VISITORS
        anons = str(include_anonymous_visitors).lower() == 'true'
        return {
            "response": {
                "mimeType": "application/json"
            },
            "request": {
                "name":
                "all-visitors",
                "pipeline": [{
                    "source": {
                        "visitors": {
                            "identified": not anons
                        }
                    }
                }, {
                    "sort": ["visitorId"]
                }, {
                    "filter": self.set_filter_value()
                }, {
                    "limit": self.record_limit
                }],
                "requestId": "all-visitors"
            }
        }

    def get_record_count(self):
        # Get number of records to be fetched using current filter
        body = self.get_body()
        body["request"]["pipeline"].append({"count": None})
        return list(self.request(self.name, json=body))[0]["count"]

    def is_loop_required(self):
        # If number of records equal to record then assume there are more records to be synced
        # and save the last filter value. Otherwise assume we have extracted all records
        return self.get_record_count() >= self.record_limit

    def set_filter_value(self):
        # Set the value of filter parameter in request body
        if self.last_synced_record:
            filter_value = f'visitorId>"{self.last_synced_record["visitor_id"]}"'
        else:
            filter_value = 'visitorId>\"\"'

        return filter_value

    def transform(self, record):
        # Transform data of accounts into one level dictionary with following transformation
        record['lastupdated'] = record.get('metadata').get('auto').get(
            'lastupdated')
        transformed = record
        for key in record['metadata'].keys():
            denested_key = 'metadata_' + key
            transformed[denested_key] = record['metadata'][key]
        del transformed['metadata']

        return super().transform(transformed)


class MetadataAccounts(Stream):
    name = "metadata_accounts"
    replication_method = "FULL_TABLE"
    key_properties = []
    # the endpoint attribute overriden and re-initialized with different endpoint URL and method
    endpoint = Endpoints("/api/v1/metadata/schema/account", "GET")

    def get_body(self, key_id=None, period=None, first=None):
        return None

    def sync(self, state, start_date=None, key_id=None, parent_last_updated=None):
        stream_response = self.request(self.name, json=self.get_body())

        # Get and intialize sub-stream for the current stream
        if STREAMS.get(SUB_STREAMS.get(self.name)):
            sub_stream = STREAMS.get(SUB_STREAMS.get(self.name))(self.config)
        else:
            sub_stream = None

        # Sync substream if the current stream has sub-stream and selected in the catalog
        if stream_response and sub_stream and sub_stream.is_selected():
            self.sync_substream(state, self, sub_stream, stream_response)

        update_currently_syncing(state, None)
        return (self.stream, [stream_response])

    def get_fields(self):
        return self.request(self.name, json=self.get_body())


class MetadataVisitors(Stream):
    name = "metadata_visitors"
    replication_method = "FULL_TABLE"
    key_properties = []
    # the endpoint attribute overriden and re-initialized with different endpoint URL and method
    endpoint = Endpoints("/api/v1/metadata/schema/visitor", "GET")

    def get_body(self, key_id=None, period=None, first=None):
        return None

    def sync(self, state, start_date=None, key_id=None, parent_last_updated=None):
        stream_response = self.request(self.name, json=self.get_body())

        # Get and intialize sub-stream for the current stream
        if STREAMS.get(SUB_STREAMS.get(self.name)):
            sub_stream = STREAMS.get(SUB_STREAMS.get(self.name))(self.config)
        else:
            sub_stream = None

        # Sync substream if the current stream has sub-stream and selected in the catalog
        if stream_response and sub_stream and sub_stream.is_selected():
            self.sync_substream(state, self, sub_stream, stream_response)

        update_currently_syncing(state, None)
        return (self.stream, [stream_response])

    def get_fields(self):
        return self.request(self.name, json=self.get_body())



# This dict is ordered so that child stream(s) are occurring just above parent stream.
STREAMS = {
    "accounts": Accounts,
    "events": Events,
    "feature_events": FeatureEvents,
    "features": Features,
    "guide_events": GuideEvents,
    "guides": Guides,
    "metadata_accounts": MetadataAccounts,
    "metadata_visitors": MetadataVisitors,
    "page_events": PageEvents,
    "pages": Pages,
    "poll_events": PollEvents,
    "track_events": TrackEvents,
    "track_types": TrackTypes,
    "visitor_history": VisitorHistory,
    "visitors": Visitors
}

SUB_STREAMS = {
    'visitors': 'visitor_history',
    'features': 'feature_events',
    'pages': 'page_events',
    'guides': 'guide_events',
    'track_types': 'track_events'
}
