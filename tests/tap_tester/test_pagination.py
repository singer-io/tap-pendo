from collections import Counter
import tap_tester.connections as connections
import tap_tester.runner as runner
from base import TestPendoBase


class PendoPaginationTest(TestPendoBase):
    """Verify multiple pages, unique primary keys and cursor ordering for non-event streams.

    Not tested here:
    - event streams: small-page live runs previously encountered Pendo 500 responses;
      paging logic is covered by test_one_page_per_sync and test_record_limit
    - `metadata_accounts`, `metadata_visitors`: single-request full table streams
    """

    PAGE_SIZE = 2
    streams_to_test = {"accounts", "features", "guides", "pages", "track_types"}

    def name(self):
        if self._testMethodName != "test_run":
            return "pendo_pagination_" + self._testMethodName
        return "pendo_pagination_test"

    def get_properties(self, original: bool = True):
        properties = super().get_properties(original)
        properties["record_limit"] = self.record_limit
        if self.start_date:
            properties["start_date"] = self.start_date
        if self.include_anonymous_visitors is not None:
            properties["include_anonymous_visitors"] = self.include_anonymous_visitors
        return properties

    record_limit = PAGE_SIZE
    start_date = None
    include_anonymous_visitors = None

    def test_run(self):
        """
        • Verify every stream replicates more records than fit in one page
        • Verify no record is replicated twice across page boundaries
        • Verify records arrive in replication key order, since each page is requested from the last value seen
        """
        self.run_pagination_test(self.streams_to_test, self.streams_to_test, self.PAGE_SIZE)

    def test_visitors_including_anonymous(self):
        self.run_pagination_test(
            {"accounts", "features", "visitors"}, {"visitors"}, 10000,
            start_date="2019-09-10T00:00:00Z", include_anonymous_visitors="true")

    def test_visitors_excluding_anonymous(self):
        self.run_pagination_test(
            {"visitors"}, {"visitors"}, 50,
            start_date=self.START_DATE_VISTOR_HISTORY, include_anonymous_visitors="false",
            require_multiple_pages=True)

    def run_pagination_test(self, streams_to_test, paginated_streams, record_limit,
                            start_date=None, include_anonymous_visitors=None, require_multiple_pages=True):
        self.streams_to_test = streams_to_test
        self.record_limit = record_limit
        self.start_date = start_date
        self.include_anonymous_visitors = include_anonymous_visitors
        expected_primary_keys = self.expected_pks()
        expected_replication_keys = self.expected_replication_keys()

        conn_id = connections.ensure_connection(self)
        found_catalogs = self.run_and_verify_check_mode(conn_id)

        catalog_entries = [catalog for catalog in found_catalogs
                           if catalog.get('tap_stream_id') in self.streams_to_test]
        self.perform_and_verify_table_and_field_selection(conn_id, catalog_entries)

        record_count_by_stream = self.run_and_verify_sync(conn_id)
        synced_records = runner.get_records_from_target_output()
        self.assertSetEqual(self.streams_to_test, set(synced_records))

        for stream in self.streams_to_test:
            with self.subTest(stream=stream):
                records = [message['data'] for message in synced_records.get(stream, {}).get('messages', [])
                           if message.get('action') == 'upsert']
                minimum = record_limit if require_multiple_pages and stream in paginated_streams else 0
                self.assertGreater(
                    record_count_by_stream.get(stream, 0), minimum,
                    msg="Stream {} replicated {} records; expected more than {}".format(
                        stream, record_count_by_stream.get(stream, 0), minimum))

                # Verify no record came back twice
                primary_keys = [tuple(record.get(pk) for pk in expected_primary_keys[stream]) for record in records]
                duplicates = {pk for pk, count in Counter(primary_keys).items() if count > 1}
                self.assertSetEqual(set(), duplicates,
                                    msg="Stream {} replicated {} records more than once".format(stream, len(duplicates)))

                if stream in paginated_streams:
                    # Visitors page by ID rather than their replication timestamp.
                    cursor_key = "visitor_id" if stream == "visitors" else next(iter(expected_replication_keys[stream]))
                    cursor_values = [record[cursor_key] for record in records if record.get(cursor_key) is not None]
                    self.assertEqual(cursor_values, sorted(cursor_values),
                                     msg="Stream {} records are not ordered by {}".format(stream, cursor_key))
