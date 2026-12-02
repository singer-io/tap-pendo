from datetime import timedelta

import dateutil.parser
import tap_tester.connections as connections
import tap_tester.menagerie as menagerie
import tap_tester.runner as runner
from base import TestPendoBase


class PendoInterruptedSyncTest(TestPendoBase):
    """Test the tap resumes an interrupted sync from the saved state"""

    # streams in the order the tap syncs them: `features` carries `feature_events`, `track_types` carries `track_events`
    COMPLETED_STREAMS = {"accounts", "events"}
    INTERRUPTED_PARENT = "features"
    INTERRUPTED_CHILD = "feature_events"
    PENDING_STREAMS = {"track_types", "track_events"}

    def name(self):
        return "pendo_interrupted_sync_test"

    def test_run(self):
        """
        Simulate a sync that was killed while `features` was syncing `feature_events` for one feature:
        - completed streams keep their bookmark, so the second sync only replicates records on or after it
        - the interrupted parent has no bookmark yet and is replicated in full again
        - the interrupted child has `last_processed`, so features finished before it get no events,
          the feature it stopped on resumes from the child bookmark and the remaining features sync in full
        - pending streams have no state and are replicated in full
        - the final state carries no `currently_syncing`, and the child carries no `last_processed`
        """
        streams_to_test = self.COMPLETED_STREAMS | {self.INTERRUPTED_PARENT, self.INTERRUPTED_CHILD} | self.PENDING_STREAMS
        self.streams_to_test = streams_to_test
        expected_replication_keys = self.expected_replication_keys()
        # event streams rewind by the lookback window and Pendo may round a day/hour bucket backwards
        event_tolerance = timedelta(days=int(self.get_properties()['lookback_window']) + 1)

        ##########################################################################
        # First Sync
        ##########################################################################
        conn_id = connections.ensure_connection(self)
        found_catalogs = self.run_and_verify_check_mode(conn_id)
        catalog_entries = [catalog for catalog in found_catalogs
                           if catalog.get('tap_stream_id') in streams_to_test]
        self.perform_and_verify_table_and_field_selection(conn_id, catalog_entries)

        first_sync_record_count = self.run_and_verify_sync(conn_id)
        first_sync_records = runner.get_records_from_target_output()
        first_sync_state = menagerie.get_state(conn_id)

        ##########################################################################
        # Build the interrupted state from the first sync
        ##########################################################################
        parent_updated_at = {record['id']: record['last_updated_at']
                             for record in self.upserts(first_sync_records, self.INTERRUPTED_PARENT)
                             if record.get('last_updated_at')}
        child_records = self.upserts(first_sync_records, self.INTERRUPTED_CHILD)
        child_replication_key = next(iter(expected_replication_keys[self.INTERRUPTED_CHILD]))
        parents_with_events = sorted(
            {record['feature_id'] for record in child_records if record['feature_id'] in parent_updated_at},
            key=lambda feature_id: parent_updated_at[feature_id])
        self.assertGreaterEqual(
            len(parents_with_events), 3,
            msg="Need a finished, an in-progress and a pending feature with events to simulate an interruption")

        # the sync stopped while replicating events of the middle feature, halfway through its days
        in_progress_id = parents_with_events[len(parents_with_events) // 2]
        in_progress_updated_at = parent_updated_at[in_progress_id]
        in_progress_days = sorted({record[child_replication_key] for record in child_records
                                   if record['feature_id'] == in_progress_id})
        child_bookmark = in_progress_days[len(in_progress_days) // 2]
        start_date = self.get_properties()['start_date']

        interrupted_state = {
            'currently_syncing': self.INTERRUPTED_PARENT,
            'bookmarks': {
                **{stream: first_sync_state['bookmarks'][stream] for stream in self.COMPLETED_STREAMS},
                # the parent bookmark is only written once the whole batch, children included, is done
                self.INTERRUPTED_PARENT: {},
                self.INTERRUPTED_CHILD: {
                    child_replication_key: child_bookmark,
                    'previous_sync_completed_ts': start_date,
                    # the tap stores the raw epoch-millisecond `lastUpdatedAt` of the parent it is on
                    'last_processed': self.to_epoch_ms(in_progress_updated_at),
                },
            },
        }
        menagerie.set_state(conn_id, interrupted_state)

        ##########################################################################
        # Second Sync
        ##########################################################################
        second_sync_record_count = self.run_and_verify_sync(conn_id)
        second_sync_records = runner.get_records_from_target_output()
        second_sync_state = menagerie.get_state(conn_id)

        ##########################################################################
        # Test By Stream
        ##########################################################################
        self.assertIsNone(second_sync_state.get('currently_syncing'),
                          msg="A completed sync must not leave a stream marked as currently syncing")

        for stream in streams_to_test:
            with self.subTest(stream=stream):
                first_sync_count = first_sync_record_count.get(stream, 0)
                second_sync_count = second_sync_record_count.get(stream, 0)
                second_sync_messages = self.upserts(second_sync_records, stream)
                replication_key = next(iter(expected_replication_keys[stream]))

                self.assertGreater(second_sync_count, 0, msg="The second sync replicated nothing for {}".format(stream))

                if stream in self.COMPLETED_STREAMS:
                    interrupted_bookmark = interrupted_state['bookmarks'][stream][self.state_key(stream, replication_key)]
                    minimum = self.parse(interrupted_bookmark) - (event_tolerance if self.is_event(stream) else timedelta(0))
                    for record in second_sync_messages:
                        self.assertGreaterEqual(
                            self.parse(record[replication_key]), minimum,
                            msg="A completed stream replicated a record older than its bookmark")

                elif stream == self.INTERRUPTED_PARENT:
                    self.assertGreaterEqual(second_sync_count, first_sync_count,
                                            msg="The interrupted parent must be replicated in full again")

                elif stream == self.INTERRUPTED_CHILD:
                    self.assert_child_resumed(first_sync_records, second_sync_messages, parent_updated_at,
                                              in_progress_id, child_bookmark, child_replication_key, event_tolerance)
                    child_state = second_sync_state['bookmarks'][stream]
                    self.assertNotIn('last_processed', child_state,
                                     msg="last_processed must be dropped once every parent is processed")
                    self.assertEqual(child_state['previous_sync_completed_ts'], child_state[replication_key],
                                     msg="previous_sync_completed_ts must equal the child bookmark after a full pass")

                else:
                    self.assertGreaterEqual(second_sync_count, first_sync_count,
                                            msg="A pending stream must be replicated in full")

    def assert_child_resumed(self, first_sync_records, second_sync_messages, parent_updated_at,
                             in_progress_id, child_bookmark, replication_key, event_tolerance):
        in_progress_updated_at = parent_updated_at[in_progress_id]
        first_sync_count_by_parent = {}
        for record in self.upserts(first_sync_records, self.INTERRUPTED_CHILD):
            first_sync_count_by_parent[record['feature_id']] = first_sync_count_by_parent.get(record['feature_id'], 0) + 1
        second_sync_count_by_parent = {}
        for record in second_sync_messages:
            second_sync_count_by_parent[record['feature_id']] = second_sync_count_by_parent.get(record['feature_id'], 0) + 1

        minimum = self.parse(child_bookmark) - event_tolerance
        for record in second_sync_messages:
            updated_at = parent_updated_at.get(record['feature_id'])
            if updated_at is None:
                continue
            self.assertGreaterEqual(updated_at, in_progress_updated_at,
                                    msg="Events of a feature finished before the interruption were replicated again")
            if record['feature_id'] == in_progress_id:
                self.assertGreaterEqual(self.parse(record[replication_key]), minimum,
                                        msg="The interrupted feature did not resume from the child bookmark")

        self.assertIn(in_progress_id, second_sync_count_by_parent,
                      msg="The interrupted feature replicated no events on resume")
        for feature_id, first_count in first_sync_count_by_parent.items():
            updated_at = parent_updated_at.get(feature_id)
            if updated_at is not None and updated_at > in_progress_updated_at:
                self.assertGreaterEqual(second_sync_count_by_parent.get(feature_id, 0), first_count,
                                        msg="A feature after the interrupted one was not replicated in full")

    ##########################################################################
    # Helpers
    ##########################################################################

    @staticmethod
    def upserts(synced_records, stream):
        return [message['data'] for message in synced_records.get(stream, {}).get('messages', [])
                if message.get('action') == 'upsert']

    @staticmethod
    def state_key(stream, replication_key):
        # these streams bookmark under the camelCase API field name
        return "lastUpdatedAt" if stream in ["features", "guides", "pages", "track_types"] else replication_key

    @staticmethod
    def parse(date_value):
        return dateutil.parser.parse(date_value)

    @classmethod
    def to_epoch_ms(cls, date_value):
        return round(cls.parse(date_value).timestamp() * 1000)
