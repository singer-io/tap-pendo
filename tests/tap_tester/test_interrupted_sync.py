import copy

import dateutil.parser
import tap_tester.connections as connections
import tap_tester.menagerie as menagerie
import tap_tester.runner as runner
from base import TestPendoBase


class PendoInterruptedSyncTest(TestPendoBase):
    """Verify resumption from saved state without requiring child event fixtures."""

    COMPLETED_STREAM = "accounts"
    INTERRUPTED_STREAM = "features"
    PENDING_STREAM = "track_types"

    def name(self):
        return "pendo_interrupted_sync_test"

    def test_run(self):
        """Resume features, sync pending track types, and respect the completed accounts bookmark.

        The interruption is simulated by injecting state after a baseline sync;
        this does not test process termination or child-stream resumption.
        """
        self.streams_to_test = {
            self.COMPLETED_STREAM, self.INTERRUPTED_STREAM, self.PENDING_STREAM,
        }
        conn_id = connections.ensure_connection(self)
        catalogs = self.run_and_verify_check_mode(conn_id)
        self.perform_and_verify_table_and_field_selection(
            conn_id, [entry for entry in catalogs
                      if entry["tap_stream_id"] in self.streams_to_test])

        self.run_and_verify_sync(conn_id)
        first_records = runner.get_records_from_target_output()
        first_state = menagerie.get_state(conn_id)
        for stream in self.streams_to_test:
            self.assertTrue(self.upserts(first_records, stream),
                            msg=f"Need baseline records for {stream}")

        interrupted_state = {
            "currently_syncing": self.INTERRUPTED_STREAM,
            "bookmarks": {
                self.COMPLETED_STREAM: copy.deepcopy(
                    first_state["bookmarks"][self.COMPLETED_STREAM]),
                self.INTERRUPTED_STREAM: {},
            },
        }
        completed_bookmark = dateutil.parser.parse(
            interrupted_state["bookmarks"][self.COMPLETED_STREAM]["lastupdated"])
        menagerie.set_state(conn_id, interrupted_state)

        self.run_and_verify_sync(conn_id)
        second_records = runner.get_records_from_target_output()
        second_state = menagerie.get_state(conn_id)
        self.assertIsNone(second_state.get("currently_syncing"),
                          msg="Completed sync must clear currently_syncing")

        for stream in self.streams_to_test:
            with self.subTest(stream=stream):
                records = self.upserts(second_records, stream)
                self.assertTrue(records, msg=f"No records emitted for {stream} on resume")
                if stream == self.COMPLETED_STREAM:
                    for record in records:
                        if record.get("lastupdated") is not None:
                            self.assertGreaterEqual(
                                dateutil.parser.parse(record["lastupdated"]), completed_bookmark,
                                msg="Completed accounts stream ignored its saved bookmark")
                    self.assertGreaterEqual(
                        dateutil.parser.parse(
                            second_state["bookmarks"][stream]["lastupdated"]),
                        completed_bookmark,
                        msg="Completed accounts bookmark moved backwards")
                else:
                    primary_keys = sorted(self.expected_pks()[stream])
                    first_keys = {
                        tuple(record[key] for key in primary_keys)
                        for record in self.upserts(first_records, stream)
                    }
                    second_keys = {
                        tuple(record[key] for key in primary_keys) for record in records
                    }
                    self.assertTrue(
                        first_keys.issubset(second_keys),
                        msg=f"Resumed {stream} omitted baseline records: {first_keys - second_keys}")
                    self.assertIsNotNone(
                        second_state["bookmarks"][stream].get("lastUpdatedAt"),
                        msg=f"Resumed {stream} did not save its bookmark")

    @staticmethod
    def upserts(synced_records, stream):
        return [message["data"] for message in synced_records.get(stream, {}).get("messages", [])
                if message.get("action") == "upsert"]
