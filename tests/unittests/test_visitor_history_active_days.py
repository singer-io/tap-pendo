import unittest
from datetime import datetime, timedelta, timezone
from unittest import mock

import requests

from tap_pendo.sync import sync_stream
from tap_pendo.streams import ActiveDaysTooLargeError, Stream, VisitorActiveDays, VisitorHistory, Visitors

CONFIG = {"start_date": "2021-01-01T00:00:00Z", "x_pendo_integration_key": "test", "app_ids": ["123"]}
DAY = timedelta(days=1)


def ms(dttm):
    return int(dttm.timestamp() * 1000)


# Pendo's day buckets start at midnight in the subscription's time zone, here UTC-4
def subscription_day(year, month, day):
    return datetime(year, month, day, 4, tzinfo=timezone.utc)


class TestVisitorHistoryWindows(unittest.TestCase):
    """visitor_history requests one day per call, so it should call only for the days a visitor was active"""

    def setUp(self):
        self.stream = VisitorHistory(CONFIG)
        self.lookback = datetime(2026, 7, 10, tzinfo=timezone.utc)
        self.last_window = datetime(2026, 7, 20, tzinfo=timezone.utc)

    def test_every_day_when_active_days_unknown(self):
        windows = self.stream.get_windows("v1", self.lookback, self.last_window)
        self.assertEqual(len(windows), 11)
        self.assertEqual(windows[0], self.lookback)
        self.assertEqual(windows[-1], self.last_window)

    def test_only_active_days_in_range(self):
        self.stream.active_days = {"v1": {
            ms(subscription_day(2026, 7, 1)),   # before the lookback
            ms(subscription_day(2026, 7, 9)),   # holds the lookback, which is 00:00 UTC on 7/10
            ms(subscription_day(2026, 7, 15)),
            ms(subscription_day(2026, 7, 25)),  # after the last window
        }}
        windows = self.stream.get_windows("v1", self.lookback, self.last_window)
        self.assertEqual(windows, [subscription_day(2026, 7, 9), subscription_day(2026, 7, 15)])

    def test_every_day_when_visitor_days_unknown(self):
        self.stream.active_days = {"v1": None, "v2": {ms(subscription_day(2026, 7, 15))}}
        self.assertEqual(len(self.stream.get_windows("v1", self.lookback, self.last_window)), 11)
        self.assertEqual(self.stream.get_windows("v2", self.lookback, self.last_window), [subscription_day(2026, 7, 15)])

    def test_no_calls_for_inactive_visitor(self):
        self.stream.active_days = {"v1": {ms(subscription_day(2026, 7, 15))}}
        self.assertEqual(self.stream.get_windows("v2", self.lookback, self.last_window), [])

    @mock.patch("tap_pendo.streams.update_currently_syncing")
    @mock.patch.object(VisitorHistory, "request", return_value=[{"ts": 1}])
    def test_sync_requests_only_active_days(self, mocked_request, _):
        start = datetime.now(timezone.utc) - timedelta(days=10)
        active = subscription_day(start.year, start.month, start.day) + 3 * DAY
        self.stream.active_days = {"v1": {ms(active)}}

        records = list(self.stream.sync({}, start, "v1", datetime.now(timezone.utc)))

        self.assertEqual(records, [{"ts": 1, "visitorId": "v1"}])
        self.assertEqual(mocked_request.call_count, 1)
        self.assertEqual(mocked_request.call_args.kwargs["params"], {"starttime": ms(active)})


class TestActiveDays(unittest.TestCase):

    @mock.patch.object(VisitorActiveDays, "request")
    def test_groups_days_of_every_source_by_visitor(self, mocked_request):
        mocked_request.side_effect = [
            {"results": [{"visitor_id": "v1", "day": 100}, {"visitor_id": "v2", "day": 200}]},
            {"results": [{"visitor_id": "v1", "day": 300}, {"visitor_id": "other", "day": 400}]},
            {"results": [{"visitor_id": "v3", "day": 500}, {"visitor_id": "v2", "day": 200}]},
            {"results": [{"visitor_id": "v2", "day": 600}]},
        ]
        active_days = VisitorHistory(CONFIG).get_active_days(["v1", "v2", "v3"], 0)

        self.assertEqual(active_days, {"v1": {100, 300}, "v2": {200, 600}, "v3": {500}})
        pipelines = [call.kwargs["json"]["request"]["pipeline"] for call in mocked_request.call_args_list]
        self.assertEqual([list(pipeline[0]["source"])[0] for pipeline in pipelines],
                         ["events", "trackEvents", "guideEvents", "pollEvents"])
        for pipeline in pipelines:
            source = list(pipeline[0]["source"])[0]
            # History holds every app's entries, so the configured app ids must not narrow the days
            self.assertEqual(pipeline[0]["source"][source], {"appId": 'expandAppIds("*")'})
            self.assertEqual(pipeline[1], {"filter": 'contains(["v1", "v2", "v3"], visitorId)'})
            self.assertEqual(pipeline[-1], {"group": {"group": ["visitorId", "day"]}})
        # Guide and poll events are raw events, so their day comes from their time
        self.assertEqual([len(pipeline) for pipeline in pipelines], [3, 3, 4, 4])
        for pipeline in pipelines[2:]:
            self.assertEqual(pipeline[2], {"eval": {"day": 'startOfPeriod("dayRange", browserTime)'}})

    @mock.patch.object(VisitorActiveDays, "request", side_effect=requests.exceptions.HTTPError("failed"))
    def test_unknown_when_aggregation_fails(self, _):
        self.assertEqual(VisitorHistory(CONFIG).get_active_days(["v1", "v2"], 0), {"v1": None, "v2": None})

    @mock.patch.object(VisitorActiveDays, "get_rows")
    def test_splits_visitors_when_query_too_large(self, mocked_get_rows):
        def get_rows(source, visitor_ids, first):
            if len(visitor_ids) > 1 or visitor_ids == ["v0"]:
                raise ActiveDaysTooLargeError("too large")
            return [{"visitor_id": visitor_ids[0], "day": 100}] if source == "events" else []
        mocked_get_rows.side_effect = get_rows

        active_days = VisitorHistory(CONFIG).get_active_days(["v0", "v1", "v2"], 0)

        self.assertEqual(active_days, {"v0": None, "v1": {100}, "v2": {100}})

    @mock.patch.object(Stream, "send_request_get_results", side_effect=requests.exceptions.ReadTimeout("slow"))
    def test_too_large_query_is_not_retried_as_is(self, _):
        with self.assertRaises(ActiveDaysTooLargeError):
            VisitorActiveDays(CONFIG).send_request_get_results(None, None, None, 1)

    @mock.patch.object(VisitorHistory, "get_active_days")
    def test_loads_each_batch_before_its_visitors(self, mocked_get_active_days):
        stream = VisitorHistory(CONFIG)
        stream.ACTIVE_DAYS_BATCH_SIZE = 2
        mocked_get_active_days.side_effect = lambda ids, first: {visitor_id: set() for visitor_id in ids}
        visitors = [{"visitor_id": f"v{i}"} for i in range(3)]

        seen = []
        for visitor in stream.with_active_days(iter(visitors), datetime.now(timezone.utc)):
            seen.append((visitor["visitor_id"], sorted(stream.active_days)))

        self.assertEqual(seen, [("v0", ["v0", "v1"]), ("v1", ["v0", "v1"]), ("v2", ["v2"])])
        self.assertIsNone(stream.active_days)

    @mock.patch.object(VisitorHistory, "get_active_days")
    def test_resumed_sync_skips_lookup_of_synced_visitors(self, mocked_get_active_days):
        stream = VisitorHistory(CONFIG)
        stream.ACTIVE_DAYS_BATCH_SIZE = 2
        mocked_get_active_days.side_effect = lambda ids, first: {visitor_id: set() for visitor_id in ids}
        visitors = [{"visitor_id": f"v{i}"} for i in range(6)]

        seen = [visitor["visitor_id"] for visitor in
                stream.with_active_days(iter(visitors), datetime.now(timezone.utc), "v3")]

        # Every visitor still reaches sync_substream, which skips those before v3 and resumes v3
        self.assertEqual(seen, ["v0", "v1", "v2", "v3", "v4", "v5"])
        self.assertEqual([call.args[0] for call in mocked_get_active_days.call_args_list], [["v3", "v4"], ["v5"]])

    @mock.patch.object(VisitorHistory, "get_active_days")
    def test_lookup_kept_for_visitors_that_cannot_be_compared(self, mocked_get_active_days):
        mocked_get_active_days.side_effect = lambda ids, first: {visitor_id: set() for visitor_id in ids}
        stream = VisitorHistory(CONFIG)

        list(stream.with_active_days(iter([{"visitor_id": "v0"}]), datetime.now(timezone.utc), 1784433600000))

        self.assertEqual(mocked_get_active_days.call_args.args[0], ["v0"])


class Schema:
    def to_dict(self):
        return {}


class CatalogStream:
    tap_stream_id = "visitors"
    schema = Schema()
    metadata = []


def visitor(visitor_id, lastupdated):
    return {"visitor_id": visitor_id, "metadata": {"auto": {"lastupdated": lastupdated}}}


class TestVisitorsWrittenBeforeHistory(unittest.TestCase):
    """A run that ends while visitor_history is syncing should still keep the visitors and their bookmark"""

    @mock.patch("tap_pendo.sync.singer.write_state")
    @mock.patch("tap_pendo.streams.singer.write_state")
    @mock.patch("tap_pendo.sync.Transformer.transform", side_effect=lambda record, *args: record)
    @mock.patch("tap_pendo.sync.singer.write_record")
    @mock.patch("tap_pendo.streams.Stream.is_selected", return_value=True)
    @mock.patch.object(Visitors, "is_loop_required", side_effect=[True, False])
    @mock.patch.object(Visitors, "request")
    @mock.patch("tap_pendo.streams.Stream.sync_substream")
    def test_visitors_written_before_sub_stream(self, mocked_sync_substream, mocked_request, _loop, _selected,
                                                mocked_write_record, _transform, _write_state, _sync_write_state):
        # Pages follow visitorId, so the second page holds a visitor updated before the first page's newest
        pages = [[visitor("a", "2026-07-19T00:00:00Z"), visitor("b", "2026-07-20T00:00:00Z")],
                 [visitor("c", "2026-07-01T00:00:00Z")]]
        # Each page is requested once for the parent and once more for the sub-stream
        mocked_request.side_effect = lambda *args, **kwargs: iter(pages[0] if kwargs["json"]["request"]["pipeline"][2]["filter"] == 'visitorId>""' else pages[1])

        state = {"bookmarks": {}}
        written_when_sub_stream_ran = []

        def sync_substream(state, parent, sub_stream, parent_response, is_last_batch=True):
            written_when_sub_stream_ran.append((
                [call.args[1]["visitor_id"] for call in mocked_write_record.call_args_list],
                [record["visitor_id"] for record in parent_response],
                state["bookmarks"].get("visitors", {}).get("lastupdated"),
                is_last_batch))
        mocked_sync_substream.side_effect = sync_substream

        instance = Visitors(CONFIG)
        instance.stream = CatalogStream()
        sync_stream(state, "2021-01-01T00:00:00Z", instance)

        self.assertEqual(written_when_sub_stream_ran, [
            # Until the last page the saved bookmark stays at the start, so a sync interrupted here writes "c" on resume
            (["a", "b"], ["a", "b"], "2021-01-01T00:00:00.000000Z", False),
            (["a", "b", "c"], ["c"], "2026-07-20T00:00:00.000000Z", True),
        ])


if __name__ == "__main__":
    unittest.main()
