import json

import humps
import singer
from singer import Transformer, metadata, metrics
from singer.transform import strptime_to_utc
from singer.utils import strftime

LOGGER = singer.get_logger()


def sync_stream(state, start_date, instance):
    stream = instance.stream

    # Get bookmark from state or start date for the stream
    bookmark_date = instance.get_bookmark(state, instance.name, start_date,
                                          instance.replication_key)
    bookmark_dttm = strptime_to_utc(bookmark_date)
    new_bookmark = bookmark_dttm

    with metrics.record_counter(stream.tap_stream_id) as counter, Transformer(
            integer_datetime_fmt="unix-milliseconds-integer-datetime-parsing"
    ) as transformer:
        loop_for_records = True
        while loop_for_records:
            # Get records for the stream
            (stream, records), loop_for_records = instance.sync(state, new_bookmark)
            for record in records:
                schema_dict = stream.schema.to_dict()
                stream_metadata = metadata.to_map(stream.metadata)

                transformed_record = instance.transform(record)

                # Transform record as per field selection in metadata
                try:
                    transformed_record = transformer.transform(
                        transformed_record, schema_dict, stream_metadata)
                except Exception as err:
                    LOGGER.error('Error: %s', err)
                    LOGGER.error(' for schema: %s',
                                 json.dumps(schema_dict, sort_keys=True, indent=2))
                    LOGGER.error('Transform failed for %s', record)
                    raise err

                # Check for replication_value from record and if value found then use it for updating bookmark
                replication_value = transformed_record.get(
                    humps.decamelize(instance.replication_key))
                if replication_value:
                    record_timestamp = strptime_to_utc(replication_value)
                    new_bookmark = max(new_bookmark, record_timestamp)

                    if record_timestamp >= bookmark_dttm:
                        singer.write_record(stream.tap_stream_id, transformed_record)
                        counter.increment()

                else: # No replication_value found then write record without considering for bookmark
                    singer.write_record(stream.tap_stream_id, transformed_record)
                    LOGGER.info('Replication Value NULL for tap_stream_id: %s', stream.tap_stream_id)
                    counter.increment()

                # preserve the last processed record which will be useful if stream supports pagination
                instance.last_synced_record = record

            # Update bookmark and write state for the stream with new_bookmark. When pages don't follow the
            # replication key, a later page can hold records older than new_bookmark, so until the last page
            # the saved bookmark stays where this sync started, and an interrupted sync writes them on resume
            saved_bookmark = new_bookmark if instance.pages_follow_replication_key or not loop_for_records else bookmark_dttm
            instance.update_bookmark(state, instance.name, strftime(saved_bookmark),
                                     instance.replication_key)
            singer.write_state(state)
            # Free this batch before the next instance.sync call loads another page
            del records
            # With the page and its bookmark saved, a sub-stream that runs out of time no longer costs the parent its records
            instance.sync_pending_sub_stream(state)

        return counter.value


def sync_full_table(state, instance):
    stream = instance.stream

    with metrics.record_counter(stream.tap_stream_id) as counter, Transformer(
            integer_datetime_fmt="unix-milliseconds-integer-datetime-parsing"
    ) as transformer:
        # Get records for the stream
        (stream, records) = instance.sync(state)
        for record in records:
            schema_dict = stream.schema.to_dict()
            stream_metadata = metadata.to_map(stream.metadata)

            transformed_record = instance.transform(record)

            # Transform record as per field selection in metadata
            try:
                transformed_record = transformer.transform(
                    transformed_record, schema_dict, stream_metadata)
            except Exception as err:
                LOGGER.error('Error: %s', err)
                LOGGER.error(' for schema: %s',
                             json.dumps(schema_dict, sort_keys=True, indent=2))
                LOGGER.error('Transform failed for %s', record)
                raise err

            singer.write_record(stream.tap_stream_id, transformed_record)
            counter.increment()
        # return the count of records synced
        return counter.value
