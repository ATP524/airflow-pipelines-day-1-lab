"""Assets shared by the Day 2 WAP DAGs.

Importing the producer DAG module from the consumer would couple them and risk a
cycle, so the asset identity lives here. Both DAGs import this module, which is
what makes the producer's outlet and the consumer's schedule the same Asset.

The event carries exactly the three values the consumer must read from:
- date: the published partition date (YYYY-MM-DD)
- target: the Glue database.table that was published
- snapshot_id: the Iceberg snapshot the partition was read from

Nothing else travels. In particular, no rows, no credentials, no tickers.
"""
from airflow.sdk import Asset, Metadata

STOCK_TICKERS_PUBLISHED = Asset("dataexpert_stock_wap_tickers")

EVENT_FIELDS = ("date", "target", "snapshot_id")


def ticker_event(published):
    """Build the asset event for a successful publish.

    Raises instead of emitting a partial event: a consumer that cannot read the
    exact date and snapshot would have to guess, and guessing is how a price run
    ends up reading the wrong universe.
    """
    missing = [field for field in EVENT_FIELDS if published.get(field) is None]
    if missing:
        raise ValueError(
            f"publish result is missing {missing}; refusing to emit a partial asset event"
        )
    return Metadata(
        asset=STOCK_TICKERS_PUBLISHED,
        extra={field: published[field] for field in EVENT_FIELDS},
    )
