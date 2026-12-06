"""Mock *external* REST API (fuel price publisher + weather provider).

It plays the role of a third-party API so that the REST ingestion path
(pagination, incremental watermarks, retries on transient failures) can be
exercised locally without internet access or API keys.
"""
