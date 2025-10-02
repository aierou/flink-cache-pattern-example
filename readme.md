Very simple experiment with flink to build abstract cache enrichment graph. Demonstrates the use of an unrolled loop to check for cached data and return or call out to API to enrich cache.

TODO:
* Convert graph (including side output and multiple calls to cache enrichment function) to singular DataStream object for use in general pipelines 