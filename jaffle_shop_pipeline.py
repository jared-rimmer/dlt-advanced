import dlt 
from dlt.sources.helpers.rest_client import RESTClient
from dlt.sources.helpers.rest_client.paginators import PageNumberPaginator
import os

os.environ['EXTRACT__WORKERS'] = '3'

@dlt.source
def jaffle_shop_source():
    client = RESTClient(
        base_url="https://jaffle-shop.scalevector.ai/api/v1/",
        paginator=PageNumberPaginator(
            page_param="page",
            base_page=1,
            maximum_page=100,
            total_path=None,
        )
    )

    @dlt.resource(parallelized=True)
    def customers():
        for page in client.paginate("customers"):
            yield page

    @dlt.resource(parallelized=True)
    def products():
        for page in client.paginate("products"):
            yield page

    @dlt.resource(parallelized=True)
    def orders(
        ordered_at=dlt.sources.incremental("ordered_at", initial_value="2005-08-01")
    ):
        for page in client.paginate("orders", params={"start_date": ordered_at.start_value}):
            yield page

    return customers, products, orders

if __name__ == "__main__":
    pipeline = dlt.pipeline(
        pipeline_name="jaffle_shop_pipeline", destination="duckdb", dataset_name="jaffle_shop", dev_mode=False,
    )
    load_info = pipeline.run(jaffle_shop_source())
    print(pipeline.last_trace.last_normalize_info)
    print(load_info)
