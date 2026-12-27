"""Exercise the provider with the public Delta Sharing and PyIceberg clients."""

import json
import sys
from pathlib import Path

import delta_sharing
import requests
from pyiceberg.catalog.rest import RestCatalog

path = Path(sys.argv[1])
profile = json.loads(path.read_text())
recipient = delta_sharing.SharingClient(path)
assert [share.name for share in recipient.list_shares()] == ["store"]
assert {table.name for table in recipient.list_all_tables()} == {"orders", "stock"}
table_url = f"{path}#store.sales.orders"
assert delta_sharing.get_table_version(table_url) == 1
orders = delta_sharing.load_as_pandas(table_url)
kernel_orders = delta_sharing.load_as_pandas(table_url, use_delta_format=True)
assert sorted(kernel_orders.id.tolist()) == [1, 2, 3]
assert sorted(orders.id.tolist()) == [1, 2, 3]
old = delta_sharing.load_as_pandas(table_url, version=0, use_delta_format=False)
assert sorted(old.id.tolist()) == [1, 2]
changes = delta_sharing.load_table_changes_as_pandas(
    table_url, starting_version=1, use_delta_format=False
)
assert changes.id.tolist() == [3]
assert changes._change_type.tolist() == ["insert"]
kernel_changes = delta_sharing.load_table_changes_as_pandas(
    table_url, starting_version=1, use_delta_format=True
)
assert kernel_changes.id.tolist() == [3]
print("Delta Sharing passed discovery, time travel, Parquet, Delta Kernel and CDF")

catalog = RestCatalog("store", uri=profile["icebergEndpoint"],
                      token=profile["bearerToken"], warehouse="store")
assert catalog.list_namespaces() == [("sales",)]
assert catalog.list_tables("sales") == [("sales", "stock")]
table = catalog.load_table("sales.stock")
assert table.current_snapshot().snapshot_id > 0
assert table.scan().to_arrow().to_pylist() == [{"id": 1, "units": 10}]
credentials = catalog.load_credentials(("sales", "stock"), table.location())
manifest_list = table.current_snapshot().manifest_list
response = requests.get(
    credentials["opensharing.endpoint"],
    headers={"Authorization": "Bearer " + credentials["opensharing.token"]},
    params={"location": manifest_list},
    timeout=10,
)
response.raise_for_status()
assert response.content.startswith(b"Obj")
print("PyIceberg passed discovery, metadata, a same-host scan and credential refresh")
