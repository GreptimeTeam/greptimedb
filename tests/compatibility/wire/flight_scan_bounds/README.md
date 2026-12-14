# Flight `GetFlightInfo` Batch Scan Bounds Wire Fixtures

Frozen JSON wire fixtures for `FlightService::get_flight_info` (`FlightDescriptor::cmd` request and `FlightInfo::app_metadata` response) carrying `BatchScanBoundsWireRequest` and `BatchScanBoundsWireResponse` (`version = 1`), exercised by `common-query`:

```shell
cargo nextest run -p common-query -E 'test(scan_bounds)'
```
