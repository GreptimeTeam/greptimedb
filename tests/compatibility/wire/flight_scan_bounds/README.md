# Flight `GetFlightInfo` Batch Scan Bounds Wire Fixtures

Frozen JSON wire fixtures for `FlightService::get_flight_info` (`FlightDescriptor::cmd` request and `FlightInfo::app_metadata` response) carrying `BatchScanBoundsWireRequest` and `BatchScanBoundsWireResponse` (`version = 1`), exercised by `common-query`:

```shell
cargo nextest run -p common-query -E 'test(scan_bounds)'
```

Version 1 requires `consumed_work_units` even when its value is zero.
`response_v1_missing_consumed_work_units.json` has valid region bounds but omits
that field. The decoder must reject it so the client falls back to unknown bounds.
