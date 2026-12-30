# Roborovski

High-performance blockchain history infrastructure for Antelope networks.

Roborovski provides:
- Efficient block/transaction storage with sliced architecture
- APIs for querying blockchain history
- Framework for building custom blockchain indexes

## Build

```bash
make build    # Build all services
make test     # Run tests
make verify   # Full validation
```

## Documentation

Operators who run nodeos with `eosio::roborovski_writer_plugin`, or move a store between trace_api mode and plugin mode, start at [docs/direct-ingestion](docs/direct-ingestion/README.md).

To start from core storage that someone else published, or to publish your own, read [docs/core-storage-downloads.md](docs/core-storage-downloads.md).

## License

The services (everything under `services/`, and this repository as a whole) are
licensed under AGPL-3.0 - see [LICENSE](LICENSE).

The reusable Go modules under `libraries/` are licensed under MPL-2.0 so they
can be integrated into any application, open or closed source - see the
LICENSE file in each library module.
