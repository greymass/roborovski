# Roborovski

Roborovski is open source software that gives apps the full history of an Antelope network and streams new activity to them live. The documentation is at [roborovski.io](https://roborovski.io).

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

- [Start Building](https://roborovski.io/api/start-building/): request an account's history and follow live activity from your app.
- [Choosing a Setup](https://roborovski.io/guides/choosing-a-setup/): run Roborovski on your own server, from a download, a block log or the chain's peers.
- [Core storage downloads](docs/core-storage-downloads.md): publish your server's core storage for others to download.

## License

The services (everything under `services/`, and this repository as a whole) are
licensed under AGPL-3.0 - see [LICENSE](LICENSE).

The reusable Go modules under `libraries/` are licensed under MPL-2.0 so they
can be integrated into any application, open or closed source - see the
LICENSE file in each library module.
