# Changelog

## 0.2.0

Release date: see crates.io.

### Added
- `save` and `load`. Earlier versions kept everything in memory only, whatever their description said.

### Fixed
- `put` returns the sequence of its own entry, also when a snapshot follows it.
- A very large imported sequence no longer overflows.
- `restore` and `import` are logged, so replaying the log gives the current state.
- The log no longer grows with old snapshot markers or compacts on every write.
