# plato-room-persist
A room store with a change log and snapshots.

## Install

```sh
cargo add plato-room-persist
```

This repository also holds a separate Python JSONL journal (`pip install plato-room-persist`). The notes below are about the Rust crate.

## Usage

```rust
use plato_room_persist::{PersistConfig, RoomPersist};

let path = std::env::temp_dir().join("plato-room-persist-readme");
let mut store = RoomPersist::new(PersistConfig::default());
store.put("1", "door", "open", "hall", Default::default());
store.save(&path)?;

let again = RoomPersist::load(&path, PersistConfig::default())?;
assert_eq!(again.get("door").unwrap().value, "open");
std::fs::remove_file(&path)?;
# Ok::<(), std::io::Error>(())
```

The store lives in memory. It reaches disk only when you call `save`, which rewrites the whole file; changes made since the last save are lost if the process stops. Use one writer per file. `ARCHITECTURE.md` describes ideas that are not built, such as memory mapping.

## Version history

- 0.2.0 (see crates.io): `save` and `load`; `restore` and `import` are written to the change log.
- 0.1.0: first release, in memory only.

## License

MIT
