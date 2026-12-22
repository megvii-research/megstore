## 1.0.0 - 2026.12.22
- **breaking change**
    - Raised the minimum supported Python version from 3.10 to 3.11.
- feat
    - Added support for Python 3.15.
- fix
    - Prevented data loss by validating `buffer_size` before opening text and JSON Lines files for writing or appending.
    - Prevented buffered writers from writing the same batch twice after an index update failed.
    - Fixed missing index uploads to S3 by closing index files when indexed writers close.
    - Fixed MessagePack appends in `a` and `a+` modes.
        - Rejected nonempty files without a valid `array32` header before modifying data or indexes.
        - Rebuilt missing or stale indexes before appending and updated the indexed file size on commit.
        - Prevented duplicate headers when appending to an empty array.
    - Fixed release note generation to include only the latest changelog section and preserve nested lists.

## 0.0.2 - 2026.08.25
- feat
    - Added `buffer_size` to indexed writers; the default `0` disables buffering.
        - Replaced `_append()` with `_serialize()` for buffered writers.
        - Kept legacy `_append()` compatible when buffering is disabled.

## 0.0.1 - 2025.11.25

- First release of `megstore`
