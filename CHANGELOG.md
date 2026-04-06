# Changelog

## v2.1.0 — 2026-04-03

Open-source release under MIT license.

- MIT license (was proprietary)
- SPDX-License-Identifier headers in all source files
- README, CONTRIBUTING.md, CHANGELOG
- 48 tests across full API surface

## v2.0.0 — 2026-03-17

Pure C++17 rewrite. Native `sockbus::Bus` class replaces C11 API.

### Changed

- **Language**: C11 → C++17. Single public header `sockbus.hpp`.
- **API**: RAII `Bus` class, `std::system_error` exceptions, pimpl.
- **Build**: C++17-only Makefile. Static + shared library output.
- **Tests**: 48 unit tests (lifecycle, broadcast, data integrity, multi-bus).

### Removed

- C11 implementation (`sockbus.h`, `sockbus.c`, `unit_test.c`).

## v1.0.0 — 2026-03-16

Initial standalone release. Renamed from socketbus. Proprietary license.
