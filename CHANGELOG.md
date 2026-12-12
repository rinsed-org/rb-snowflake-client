# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## Unreleased
### Added
- `Result#empty?` - Check if result set has no rows
- `Row#dig` - Safe nested value access for VARIANT/JSON columns
- `Row#key?` / `Row#has_key?` - Check if column exists
- `Row#fetch` - Access column with default value or error handling

## [1.7.0] - 2026-10-22
### Added
- `query` accepts `parameters:` for Snowflake session parameters such as `QUERY_TAG` (#163, thanks Elayamani K)
- `*_OUTPUT_FORMAT` parameters raise `ArgumentError`: the client parses Snowflake's default date and time
  encodings, and returns binary values in its default hex (#197)
### Changed
- A failed partition fetch that isn't a pool timeout raises `RubySnowflake::Error` with the original as `cause`,
  not the `ConnectionStarvedError` the threaded path raised in 1.6.2: code that rescues only
  `ConnectionStarvedError` (e.g. to retry) should rescue `RubySnowflake::Error` or check `cause` (#197)
### Fixed
- Streaming results no longer leak a thread per query (#163, thanks Nate Berkopec)
- Stopping a stream early doesn't wait for its prefetch to finish (#197)
- Threaded in-memory results no longer leak their threads (#197)
- A failed partition fetch always raises; it could yield a `nil` partition before (#197, thanks Justin Léger)
- A failed fetch or an interrupt cancels the partition fetches that haven't started (#197, thanks Justin Léger)
- No longer requires `benchmark`, which isn't a default gem from Ruby 4.0, so loading the client doesn't need it
  in the bundle (#198)

## [1.6.2] - 2026-10-19
### Fixed
- Compatibility with `json` 3.0, where `JSON.parse` options are keyword-only: every query raised
  `ArgumentError: wrong number of arguments (given 2, expected 1)` because the parse options were passed
  as a positional Hash. They're now passed as keywords, which works on `json` 2.x and 3.x. (#191)

## [1.6.1] - 2026-08-18
### Security
- Bumped `json` to patch a format-string injection CVE (#169)
- Bumped `concurrent-ruby` and `jwt` to patch CVEs (#182)
### Changed
- `Gemfile.lock` is no longer shipped inside the published gem. It has no function in a
  consumer's dependency resolution, but image scanners read it as a manifest and reported our
  development pins as CRITICAL findings against every consumer (#186)

## [1.6.0] - 2026-04-13
### Added
- Support for passing a passphrase when using an encrypted private key for JWT authentication (#166)
### Security
- Bumped `activesupport` to patch CVEs (#167)

## [1.5.0] - 2025-10-14
### Added
- Instrumentation feature added for Active Support users
- Added `query_timeout` as a per-query parameter, allowing timeout override on individual queries
### Fixed
- `query_timeout` now properly sends timeout parameter to Snowflake API for server-side enforcement
- Streaming mode now releases consumed records, fixing memory leak. Note: if you were iterating over streaming results more than once, this is a breaking change (though that was not its intended usage).

## [1.4.0] - 2025-05-01
### Added
- Enhanced Row API to implement Enumerable interface
- Added case-insensitive access to Row columns via both symbol and string keys
- Added numeric column access to Row (e.g., `row[0]`)
- Support setting organization or ENV["SNOWFLAKE_ORGANIZATION"] to nil or "" in JWT authentication
- Added default_role parameter and SNOWFLAKE_DEFAULT_ROLE env variable

## [1.3.0] - 2025-01-03
### Changed
- Bumped gem dependencies to newer versions
- Added support for role parameter in Client and query method

## [1.2.0] - 2025-01-03
### Changed
- Switched from Oj to JSON gem for parsing
- Improved performance by utilizing the optimized JSON gem

## [1.1.5] - 2024-12-19
### Fixed
- Parse exception detail OR message for better error handling

## [1.1.4] - 2024-11-05
### Fixed
- Fixed ENV variable issue

## [1.1.3] - 2024-08-09
### Added
- Retry HTTP codes in the 3xx range

## [1.1.2] - 2024-08-06
### Fixed
- CI error fixes

## [1.1.1] - 2024-07-12
### Fixed
- Added 502 to specific list of retryable HTTP error codes
- Fixed issue with checking string code presence in an array of integer values

## [1.1.0] - 2024-06-05
### Added
- Support for specifying a schema in query method
- Merged multiple community contributions

## [1.0.6] - 2024-06-05
### Added
- Allow specifying schema in query method

## [1.0.5] - 2024-03-20
### Added
- Added exponential backoff to retryable calls
- Improved handling of rate limiting (429 responses)

## [1.0.4] - 2024-01-30
### Fixed
- Fixed raise arguments
- Now properly raising OpenSSL errors to retry them

## [1.0.3] - 2024-01-17
### Fixed
- Now upcasing database and warehouse fields in requests
- Fixed error where lowercase field names would result in "Unable to run command without specifying database/warehouse"

## [1.0.2] - 2024-01-16
### Fixed
- Fixed typo in key pair memoization

## [1.0.1] - 2024-01-09
### Added
- Added `create_jwt_token` helper method for testing
- Support for time travel in tests

## [1.0.0] - 2023-12-11
### Changed
- First stable release
- Fixed markdown links in documentation

## [0.3.0] - 2023-12-08
### Added
- Support for Snowflake polling responses
- Handle async query execution

## [0.2.0] - 2023-12-07
### Added
- Extracted authentication logic into its own class
- Improved time handling for various Snowflake date/time types
- Support for TIME, DATETIME, TIMESTAMP, TIMESTAMP_LTZ, TIMESTAMP_NTZ, TIMESTAMP_TZ

## [0.1.2] - 2023-12-04
### Added
- Support for database parameter in requests
- Added missing dependencies to gemspec

## [0.1.1] - 2023-12-01
### Added
- Added `fetch` as an alias for `query` for compatibility with other clients

## [0.1.0] - 2023-11-28
### Added
- First minor version release with basic functionality
- Support for querying Snowflake with the HTTP API
- Support for streaming results

## [0.0.6] - 2023-11-27
### Changed
- Cleaned up key pair authentication
- Improved documentation with better setup instructions

## [0.0.5] - 2023-11-27
### Fixed
- Various bug fixes and improvements

## [0.0.4] - 2023-11-22
### Changed
- Fixed type handling for query results
- All specs now pass

## [0.0.3] - 2023-11-21
### Changed
- Renamed to RubySnowflake namespace
- Initial gem structure
