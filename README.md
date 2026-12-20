# Run & Test (Load test, runnable script)

## Assumptions and Design Decisions

- Artifacts are published using atomic file replacement.
  Published artifact contents are immutable, and in-place
  modification of existing artifacts is unsupported.

- Version-safe resume requires clients to persist a strong
  ETag and provide a corresponding conditional request.
  Unconditional Range requests remain supported for
  standard HTTP client compatibility.

- Bandwidth limits apply independently to each TCP
  connection. Aggregate bandwidth limiting is outside
  the current scope.

- Upon receiving SIGTERM, the server stops accepting new
  connections and drains existing downloads. Any configured
  shutdown deadline is documented separately.

- Only regular files within the configured artifact root
  are served. Directory listing and symbolic links are
  unsupported.

- Artifact checksums are calculated once per immutable
  artifact version and reused across requests.

- The server targets Linux and the stable Rust toolchain.

- The artifact directory is managed by a trusted publisher.
  Remote clients have read-only access.

# Secutiy

# Missing or Broken (if any)

# WTD if i have another week for same

# AI Usage/Tools
